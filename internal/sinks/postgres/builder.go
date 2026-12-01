package postgres

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"my-cdc/internal/models"
	"my-cdc/internal/pb"
)

const (
	// Batch up to 1,000 rows per multi-row INSERT ... ON CONFLICT statement and
	// stay safely below PostgreSQL's 65,535 extended-protocol parameter limit.
	maxBatchRows   = 1000
	maxBatchParams = 60000
)

// Builder converts a standardized ChangeEvent object into PostgreSQL-specific SQL commands.
type Builder struct{}

// BuildQuery constructs a parameterized PostgreSQL statement from a ChangeEvent.
func (b *Builder) BuildQuery(e *pb.ChangeEvent) (string, []any) {
	if e == nil || e.Table == "" {
		return "", nil
	}
	before := decodeRowToColumns(e.Before)
	after := decodeRowToColumns(e.After)
	return b.buildSingleFromCols(e, before, after)
}

// BuildBatch combines consecutive compatible INSERT events into multi-row
// INSERT ... ON CONFLICT statements while preserving exact ordering and replay safety.
func (b *Builder) BuildBatch(events []*pb.ChangeEvent) ([]string, [][]any) {
	return b.BuildDecodedBatch(events, nil)
}

// BuildDecodedBatch builds multi-row PostgreSQL statements using pre-decoded,
// sorted columns when provided (avoiding JSON unmarshaling and key sorting),
// falling back to JSON payloads when decoded rows are absent.
func (b *Builder) BuildDecodedBatch(events []*pb.ChangeEvent, decoded []models.DecodedRow) ([]string, [][]any) {
	if len(events) == 0 {
		return nil, nil
	}

	queries := make([]string, 0, len(events)/16+1)
	argsList := make([][]any, 0, len(events)/16+1)

	var (
		groupTable    string
		groupKeyNames []string
		groupColumns  []string
		groupRowCount int
		groupArgs     []any
		seenKeys      map[string]struct{}
	)

	flushGroup := func() {
		if groupRowCount == 0 {
			return
		}
		q := buildMultiRowInsertSQL(quoteIdentifier(groupTable), groupKeyNames, groupColumns, groupRowCount)
		queries = append(queries, q)
		argsList = append(argsList, groupArgs)

		groupTable = ""
		groupKeyNames = nil
		groupColumns = nil
		groupRowCount = 0
		groupArgs = nil
		seenKeys = nil
	}

	for i, e := range events {
		if e == nil || e.Table == "" {
			continue
		}

		var beforeCols, afterCols []models.ColumnValue
		if i < len(decoded) && (decoded[i].Before != nil || decoded[i].After != nil) {
			beforeCols = decoded[i].Before
			afterCols = decoded[i].After
		} else {
			if len(e.Before) > 0 {
				beforeCols = decodeRowToColumns(e.Before)
			}
			if len(e.After) > 0 {
				afterCols = decodeRowToColumns(e.After)
			}
		}

		if e.Action != pb.Action_INSERT {
			flushGroup()
			if q, a := b.buildSingleFromCols(e, beforeCols, afterCols); q != "" {
				queries = append(queries, q)
				argsList = append(argsList, a)
			}
			continue
		}

		if len(afterCols) == 0 || !hasAllKeysCols(afterCols, e.KeyNames) {
			continue
		}

		if len(afterCols) > maxBatchParams {
			flushGroup()
			if q, a := b.buildInsertFromCols(quoteIdentifier(e.Table), e.KeyNames, afterCols); q != "" {
				queries = append(queries, q)
				argsList = append(argsList, a)
			}
			continue
		}

		var keySig string
		if len(e.KeyNames) > 0 {
			keySig = buildKeySignatureFromCols(afterCols, e.KeyNames)
		}

		canAppend := groupRowCount > 0 &&
			e.Table == groupTable &&
			slices.Equal(e.KeyNames, groupKeyNames) &&
			columnsMatch(groupColumns, afterCols) &&
			groupRowCount < maxBatchRows &&
			len(groupArgs)+len(afterCols) <= maxBatchParams

		// PostgreSQL raises SQLSTATE 21000 if ON CONFLICT DO UPDATE hits the same
		// key twice in one INSERT statement; flush first to preserve replay safety.
		if canAppend && len(e.KeyNames) > 0 {
			if _, duplicate := seenKeys[keySig]; duplicate {
				canAppend = false
			}
		}

		if !canAppend {
			flushGroup()
			groupTable = e.Table
			groupKeyNames = e.KeyNames
			groupColumns = extractColumnNames(afterCols)
			groupArgs = make([]any, 0, min(len(events)-i, maxBatchRows)*len(afterCols))
			if len(e.KeyNames) > 0 {
				seenKeys = make(map[string]struct{}, 64)
			}
		}

		for _, c := range afterCols {
			groupArgs = append(groupArgs, c.Value)
		}
		groupRowCount++
		if len(e.KeyNames) > 0 {
			seenKeys[keySig] = struct{}{}
		}
	}

	flushGroup()
	return queries, argsList
}

func (b *Builder) buildSingleFromCols(e *pb.ChangeEvent, before, after []models.ColumnValue) (string, []any) {
	table := quoteIdentifier(e.Table)
	switch e.Action {
	case pb.Action_INSERT:
		return b.buildInsertFromCols(table, e.KeyNames, after)
	case pb.Action_UPDATE:
		return b.buildUpdateFromCols(table, e.KeyNames, before, after)
	case pb.Action_DELETE:
		return b.buildDeleteFromCols(table, e.KeyNames, before)
	default:
		return "", nil
	}
}

func (b *Builder) buildInsertFromCols(table string, keyNames []string, after []models.ColumnValue) (string, []any) {
	if len(after) == 0 || !hasAllKeysCols(after, keyNames) {
		return "", nil
	}
	columns := extractColumnNames(after)
	args := make([]any, len(after))
	for i, c := range after {
		args[i] = c.Value
	}
	return buildMultiRowInsertSQL(table, keyNames, columns, 1), args
}

func (b *Builder) buildUpdateFromCols(table string, keyNames []string, before, after []models.ColumnValue) (string, []any) {
	if len(after) == 0 || len(keyNames) == 0 {
		return "", nil
	}

	var query strings.Builder
	args := make([]any, 0, len(after)+len(keyNames))
	paramIdx := 1

	query.WriteString("UPDATE ")
	query.WriteString(table)
	query.WriteString(" SET ")
	var numBuf [24]byte
	for i, c := range after {
		if i > 0 {
			query.WriteString(", ")
		}
		query.WriteString(quoteIdentifier(c.Name))
		query.WriteString(" = $")
		query.Write(strconv.AppendInt(numBuf[:0], int64(paramIdx), 10))
		args = append(args, c.Value)
		paramIdx++
	}

	query.WriteString(" WHERE ")
	if !appendWhereClauseCols(&query, &args, &paramIdx, keyNames, before, after) {
		return "", nil
	}
	return query.String(), args
}

func (b *Builder) buildDeleteFromCols(table string, keyNames []string, before []models.ColumnValue) (string, []any) {
	if len(before) == 0 || len(keyNames) == 0 {
		return "", nil
	}

	var query strings.Builder
	args := make([]any, 0, len(keyNames))
	paramIdx := 1

	query.WriteString("DELETE FROM ")
	query.WriteString(table)
	query.WriteString(" WHERE ")
	if !appendWhereClauseCols(&query, &args, &paramIdx, keyNames, before, nil) {
		return "", nil
	}
	return query.String(), args
}

func appendWhereClauseCols(query *strings.Builder, args *[]any, paramIndex *int, keyNames []string, before, after []models.ColumnValue) bool {
	var numBuf [24]byte
	for i, pkName := range keyNames {
		val, exists := lookupColumn(before, pkName)
		if !exists && after != nil {
			val, exists = lookupColumn(after, pkName)
		}
		if !exists {
			return false
		}
		if i > 0 {
			query.WriteString(" AND ")
		}
		query.WriteString(quoteIdentifier(pkName))
		query.WriteString(" = $")
		query.Write(strconv.AppendInt(numBuf[:0], int64(*paramIndex), 10))
		*args = append(*args, val)
		(*paramIndex)++
	}
	query.WriteByte(';')
	return true
}

func buildMultiRowInsertSQL(table string, keyNames, columns []string, rowCount int) string {
	quotedColumns := make([]string, len(columns))
	for i, col := range columns {
		quotedColumns[i] = quoteIdentifier(col)
	}
	joinedCols := strings.Join(quotedColumns, ", ")

	var query strings.Builder
	query.Grow(128 + rowCount*len(columns)*6 + len(joinedCols)*2)

	query.WriteString("INSERT INTO ")
	query.WriteString(table)
	query.WriteString(" (")
	query.WriteString(joinedCols)
	query.WriteString(") VALUES ")
	writeValueTuples(&query, rowCount, len(columns))

	if len(keyNames) > 0 {
		query.WriteString(" ON CONFLICT (")
		pkSet := make(map[string]struct{}, len(keyNames))
		for i, pk := range keyNames {
			if i > 0 {
				query.WriteString(", ")
			}
			query.WriteString(quoteIdentifier(pk))
			pkSet[pk] = struct{}{}
		}
		query.WriteByte(')')

		setCount := 0
		for i, col := range columns {
			if _, isPK := pkSet[col]; isPK {
				continue
			}
			if setCount == 0 {
				query.WriteString(" DO UPDATE SET ")
			} else {
				query.WriteString(", ")
			}
			query.WriteString(quotedColumns[i])
			query.WriteString(" = EXCLUDED.")
			query.WriteString(quotedColumns[i])
			setCount++
		}
		if setCount == 0 {
			query.WriteString(" DO NOTHING")
		}
	}

	query.WriteByte(';')
	return query.String()
}

func writeValueTuples(query *strings.Builder, rowCount, colCount int) {
	var numBuf [24]byte
	paramIdx := 1
	for r := 0; r < rowCount; r++ {
		if r > 0 {
			query.WriteString(", ")
		}
		query.WriteByte('(')
		for c := 0; c < colCount; c++ {
			if c > 0 {
				query.WriteString(", ")
			}
			query.WriteByte('$')
			query.Write(strconv.AppendInt(numBuf[:0], int64(paramIdx), 10))
			paramIdx++
		}
		query.WriteByte(')')
	}
}

func decodeRowToColumns(data []byte) []models.ColumnValue {
	if len(data) == 0 {
		return nil
	}
	var row map[string]any
	if err := json.Unmarshal(data, &row); err != nil || len(row) == 0 {
		return nil
	}
	cols := make([]models.ColumnValue, 0, len(row))
	for k, v := range row {
		cols = append(cols, models.ColumnValue{Name: k, Value: v})
	}
	sort.Slice(cols, func(i, j int) bool { return cols[i].Name < cols[j].Name })
	return cols
}

func lookupColumn(cols []models.ColumnValue, name string) (any, bool) {
	for _, c := range cols {
		if c.Name == name {
			return c.Value, true
		}
	}
	return nil, false
}

func hasAllKeysCols(cols []models.ColumnValue, keyNames []string) bool {
	for _, key := range keyNames {
		if _, ok := lookupColumn(cols, key); !ok {
			return false
		}
	}
	return true
}

func columnsMatch(names []string, cols []models.ColumnValue) bool {
	if len(names) != len(cols) {
		return false
	}
	for i, c := range cols {
		if names[i] != c.Name {
			return false
		}
	}
	return true
}

func extractColumnNames(cols []models.ColumnValue) []string {
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	return names
}

func buildKeySignatureFromCols(cols []models.ColumnValue, keyNames []string) string {
	if len(keyNames) == 1 {
		v, _ := lookupColumn(cols, keyNames[0])
		if s, ok := v.(string); ok {
			return s
		}
		return fmt.Sprint(v)
	}
	var sb strings.Builder
	for i, key := range keyNames {
		if i > 0 {
			sb.WriteByte('\x1f')
		}
		v, _ := lookupColumn(cols, key)
		if s, ok := v.(string); ok {
			sb.WriteString(s)
		} else {
			fmt.Fprint(&sb, v)
		}
	}
	return sb.String()
}

func quoteIdentifier(identifier string) string {
	return `"` + strings.ReplaceAll(identifier, `"`, `""`) + `"`
}
