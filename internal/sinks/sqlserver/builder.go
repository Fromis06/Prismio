package sqlserver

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
	// SQL Server allows at most 1,000 rows in a single VALUES table value
	// constructor and at most 2,100 parameters per RPC/statement. Keep a small
	// headroom margin below 2,100.
	maxBatchRows   = 1000
	maxBatchParams = 2000
)

// Builder converts a standardized ChangeEvent into a SQL Server statement.
type Builder struct{}

// BuildQuery constructs a parameterized SQL Server statement. Inserts with a
// primary key use MERGE so replaying an event after a restart is idempotent.
func (b *Builder) BuildQuery(e *pb.ChangeEvent) (string, []any) {
	if e == nil || e.Table == "" {
		return "", nil
	}

	before := decodeRowToColumns(e.Before)
	after := decodeRowToColumns(e.After)
	return b.buildSingleFromCols(e, before, after)
}

// BuildBatch combines consecutive compatible INSERT events into multi-row
// MERGE (or multi-row INSERT when keyless) statements.
func (b *Builder) BuildBatch(events []*pb.ChangeEvent) ([]string, [][]any) {
	return b.BuildDecodedBatch(events, nil)
}

// BuildDecodedBatch builds multi-row SQL Server statements using pre-decoded,
// sorted columns when provided (avoiding JSON unmarshaling and key sorting),
// while preserving event ordering, SQL Server row/parameter limits, and replay
// safety (duplicate primary keys split into separate MERGE statements to avoid
// SQL Server error 8672).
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

func buildMultiRowInsertSQL(table string, keyNames, columns []string, rowCount int) string {
	quotedColumns := make([]string, len(columns))
	for i, column := range columns {
		quotedColumns[i] = quoteIdentifier(column)
	}
	joinedCols := strings.Join(quotedColumns, ", ")

	var query strings.Builder
	query.Grow(128 + rowCount*len(columns)*6 + len(joinedCols)*3)

	if len(keyNames) == 0 {
		query.WriteString("INSERT INTO ")
		query.WriteString(table)
		query.WriteString(" (")
		query.WriteString(joinedCols)
		query.WriteString(") VALUES ")
		writeValueTuples(&query, rowCount, len(columns))
		query.WriteByte(';')
		return query.String()
	}

	query.WriteString("MERGE INTO ")
	query.WriteString(table)
	query.WriteString(" WITH (HOLDLOCK) AS target USING (VALUES ")
	writeValueTuples(&query, rowCount, len(columns))
	query.WriteString(") AS source (")
	query.WriteString(joinedCols)
	query.WriteString(") ON ")

	keySet := make(map[string]struct{}, len(keyNames))
	for i, key := range keyNames {
		if i > 0 {
			query.WriteString(" AND ")
		}
		quotedKey := quoteIdentifier(key)
		query.WriteString("target.")
		query.WriteString(quotedKey)
		query.WriteString(" = source.")
		query.WriteString(quotedKey)
		keySet[key] = struct{}{}
	}

	setCount := 0
	for i, column := range columns {
		if _, isKey := keySet[column]; isKey {
			continue
		}
		if setCount == 0 {
			query.WriteString(" WHEN MATCHED THEN UPDATE SET ")
		} else {
			query.WriteString(", ")
		}
		query.WriteString(quotedColumns[i])
		query.WriteString(" = source.")
		query.WriteString(quotedColumns[i])
		setCount++
	}

	query.WriteString(" WHEN NOT MATCHED THEN INSERT (")
	query.WriteString(joinedCols)
	query.WriteString(") VALUES (")
	for i, quotedCol := range quotedColumns {
		if i > 0 {
			query.WriteString(", ")
		}
		query.WriteString("source.")
		query.WriteString(quotedCol)
	}
	query.WriteString(");")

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
			query.WriteString("@p")
			query.Write(strconv.AppendInt(numBuf[:0], int64(paramIdx), 10))
			paramIdx++
		}
		query.WriteByte(')')
	}
}

func (b *Builder) buildUpdateFromCols(table string, keyNames []string, before, after []models.ColumnValue) (string, []any) {
	if len(after) == 0 || len(keyNames) == 0 {
		return "", nil
	}

	var query strings.Builder
	args := make([]any, 0, len(after)+len(keyNames))
	var numBuf [24]byte

	query.WriteString("UPDATE ")
	query.WriteString(table)
	query.WriteString(" SET ")
	for i, c := range after {
		if i > 0 {
			query.WriteString(", ")
		}
		query.WriteString(quoteIdentifier(c.Name))
		query.WriteString(" = @p")
		query.Write(strconv.AppendInt(numBuf[:0], int64(i+1), 10))
		args = append(args, c.Value)
	}

	query.WriteString(" WHERE ")
	if !appendWhereClauseCols(&query, &args, len(args)+1, keyNames, before, after) {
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

	query.WriteString("DELETE FROM ")
	query.WriteString(table)
	query.WriteString(" WHERE ")
	if !appendWhereClauseCols(&query, &args, 1, keyNames, before, nil) {
		return "", nil
	}
	return query.String(), args
}

func appendWhereClauseCols(query *strings.Builder, args *[]any, firstParameter int, keyNames []string, before, after []models.ColumnValue) bool {
	var numBuf [24]byte
	for i, key := range keyNames {
		value, ok := lookupColumn(before, key)
		if !ok && after != nil {
			value, ok = lookupColumn(after, key)
		}
		if !ok {
			return false
		}
		if i > 0 {
			query.WriteString(" AND ")
		}
		query.WriteString(quoteIdentifier(key))
		query.WriteString(" = @p")
		query.Write(strconv.AppendInt(numBuf[:0], int64(firstParameter+i), 10))
		*args = append(*args, value)
	}
	query.WriteByte(';')
	return true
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
	return "[" + strings.ReplaceAll(identifier, "]", "]]") + "]"
}
