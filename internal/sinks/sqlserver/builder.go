package sqlserver

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"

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

	before := decodeRow(e.Before)
	after := decodeRow(e.After)
	table := quoteIdentifier(e.Table)

	switch e.Action {
	case pb.Action_INSERT:
		return b.buildInsert(table, e.KeyNames, after)
	case pb.Action_UPDATE:
		return b.buildUpdate(table, e.KeyNames, before, after)
	case pb.Action_DELETE:
		return b.buildDelete(table, e.KeyNames, before)
	default:
		return "", nil
	}
}

// BuildBatch combines consecutive compatible INSERT events into multi-row
// MERGE (or multi-row INSERT when keyless) statements to dramatically reduce
// TDS round-trips while strictly preserving event ordering, SQL Server's
// row/parameter limits, and replay safety (duplicate primary keys split into
// separate MERGE statements to avoid SQL Server error 8672).
func (b *Builder) BuildBatch(events []*pb.ChangeEvent) ([]string, [][]any) {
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

	for _, e := range events {
		if e == nil || e.Table == "" {
			continue
		}
		if e.Action != pb.Action_INSERT {
			flushGroup()
			if q, a := b.BuildQuery(e); q != "" {
				queries = append(queries, q)
				argsList = append(argsList, a)
			}
			continue
		}

		after := decodeRow(e.After)
		if len(after) == 0 {
			continue
		}
		if !hasAllKeys(after, e.KeyNames) {
			continue
		}

		cols := sortedKeys(after)
		// Fallback for ultra-wide tables exceeding the parameter cap for a single row.
		if len(cols) > maxBatchParams {
			flushGroup()
			if q, a := b.buildInsert(quoteIdentifier(e.Table), e.KeyNames, after); q != "" {
				queries = append(queries, q)
				argsList = append(argsList, a)
			}
			continue
		}

		var keySig string
		if len(e.KeyNames) > 0 {
			keySig = buildKeySignature(after, e.KeyNames)
		}

		canAppend := groupRowCount > 0 &&
			e.Table == groupTable &&
			slices.Equal(e.KeyNames, groupKeyNames) &&
			slices.Equal(cols, groupColumns) &&
			groupRowCount < maxBatchRows &&
			len(groupArgs)+len(cols) <= maxBatchParams

		if canAppend && len(e.KeyNames) > 0 {
			if _, duplicate := seenKeys[keySig]; duplicate {
				canAppend = false
			}
		}

		if !canAppend {
			flushGroup()
			groupTable = e.Table
			groupKeyNames = e.KeyNames
			groupColumns = cols
			groupArgs = make([]any, 0, min(len(events), maxBatchRows)*len(cols))
			if len(e.KeyNames) > 0 {
				seenKeys = make(map[string]struct{}, 64)
			}
		}

		for _, col := range cols {
			groupArgs = append(groupArgs, after[col])
		}
		groupRowCount++
		if len(e.KeyNames) > 0 {
			seenKeys[keySig] = struct{}{}
		}
	}

	flushGroup()
	return queries, argsList
}

func (b *Builder) buildInsert(table string, keyNames []string, after map[string]any) (string, []any) {
	if len(after) == 0 {
		return "", nil
	}
	if !hasAllKeys(after, keyNames) {
		return "", nil
	}

	columns := sortedKeys(after)
	args := valuesForColumns(after, columns)
	return buildMultiRowInsertSQL(table, keyNames, columns, 1), args
}

func buildMultiRowInsertSQL(table string, keyNames, columns []string, rowCount int) string {
	quotedColumns := make([]string, len(columns))
	for i, column := range columns {
		quotedColumns[i] = quoteIdentifier(column)
	}
	joinedCols := strings.Join(quotedColumns, ", ")

	var query strings.Builder
	// Pre-size builder to minimize reallocations for large multi-row statements.
	query.Grow(128 + rowCount*len(columns)*6 + len(joinedCols)*3)

	if len(keyNames) == 0 {
		query.WriteString("INSERT INTO ")
		query.WriteString(table)
		query.WriteString(" (")
		query.WriteString(joinedCols)
		query.WriteString(") VALUES ")
		writeValueTuples(&query, rowCount, len(columns))
		query.WriteString(";")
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
			fmt.Fprintf(query, "@p%d", paramIdx)
			paramIdx++
		}
		query.WriteByte(')')
	}
}

func hasAllKeys(row map[string]any, keyNames []string) bool {
	for _, key := range keyNames {
		if _, ok := row[key]; !ok {
			return false
		}
	}
	return true
}

func buildKeySignature(row map[string]any, keyNames []string) string {
	if len(keyNames) == 1 {
		return fmt.Sprint(row[keyNames[0]])
	}
	var sb strings.Builder
	for i, key := range keyNames {
		if i > 0 {
			sb.WriteByte('\x1f')
		}
		fmt.Fprint(&sb, row[key])
	}
	return sb.String()
}

func (b *Builder) buildUpdate(table string, keyNames []string, before, after map[string]any) (string, []any) {
	if len(after) == 0 || len(keyNames) == 0 {
		return "", nil
	}

	columns := sortedKeys(after)
	args := valuesForColumns(after, columns)
	setClauses := make([]string, len(columns))
	for i, column := range columns {
		setClauses[i] = fmt.Sprintf("%s = %s", quoteIdentifier(column), placeholder(i+1))
	}

	whereClauses, keyArgs, ok := buildWhereClause(keyNames, before, after, len(args)+1)
	if !ok {
		return "", nil
	}
	args = append(args, keyArgs...)

	return fmt.Sprintf(
		"UPDATE %s SET %s WHERE %s;",
		table,
		strings.Join(setClauses, ", "),
		strings.Join(whereClauses, " AND "),
	), args
}

func (b *Builder) buildDelete(table string, keyNames []string, before map[string]any) (string, []any) {
	if len(before) == 0 || len(keyNames) == 0 {
		return "", nil
	}

	whereClauses, args, ok := buildWhereClause(keyNames, before, nil, 1)
	if !ok {
		return "", nil
	}

	return fmt.Sprintf(
		"DELETE FROM %s WHERE %s;",
		table,
		strings.Join(whereClauses, " AND "),
	), args
}

func buildWhereClause(keyNames []string, before, after map[string]any, firstParameter int) ([]string, []any, bool) {
	clauses := make([]string, 0, len(keyNames))
	args := make([]any, 0, len(keyNames))
	for i, key := range keyNames {
		value, ok := before[key]
		if !ok && after != nil {
			value, ok = after[key]
		}
		if !ok {
			return nil, nil, false
		}
		clauses = append(clauses, fmt.Sprintf("%s = %s", quoteIdentifier(key), placeholder(firstParameter+i)))
		args = append(args, value)
	}
	return clauses, args, true
}

func decodeRow(data []byte) map[string]any {
	if len(data) == 0 {
		return nil
	}
	var row map[string]any
	if err := json.Unmarshal(data, &row); err != nil {
		return nil
	}
	return row
}

func sortedKeys(row map[string]any) []string {
	columns := make([]string, 0, len(row))
	for column := range row {
		columns = append(columns, column)
	}
	sort.Strings(columns)
	return columns
}

func valuesForColumns(row map[string]any, columns []string) []any {
	args := make([]any, len(columns))
	for i, column := range columns {
		args[i] = row[column]
	}
	return args
}

func placeholder(index int) string {
	return fmt.Sprintf("@p%d", index)
}

func quoteIdentifier(identifier string) string {
	return "[" + strings.ReplaceAll(identifier, "]", "]]") + "]"
}
