package diag

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

const statementsQuery = Marker + `
SELECT s.queryid::text, s.toplevel, left(s.query, 4000), s.calls, s.total_exec_time, s.rows, s.wal_bytes::bigint
FROM pg_stat_statements s
JOIN pg_database d ON d.oid = s.dbid
WHERE d.datname = $1`

// Statement is one statement family over the window.
type Statement struct {
	Query string `json:"query"`
	// Shape is the verb and table, "INSERT runs", "UPDATE usage_daily": what two
	// binaries can be compared on when their statement texts differ.
	Shape string `json:"shape"`
	Calls int64  `json:"calls"`
	// CallsPerRun is Calls over the runs of the window, zero without a run count.
	CallsPerRun float64 `json:"calls_per_run"`
	TotalMs     float64 `json:"total_ms"`
	MeanMs      float64 `json:"mean_ms"`
	// MsPerRun is TotalMs over the runs of the window.
	MsPerRun float64 `json:"ms_per_run"`
	Rows     int64   `json:"rows"`
	WALBytes int64   `json:"wal_bytes"`
}

type statementKey struct {
	queryID  string
	toplevel bool
}

type statementStat struct {
	query   string
	calls   int64
	totalMs float64
	rows    int64
	wal     int64
}

type statementSnapshot map[statementKey]statementStat

func takeStatementSnapshot(ctx context.Context, dsn, database string, markers []string) (statementSnapshot, error) {
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect for pg_stat_statements: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	rows, err := conn.Query(ctx, statementsQuery, database)
	if err != nil {
		return nil, fmt.Errorf("read pg_stat_statements (is the extension created in %s and preloaded?): %w", conn.Config().Database, err)
	}
	defer rows.Close()
	out := statementSnapshot{}
	for rows.Next() {
		var (
			key statementKey
			st  statementStat
		)
		if err := rows.Scan(&key.queryID, &key.toplevel, &st.query, &st.calls, &st.totalMs, &st.rows, &st.wal); err != nil {
			return nil, fmt.Errorf("scan pg_stat_statements: %w", err)
		}
		if ignored(st.query, markers) {
			continue
		}
		out[key] = st
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read pg_stat_statements: %w", err)
	}
	return out, nil
}

// statementDelta is what the counters gained between two snapshots, by query
// text (families with the same normalized text are summed), most calls first.
func statementDelta(before, after statementSnapshot, runs int) []Statement {
	byText := map[string]*Statement{}
	for key, now := range after {
		was := before[key]
		calls := now.calls - was.calls
		if calls <= 0 {
			continue
		}
		text := Normalize(now.query)
		st := byText[text]
		if st == nil {
			st = &Statement{Query: text, Shape: Shape(now.query)}
			byText[text] = st
		}
		st.Calls += calls
		st.TotalMs += now.totalMs - was.totalMs
		st.Rows += now.rows - was.rows
		st.WALBytes += now.wal - was.wal
	}
	out := make([]Statement, 0, len(byText))
	for _, st := range byText {
		st.MeanMs = st.TotalMs / float64(st.Calls)
		if runs > 0 {
			st.CallsPerRun = float64(st.Calls) / float64(runs)
			st.MsPerRun = st.TotalMs / float64(runs)
		}
		out = append(out, *st)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Calls != out[j].Calls {
			return out[i].Calls > out[j].Calls
		}
		return out[i].Query < out[j].Query
	})
	return out
}

var (
	shapeTransaction = regexp.MustCompile(`(?i)^\s*(begin|commit|rollback|savepoint|release|start transaction|end)\b`)
	shapeSession     = regexp.MustCompile(`(?i)^\s*(set|reset|show|discard|deallocate|listen|unlisten)\b`)
	shapeInsert      = regexp.MustCompile(`(?i)\binsert\s+into\s+([\w."]+)`)
	shapeUpdate      = regexp.MustCompile(`(?i)\bupdate\s+(?:only\s+)?([\w."]+)`)
	shapeDelete      = regexp.MustCompile(`(?i)\bdelete\s+from\s+(?:only\s+)?([\w."]+)`)
	shapeFrom        = regexp.MustCompile(`(?i)\b(?:from|join)\s+(?:only\s+)?([\w."]+)`)
	shapeCTE         = regexp.MustCompile(`(?i)\b(\w+)\s+as\s+(?:not\s+)?(?:materialized\s*)?\(`)
	shapeCall        = regexp.MustCompile(`(?i)^\s*select\s+([\w.]+)\s*\(`)
)

// Shape names a statement by its verb and main table, "INSERT runs",
// "UPDATE usage_daily", "SELECT run_steps", "CALL pgque.receive", "TX BEGIN".
// It is a best effort that groups texts which differ only in column lists and
// predicates; an unknown statement keeps its first word.
func Shape(query string) string {
	q := strings.TrimSpace(stripLeadingComments(query))
	if q == "" {
		return "(empty)"
	}
	if m := shapeTransaction.FindStringSubmatch(q); m != nil {
		return "TX " + strings.ToUpper(m[1])
	}
	if m := shapeSession.FindStringSubmatch(q); m != nil {
		return "SESSION " + strings.ToUpper(m[1])
	}
	lower := strings.ToLower(q)
	if m := shapeInsert.FindStringSubmatch(q); m != nil && (strings.HasPrefix(lower, "insert") || strings.HasPrefix(lower, "with")) {
		return "INSERT " + table(m[1])
	}
	if strings.HasPrefix(lower, "update") || strings.HasPrefix(lower, "with") {
		if name := updatedTable(q); name != "" {
			return "UPDATE " + name
		}
	}
	if m := shapeDelete.FindStringSubmatch(q); m != nil && (strings.HasPrefix(lower, "delete") || strings.HasPrefix(lower, "with")) {
		return "DELETE " + table(m[1])
	}
	if strings.HasPrefix(lower, "select") || strings.HasPrefix(lower, "with") {
		if name := selectedTable(q); name != "" {
			return "SELECT " + name
		}
		// A select with no table is a function call: set_config, pgque.send.
		if m := shapeCall.FindStringSubmatch(q); m != nil {
			return "CALL " + strings.ToLower(m[1])
		}
		return "SELECT (no table)"
	}
	first, _, _ := strings.Cut(lower, " ")
	return strings.ToUpper(first)
}

// selectedTable is the first table a select reads: not a common table
// expression the statement defines, and a table in preference to a function in
// FROM (unnest, jsonb_to_recordset), which is the answer only when nothing else
// is read.
func selectedTable(q string) string {
	ctes := map[string]bool{}
	for _, m := range shapeCTE.FindAllStringSubmatch(q, -1) {
		ctes[strings.ToLower(m[1])] = true
	}
	function := ""
	for _, loc := range shapeFrom.FindAllStringSubmatchIndex(q, -1) {
		name := table(q[loc[2]:loc[3]])
		if ctes[name] {
			continue
		}
		if strings.HasPrefix(q[loc[3]:], "(") {
			if function == "" {
				function = name
			}
			continue
		}
		return name
	}
	return function
}

// updatedTable is the table of the first UPDATE that is a statement and not the
// "FOR UPDATE" of a lock clause or the "DO UPDATE" of an upsert.
func updatedTable(q string) string {
	for _, loc := range shapeUpdate.FindAllStringSubmatchIndex(q, -1) {
		before := strings.ToLower(strings.TrimRight(q[:loc[0]], " \t\n"))
		if strings.HasSuffix(before, "for") || strings.HasSuffix(before, "do") || strings.HasSuffix(before, "no key") {
			continue
		}
		return table(q[loc[2]:loc[3]])
	}
	return ""
}

func table(name string) string {
	name = strings.ReplaceAll(name, `"`, "")
	name = strings.TrimPrefix(name, "public.")
	return strings.ToLower(name)
}

func stripLeadingComments(q string) string {
	for {
		trimmed := strings.TrimSpace(q)
		if !strings.HasPrefix(trimmed, "/*") {
			return trimmed
		}
		end := strings.Index(trimmed, "*/")
		if end < 0 {
			return trimmed
		}
		q = trimmed[end+2:]
	}
}

// ShapeRow is the calls of one shape.
type ShapeRow struct {
	Shape       string  `json:"shape"`
	Statements  int     `json:"statements"`
	Calls       int64   `json:"calls"`
	CallsPerRun float64 `json:"calls_per_run"`
	MsPerRun    float64 `json:"ms_per_run"`
}

// Shapes groups the statement table by Shape, most calls first.
func Shapes(statements []Statement) []ShapeRow {
	by := map[string]*ShapeRow{}
	for _, st := range statements {
		row := by[st.Shape]
		if row == nil {
			row = &ShapeRow{Shape: st.Shape}
			by[st.Shape] = row
		}
		row.Statements++
		row.Calls += st.Calls
		row.CallsPerRun += st.CallsPerRun
		row.MsPerRun += st.MsPerRun
	}
	out := make([]ShapeRow, 0, len(by))
	for _, row := range by {
		out = append(out, *row)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Calls != out[j].Calls {
			return out[i].Calls > out[j].Calls
		}
		return out[i].Shape < out[j].Shape
	})
	return out
}
