//go:build integration || crash

package testutil

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"
)

// indexUsageFileEnv names a file that collects how often each index of each test database was
// scanned. A suite run with it set leaves one "table index scans" line per index per database,
// appended just before the database is dropped, so the lines of every package and process can be
// summed to find indexes that no test reads through.
const indexUsageFileEnv = "STRAIT_TEST_INDEX_USAGE_FILE"

// recordIndexUsage appends the index scan counts of the database at connStr to the file named
// by indexUsageFileEnv. It does nothing when the variable is unset, and a failure to record is
// ignored: it must never fail a test.
func recordIndexUsage(ctx context.Context, connStr string) {
	path := os.Getenv(indexUsageFileEnv)
	if path == "" {
		return
	}
	conn, err := pgx.Connect(ctx, connStr)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close(ctx) }()
	// Backends report their counts when a transaction ends and the connection is idle, at most
	// once a second.
	if _, err := conn.Exec(ctx, `SELECT pg_sleep(1.2)`); err != nil {
		return
	}
	rows, err := conn.Query(ctx, `SELECT relname, indexrelname, idx_scan FROM pg_stat_user_indexes WHERE schemaname = 'public'`)
	if err != nil {
		return
	}
	defer rows.Close()
	var lines []byte
	for rows.Next() {
		var table, index string
		var scans int64
		if err := rows.Scan(&table, &index, &scans); err != nil {
			return
		}
		lines = fmt.Appendf(lines, "%s %s %d\n", table, index, scans)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer func() { _ = file.Close() }()
	_, _ = file.Write(lines)
}
