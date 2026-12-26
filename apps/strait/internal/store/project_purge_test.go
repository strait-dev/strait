package store

import (
	"context"
	"io/fs"
	"regexp"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/migrations"
)

// purgeKeptTables are the project tables the purge leaves: the Record with what
// verifies and completes it, which PurgeRecordBatch removes, the tombstone that lets
// it, and the rows of large values, which the sweep deletes after their objects.
var purgeKeptTables = []string{
	"audit_events_deadletter", "audit_signing_keys", "big_values", "project_tombstones",
	"record_checkpoints", "record_entries", "record_heads", "record_legal_holds",
}

var (
	purgeDeletedTable = regexp.MustCompile(`DELETE FROM ([a-z_]+)`)
	purgeCreatedTable = regexp.MustCompile(`(?s)CREATE TABLE ([a-z_0-9]+) \((.*?)\n\)`)
	purgeRenamedTable = regexp.MustCompile(`(?m)^ALTER TABLE ([a-z_0-9]+) RENAME TO ([a-z_0-9]+);`)
	purgeDroppedTable = regexp.MustCompile(`(?m)^DROP TABLE ([a-z_0-9]+);`)
	purgeProjectCol   = regexp.MustCompile(`(?m)^\s+project_id\s`)
)

// A table that gains a project_id and is missing from the purge would outlive
// its project.
func TestPurgeCoversEveryProjectTable(t *testing.T) {
	t.Parallel()

	var purged []string
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			if m := purgeDeletedTable.FindStringSubmatch(sql); m != nil {
				purged = append(purged, m[1])
			}
			return pgconn.CommandTag{}, nil
		},
		// One run, so that the statements deleting a run's rows run too.
		queryFn: func(context.Context, string, ...any) (pgx.Rows, error) {
			return &mockRows{scanFns: []func(...any) error{func(dest ...any) error {
				id, ok := dest[0].(*string)
				require.True(t, ok)
				*id = "00000000-0000-7000-8000-000000000001"
				return nil
			}}}, nil
		},
	}
	q := New(db)
	for _, step := range purgeSteps {
		_, _, err := step(context.Background(), q, "00000000-0000-7000-8000-000000000002", 100)
		require.NoError(t, err)
	}

	var owned []string
	files, err := fs.Glob(migrations.FS, "*.up.sql")
	require.NoError(t, err)
	for _, file := range files {
		body, err := fs.ReadFile(migrations.FS, file)
		require.NoError(t, err)
		for _, m := range purgeCreatedTable.FindAllStringSubmatch(string(body), -1) {
			if purgeProjectCol.MatchString(m[2]) {
				owned = append(owned, m[1])
			}
		}
		for _, m := range purgeRenamedTable.FindAllStringSubmatch(string(body), -1) {
			if i := slices.Index(owned, m[1]); i >= 0 {
				owned[i] = m[2]
			}
		}
		for _, m := range purgeDroppedTable.FindAllStringSubmatch(string(body), -1) {
			owned = slices.DeleteFunc(owned, func(table string) bool { return table == m[1] })
		}
	}
	require.Greater(t, len(owned), 40, "the schema parse found too few project tables")

	for _, table := range owned {
		kept := slices.Contains(purgeKeptTables, table)
		assert.True(t, kept || slices.Contains(purged, table), "DB-079: project table %s is neither purged nor kept", table)
		assert.False(t, kept && slices.Contains(purged, table), "kept table %s must not be purged", table)
	}
	for _, table := range []string{"runs", "run_attempts", "run_events", "run_slots", "run_state", "run_outputs"} {
		assert.Contains(t, purged, table)
	}
}
