//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every status change of a worker task is a non-HOT update, because status is in the key of the
// worker index and the predicate of the open index, so it writes an entry in every index of the
// table. An index that no query needs costs two such entries per run and one more on the insert.
func TestWorkerTasksKeepOnlyTheIndexesTheirReadersUse(t *testing.T) {
	ctx := context.Background()

	t.Run("RUNS-188 no index is kept that no query reads", func(t *testing.T) {
		for name, why := range map[string]string{
			"idx_worker_tasks_assignment":     "every lookup by task id is served by the primary key, and none of them reads only the columns of this index",
			"idx_worker_tasks_project_worker": "a worker id is global, so the worker index serves the list of a worker and the cascade of deleting one",
		} {
			var found bool
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = $1)`, name).Scan(&found))
			assert.False(t, found, "%s: %s", name, why)
		}
	})

	t.Run("RUNS-188 each reader of worker tasks still has an index to use", func(t *testing.T) {
		for name, tc := range map[string]struct {
			query string
		}{
			"the open assignment of a result": {
				query: `SELECT id FROM worker_tasks WHERE id = '00000000-0000-0000-0000-000000000001'::uuid
					AND worker_id = 'w' AND project_id = '00000000-0000-0000-0000-000000000002'::uuid
					AND run_id = '00000000-0000-0000-0000-000000000003'::uuid AND attempt = 1
					AND status IN ('assigned', 'accepted')`,
			},
			"the open task of a run on a worker": {
				query: `SELECT id FROM worker_tasks WHERE worker_id = 'w'
					AND project_id = '00000000-0000-0000-0000-000000000002'::uuid
					AND run_id = '00000000-0000-0000-0000-000000000003'::uuid
					AND status IN ('assigned', 'accepted') ORDER BY assigned_at DESC LIMIT 1`,
			},
			"the tasks of a run": {
				query: `SELECT id FROM worker_tasks WHERE run_id = '00000000-0000-0000-0000-000000000003'::uuid AND attempt = 1`,
			},
			"the tasks and cancels a gateway still has to deal with": {
				query: `SELECT id FROM worker_tasks WHERE gateway_id = 'g' AND engine_id IS NOT NULL AND status = 'assigned' AND delivered_at IS NULL
					UNION ALL SELECT id FROM worker_tasks WHERE gateway_id = 'g' AND engine_id IS NOT NULL AND cancel_requested_at IS NOT NULL`,
			},
			"the tasks of a worker": {
				query: `SELECT id FROM worker_tasks WHERE worker_id = 'w'
					AND project_id = '00000000-0000-0000-0000-000000000002'::uuid ORDER BY assigned_at DESC LIMIT 10`,
			},
		} {
			t.Run(name, func(t *testing.T) {
				tx, err := testDB.Pool.Begin(ctx)
				require.NoError(t, err)
				defer func() { _ = tx.Rollback(ctx) }()
				_, err = tx.Exec(ctx, `SET LOCAL enable_seqscan = off`)
				require.NoError(t, err)
				rows, err := tx.Query(ctx, `EXPLAIN `+tc.query)
				require.NoError(t, err)
				defer rows.Close()
				var plan string
				for rows.Next() {
					var line string
					require.NoError(t, rows.Scan(&line))
					plan += line + "\n"
				}
				require.NoError(t, rows.Err())
				assert.NotContains(t, plan, "Seq Scan", "some index must serve the query")
			})
		}
	})
}
