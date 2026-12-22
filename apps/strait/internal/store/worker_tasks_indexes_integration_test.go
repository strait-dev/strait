//go:build integration

package store_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// An update that changes a column an index names, in its predicate too, writes an entry in every index
// of the table. A worker task changes status three times, so no index names status: those of the open
// tasks name finished_at, which changes once.
func TestWorkerTasksKeepOnlyTheIndexesTheirReadersUse(t *testing.T) {
	ctx := context.Background()

	t.Run("RUNS-188 no index is kept that no query reads", func(t *testing.T) {
		for name, why := range map[string]string{
			"idx_worker_tasks_assignment":     "every lookup by task id is served by the primary key, and none of them reads only the columns of this index",
			"idx_worker_tasks_open_run_owner": "its predicate names status, and idx_worker_tasks_open serves its readers",
			"idx_worker_tasks_worker":         "its key names status",
			"idx_worker_tasks_gateway":        "its predicate names status",
			"idx_worker_tasks_project_worker": "a worker id is global, so the worker index serves the list of a worker and the cascade of deleting one",
		} {
			var found bool
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = $1)`, name).Scan(&found))
			assert.False(t, found, "%s: %s", name, why)
		}
	})

	t.Run("RUNS-188 each reader of worker tasks uses its index", func(t *testing.T) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		projectID, _, _, _ := seedWorkerTaskForBinding(t, ctx, store.New(tx), 1)
		// A long history of 20 workers, with a few open tasks at its end, as a busy project has.
		for _, stmt := range []string{
			`INSERT INTO workers (id, project_id, queue_name, status) SELECT 'plan-' || w, '` + projectID + `', 'q', 'active' FROM generate_series(0, 19) w`,
			`INSERT INTO worker_tasks (worker_id, run_id, project_id, status, assigned_at, finished_at, gateway_id, engine_id, delivered_at)
				SELECT 'plan-' || n % 20, uuidv7(), '` + projectID + `', CASE WHEN n > 19800 THEN 'accepted' ELSE 'completed' END,
				       now() - (20000 - n) * interval '1 second', CASE WHEN n > 19800 THEN NULL ELSE now() END, 'g', 'e', now()
				FROM generate_series(1, 20000) n`,
			`ANALYZE worker_tasks`,
		} {
			_, err := tx.Exec(ctx, stmt)
			require.NoError(t, err)
		}
		const (
			open      = "idx_worker_tasks_open"
			ofWorker  = "idx_worker_tasks_worker_assigned"
			ofGateway = "idx_worker_tasks_gateway_todo"
			ofRun     = "idx_worker_tasks_run"
			// Both the primary key and the index on the run find one row.
			oneTask = "Index Scan using"
			someID  = `'00000000-0000-0000-0000-000000000003'::uuid`
		)
		project := `'` + projectID + `'::uuid`
		for name, tc := range map[string]struct{ index, query string }{
			"the open assignment of a result": {oneTask, `SELECT id FROM worker_tasks WHERE id = ` + someID + `
				AND worker_id = 'plan-1' AND project_id = ` + project + ` AND run_id = ` + someID + ` AND attempt = 1
				AND status IN ('assigned', 'accepted')`},
			"the open task of a run on a worker": {open, `SELECT id FROM worker_tasks WHERE worker_id = 'plan-1'
				AND project_id = ` + project + ` AND run_id = ` + someID + `
				AND finished_at IS NULL AND status IN ('assigned', 'accepted') ORDER BY assigned_at DESC LIMIT 1`},
			"the open tasks of a worker": {open, `SELECT count(*) FROM worker_tasks t WHERE t.worker_id = 'plan-1' AND t.project_id = ` + project + `
				AND t.finished_at IS NULL AND t.status IN ('assigned', 'accepted') AND t.engine_id <> 'other'`},
			"whether a worker can be deleted": {open, `SELECT 1 FROM workers w WHERE w.id = 'plan-1' AND NOT EXISTS (
				SELECT 1 FROM worker_tasks wt WHERE wt.worker_id = w.id AND wt.project_id = w.project_id AND wt.finished_at IS NULL
				AND wt.status IN ('assigned', 'accepted', 'result_received', 'finalizing'))`},
			"the open tasks of every worker": {open, `SELECT worker_id, count(*) FROM worker_tasks t
				WHERE t.finished_at IS NULL AND t.status IN ('assigned', 'accepted') AND t.engine_id <> 'other' GROUP BY 1`},
			"the stored results nobody applied": {open, `SELECT id FROM worker_tasks wt WHERE wt.finished_at IS NULL AND wt.result_status IS NOT NULL
				AND wt.result_received_at < now() - interval '1 minute' AND wt.status = 'result_received' ORDER BY wt.result_received_at LIMIT 100`},
			"the tasks of a run": {ofRun, `SELECT id FROM worker_tasks WHERE run_id = ` + someID + ` AND attempt = 1`},
			"the tasks a gateway has to claim": {ofGateway, `SELECT id FROM worker_tasks WHERE gateway_id = 'g' AND engine_id IS NOT NULL
				AND status = 'assigned' AND delivered_at IS NULL AND finished_at IS NULL ORDER BY id LIMIT 100`},
			"the cancels a gateway has to pass on": {ofGateway, `SELECT id FROM worker_tasks WHERE gateway_id = 'g' AND engine_id IS NOT NULL
				AND cancel_requested_at IS NOT NULL ORDER BY cancel_requested_at LIMIT 100`},
			"the claimed tasks of a gateway": {open, `SELECT id FROM worker_tasks WHERE gateway_id = 'g' AND engine_id IS NOT NULL
				AND status = 'assigned' AND delivered_at IS NOT NULL AND finished_at IS NULL`},
			"a page of the history of a worker": {ofWorker, `SELECT id FROM worker_tasks WHERE worker_id = 'plan-1'
				AND project_id = ` + project + ` ORDER BY assigned_at DESC, id DESC LIMIT 10`},
			"the finished tasks of a worker": {ofWorker, `SELECT id FROM worker_tasks WHERE worker_id = 'plan-1'
				AND project_id = ` + project + ` AND status = 'completed' ORDER BY assigned_at DESC, id DESC LIMIT 10`},
			"the cascade of deleting a worker": {ofWorker, `SELECT 1 FROM worker_tasks WHERE project_id = ` + project + ` AND worker_id = 'plan-1'`},
		} {
			t.Run(name, func(t *testing.T) {
				rows, err := tx.Query(ctx, `EXPLAIN `+tc.query)
				require.NoError(t, err)
				plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
				require.NoError(t, err)
				assert.Contains(t, strings.Join(plan, "\n")+"\n", tc.index)
			})
		}
	})
}

// RUNS-188: an index on a column that the acknowledgement or the answer of a task changes makes each
// of them write an entry in every index of the table, for every run on a worker.
func TestWorkerTaskWritesTouchTheIndexesOnlyWhenTheTaskCloses(t *testing.T) {
	ctx := context.Background()
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	q := store.New(tx)
	projectID, workerID, runID, taskID := seedWorkerTaskForBinding(t, ctx, q, 1)
	scope := scopedProject(projectID)
	answer := store.WorkerAnswer{
		TaskID: taskID, WorkerID: workerID, ProjectID: projectID, RunID: runID, Attempt: 1, Claim: seededClaim,
		Status: "success", Output: []byte(`{"ok":true}`),
	}
	type updates struct{ All, HOT int64 }
	written := func() (n updates) {
		t.Helper()
		require.NoError(t, tx.QueryRow(ctx, `SELECT n_tup_upd, n_tup_hot_upd
			FROM pg_stat_xact_user_tables WHERE relname = 'worker_tasks'`).Scan(&n.All, &n.HOT))
		return n
	}
	before := written()

	require.NoError(t, q.AcknowledgeWorkerTasks(ctx, scope, []store.WorkerAck{{WorkerID: workerID, RunID: runID, TaskID: taskID}}))
	receipts, err := q.RecordWorkerAnswers(ctx, scope, []store.WorkerAnswer{answer})
	require.NoError(t, err)
	require.True(t, receipts[0].Stored)
	open := written()
	require.NoError(t, q.UpdateWorkerTaskStatus(ctx, taskID, domain.WorkerTaskStatusCompleted))
	closed := written()

	assert.Equal(t, updates{All: before.All + 2, HOT: before.HOT + 2}, open, "the acknowledgement and the answer are HOT")
	assert.Equal(t, updates{All: before.All + 3, HOT: before.HOT + 2}, closed, "closing the task takes it out of the open index")
}

// RUNS-188: the readers of open tasks look for finished_at IS NULL, so a task that is open again and
// kept its finished_at would never be found.
func TestWorkerTaskThatOpensAgainHasNoFinishTime(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)
	projectID, workerID, runID, taskID := seedWorkerTaskForBinding(t, ctx, q, 1)
	require.NoError(t, q.UpdateWorkerTaskStatus(ctx, taskID, domain.WorkerTaskStatusFailed))
	_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET state = 'canceled', finished_at = now() WHERE id = $1`, runID)
	require.NoError(t, err)

	late, recorded, err := q.RecordLateWorkerAnswer(ctx, store.WorkerAnswer{
		TaskID: taskID, WorkerID: workerID, ProjectID: projectID, RunID: runID, Attempt: 1, Claim: seededClaim, Status: "success",
	})
	require.NoError(t, err)
	require.True(t, recorded)
	require.Equal(t, taskID, late.ID)

	task, err := q.GetWorkerTask(ctx, taskID)
	require.NoError(t, err)
	assert.Equal(t, domain.WorkerTaskStatusResultReceived, task.Status)
	assert.Nil(t, task.FinishedAt)
	claimed, err := q.ClaimRecoverableWorkerTaskResults(ctx, -time.Minute, 1000)
	require.NoError(t, err)
	assert.True(t, slices.ContainsFunc(claimed, func(task domain.WorkerTask) bool { return task.ID == taskID }), "the sweep finds the late answer")
}
