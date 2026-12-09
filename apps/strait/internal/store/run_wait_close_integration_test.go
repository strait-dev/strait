//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seedEventWaits gives a run `open` event waits that wait and `closed` ones that have ended, the
// shape of a parent that fans out and loops. The statistics are refreshed so the planner sees the
// skew.
func seedEventWaits(tb testing.TB, ctx context.Context, projectID, runID string, open, closed int) {
	tb.Helper()
	for _, tc := range []struct {
		prefix, status string
		count          int
	}{{"open", "waiting", open}, {"closed", "canceled", closed}} {
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO event_triggers (id, event_key, project_id, source_type, job_run_id, status, expires_at)
			SELECT $4::text || '-' || $2::text || '-' || g, $4::text || '-key-' || $2::text || '-' || g, $1::uuid, 'event', $2::uuid, $5::text,
			       now() + interval '1 hour'
			FROM generate_series(1, $3::int) g`, projectID, runID, tc.count, tc.prefix, tc.status)
		require.NoError(tb, err)
	}
	_, err := testDB.Pool.Exec(ctx, `ANALYZE event_triggers`)
	require.NoError(tb, err)
}

// moveCapture records the last statement a pool sends that contains a marker.
type moveCapture struct {
	marker string
	mu     sync.Mutex
	sql    string
	args   []any
}

func (c *moveCapture) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, c.marker) {
		c.mu.Lock()
		c.sql, c.args = data.SQL, data.Args
		c.mu.Unlock()
	}
	return ctx
}

func (c *moveCapture) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// eventTriggerAccess is what a statement did to event_triggers: the rows its scans read, and
// how it found them.
type eventTriggerAccess struct {
	rowsRead int64
	scans    []string
}

// explainEventTriggerAccess runs move in a transaction it rolls back, to capture the statement
// the move sends, and then explains that statement with its real arguments against the same data.
func explainEventTriggerAccess(tb testing.TB, ctx context.Context, move func(q *store.Queries) error) eventTriggerAccess {
	tb.Helper()
	capture := &moveCapture{marker: "run_wait_close"}
	pool, err := testDB.TracedPool(ctx, capture)
	require.NoError(tb, err)
	defer pool.Close()

	tx, err := pool.Begin(ctx)
	require.NoError(tb, err)
	require.NoError(tb, move(store.New(tx)))
	require.NoError(tb, tx.Rollback(ctx))
	capture.mu.Lock()
	sqlText, args := capture.sql, capture.args
	capture.mu.Unlock()
	require.NotEmpty(tb, sqlText, "the move sent no statement with the wait close effect")

	tx, err = testDB.Pool.Begin(ctx)
	require.NoError(tb, err)
	defer func() { _ = tx.Rollback(ctx) }()
	var planJSON []byte
	require.NoError(tb, tx.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+sqlText, args...).Scan(&planJSON))

	var plans []struct {
		Plan map[string]any `json:"Plan"`
	}
	require.NoError(tb, json.Unmarshal(planJSON, &plans))
	var access eventTriggerAccess
	var walk func(node map[string]any)
	walk = func(node map[string]any) {
		nodeType, _ := node["Node Type"].(string)
		if relation, _ := node["Relation Name"].(string); relation == "event_triggers" && nodeType != "ModifyTable" {
			loops, _ := node["Actual Loops"].(float64)
			rows, _ := node["Actual Rows"].(float64)
			removed, _ := node["Rows Removed by Filter"].(float64)
			access.rowsRead += int64((rows + removed) * max(loops, 1))
			access.scans = append(access.scans, nodeType)
		}
		for _, key := range []string{"Plans"} {
			children, _ := node[key].([]any)
			for _, child := range children {
				walk(child.(map[string]any))
			}
		}
	}
	walk(plans[0].Plan)
	return access
}

func TestRunWaitCloseReadsOnlyWhatItCloses(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	// A run that holds most of the event waits must not make a move read them all.
	setup := func(t *testing.T, state domain.RunStateName, open, closed int) *domain.JobRun {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-wait-close"))
		run := baseRun(job, newID())
		run.Status = state
		require.NoError(t, q.CreateRun(ctx, run))
		seedEventWaits(t, ctx, job.ProjectID, run.ID, open, closed)
		return run
	}
	waiting := func(t *testing.T, runID string) int {
		t.Helper()
		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM event_triggers WHERE job_run_id = $1 AND status = 'waiting'`, runID).Scan(&n))
		return n
	}

	t.Run("RUNS-150 a move that ends no wait reads none of the waits of the run", func(t *testing.T) {
		run := setup(t, domain.RunStateRunning, 20000, 20000)
		access := explainEventTriggerAccess(t, ctx, func(q *store.Queries) error {
			return q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil)
		})
		assert.Less(t, access.rowsRead, int64(50), "rows of event_triggers read to move a run into waiting: %v", access.scans)
	})

	t.Run("RUNS-148 a run that is queued again with no children to close reads none of its waits", func(t *testing.T) {
		run := setup(t, domain.RunStateWaiting, 50000, 0)
		access := explainEventTriggerAccess(t, ctx, func(q *store.Queries) error {
			return q.UpdateRunStatus(ctx, run.ID, domain.RunStateWaiting, domain.RunStateQueued, nil)
		})
		assert.Less(t, access.rowsRead, int64(100), "rows of event_triggers read to queue a run with 50,000 open waits: %v", access.scans)

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))
		assert.Equal(t, 50000, waiting(t, run.ID), "waits for events stay open when a run is queued again")
	})

	t.Run("RUNS-148 a run that is queued again closes the waits for its children and keeps the rest", func(t *testing.T) {
		run := setup(t, domain.RunStateWaiting, 3, 0)
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO event_triggers (id, event_key, project_id, source_type, job_run_id, expires_at)
			SELECT 'child-wait-' || g, 'spawn-await:' || g, $1::uuid, 'event', $2::uuid, now() + interval '1 hour'
			FROM generate_series(1, 5000) g`, run.ProjectID, run.ID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `INSERT INTO run_child_waits (run_id, remaining_children) VALUES ($1, 5000)`, run.ID)
		require.NoError(t, err)

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))
		var closed int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM event_triggers WHERE job_run_id = $1 AND status = 'canceled'`, run.ID).Scan(&closed))
		assert.Equal(t, 5000, closed)
		assert.Equal(t, 3, waiting(t, run.ID), "waits for events stay open when a run is queued again")
	})

	t.Run("RUNS-150 a run that ends closes every open wait and never scans the table", func(t *testing.T) {
		run := setup(t, domain.RunStateRunning, 2000, 40000)
		access := explainEventTriggerAccess(t, ctx, func(q *store.Queries) error {
			return q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil)
		})
		assert.NotContains(t, access.scans, "Seq Scan", "how event_triggers was read")
		assert.Less(t, access.rowsRead, int64(2100), "rows of event_triggers read to end a run with 2,000 open waits")

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
		assert.Zero(t, waiting(t, run.ID), "the open waits of a finished run are closed")
	})

	t.Run("RUNS-150 another run ends without scanning the table the heavy run fills", func(t *testing.T) {
		heavy := setup(t, domain.RunStateWaiting, 100000, 0)
		other := baseRun(&domain.Job{ID: heavy.JobID, ProjectID: heavy.ProjectID}, newID())
		other.Status = domain.RunStateRunning
		require.NoError(t, q.CreateRun(ctx, other))
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO event_triggers (id, event_key, project_id, source_type, job_run_id, expires_at)
			VALUES ('other-wait', 'other-key', $1::uuid, 'event', $2::uuid, now() + interval '1 hour')`,
			other.ProjectID, other.ID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `ANALYZE event_triggers`)
		require.NoError(t, err)

		access := explainEventTriggerAccess(t, ctx, func(q *store.Queries) error {
			return q.UpdateRunStatus(ctx, other.ID, domain.RunStateRunning, domain.RunStateCompleted, nil)
		})
		assert.NotContains(t, access.scans, "Seq Scan", "how event_triggers was read")
		assert.Less(t, access.rowsRead, int64(100), "rows of event_triggers read to end a run with one open wait")
	})
}

// BenchmarkRunWaitClose takes a run through running, waiting, queued and running again while it
// holds event waits that stay open: the moves a run that sleeps and wakes goes through. The
// control holds none.
func BenchmarkRunWaitClose(b *testing.B) {
	ctx := context.Background()
	q := store.New(testDB.Pool)

	for _, tc := range []struct {
		name string
		open int
	}{
		{"none", 0},
		{"open_20000", 20000},
	} {
		b.Run(tc.name, func(b *testing.B) {
			require.NoError(b, testDB.CleanTables(ctx))
			job := baseJob(newID(), testutil.ID("project-wait-close-bench"))
			require.NoError(b, q.CreateJob(ctx, job))
			run := baseRun(job, newID())
			run.Status = domain.RunStateRunning
			require.NoError(b, q.CreateRun(ctx, run))
			seedEventWaits(b, ctx, job.ProjectID, run.ID, tc.open, 0)
			b.ReportAllocs()

			for b.Loop() {
				require.NoError(b, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
				require.NoError(b, q.UpdateRunStatus(ctx, run.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))
				require.NoError(b, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
			}
		})
	}
}
