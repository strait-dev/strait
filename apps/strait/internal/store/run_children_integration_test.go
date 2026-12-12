//go:build integration

package store_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/samber/lo"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

type parentAndChildren struct {
	parent *domain.JobRun
	kids   []*domain.JobRun
}

func remainingChildren(t *testing.T, ctx context.Context, parentID string) int {
	t.Helper()
	var remaining int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT remaining_children FROM run_child_waits WHERE run_id = $1`, parentID).Scan(&remaining))
	return remaining
}

func queuedMoves(t *testing.T, ctx context.Context, runID string) int {
	t.Helper()
	var moves int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM run_events WHERE run_id = $1 AND data ->> 'from' = 'waiting' AND data ->> 'to' = 'queued'`,
		runID).Scan(&moves))
	return moves
}

// openWaits returns the status of the event wait the parent holds on each child, in order.
func openWaits(t *testing.T, ctx context.Context, parentID string, kids []*domain.JobRun) []string {
	t.Helper()
	return lo.Map(kids, func(kid *domain.JobRun, _ int) string {
		var status string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT status FROM event_triggers WHERE job_run_id = $1 AND event_key = $2`,
			parentID, domain.SpawnAwaitEventKeyPrefix+kid.ID).Scan(&status))
		return status
	})
}

// SDK-088: a child closes only the wait opened for it, however it ends, and the end that closes
// the last one queues the parent again.
func TestRunChildWaits(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	running := domain.RunStateRunning
	waitingParent := func(t *testing.T) (*domain.Job, *domain.JobRun) {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-child-waits"))
		parent := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &running})
		require.NoError(t, q.UpdateRunStatus(ctx, parent.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
		return job, parent
	}
	child := func(t *testing.T, job *domain.Job, parent *domain.JobRun) *domain.JobRun {
		t.Helper()
		return testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &running, ParentRunID: &parent.ID})
	}
	spawn := func(t *testing.T, awaited int) parentAndChildren {
		t.Helper()
		job, parent := waitingParent(t)
		kids := lo.Times(awaited, func(int) *domain.JobRun {
			kid := child(t, job, parent)
			testutil.MustAwaitChild(t, ctx, q, parent, kid.ID)
			return kid
		})
		return parentAndChildren{parent: parent, kids: kids}
	}
	complete := func(ctx context.Context, q *store.Queries, run *domain.JobRun) error {
		return q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now()})
	}
	state := func(t *testing.T, runID string) domain.RunStateName {
		t.Helper()
		run, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		return run.Status
	}

	t.Run("SDK-088 the last awaited child to end queues the parent", func(t *testing.T) {
		f := spawn(t, 2)

		require.NoError(t, complete(ctx, q, f.kids[0]))
		assert.Equal(t, domain.RunStateWaiting, state(t, f.parent.ID))
		assert.Equal(t, []string{"canceled", "waiting"}, openWaits(t, ctx, f.parent.ID, f.kids))
		assert.Equal(t, 1, remainingChildren(t, ctx, f.parent.ID))

		// The parent is queued by a statement about another run; idle executors still hear of it.
		config, err := pgxpool.ParseConfig(testDB.ConnStr)
		require.NoError(t, err)
		var wakes atomic.Int32
		config.ConnConfig.OnNotice = func(_ *pgconn.PgConn, notice *pgconn.Notice) {
			if notice.Code == "SW001" {
				wakes.Add(1)
			}
		}
		noticing, err := pgxpool.NewWithConfig(ctx, config)
		require.NoError(t, err)
		t.Cleanup(noticing.Close)

		require.NoError(t, store.New(noticing).UpdateRunStatus(ctx, f.kids[1].ID, domain.RunStateRunning, domain.RunStateFailed,
			map[string]any{"finished_at": time.Now(), "failure_reason": domain.FailureReasonJobError}))
		assert.Positive(t, wakes.Load())
		assert.Equal(t, domain.RunStateQueued, state(t, f.parent.ID))
		assert.Equal(t, 0, remainingChildren(t, ctx, f.parent.ID))
		assert.Equal(t, 1, queuedMoves(t, ctx, f.parent.ID), "the resume is a move like any other")
	})

	t.Run("SDK-088 a child nobody awaits neither queues the parent nor holds it back", func(t *testing.T) {
		job, parent := waitingParent(t)
		awaited, detached, unfinished := child(t, job, parent), child(t, job, parent), child(t, job, parent)
		testutil.MustAwaitChild(t, ctx, q, parent, awaited.ID)

		require.NoError(t, complete(ctx, q, detached))
		assert.Equal(t, domain.RunStateWaiting, state(t, parent.ID))
		assert.Equal(t, 1, remainingChildren(t, ctx, parent.ID))

		require.NoError(t, complete(ctx, q, awaited))
		assert.Equal(t, domain.RunStateQueued, state(t, parent.ID))
		assert.Equal(t, domain.RunStateRunning, state(t, unfinished.ID))
	})

	t.Run("SDK-088 the last awaited child does not end a wait for an event", func(t *testing.T) {
		job, parent := waitingParent(t)
		require.NoError(t, q.CreateEventTrigger(ctx, &domain.EventTrigger{
			ID: newID(), EventKey: "approval-" + parent.ID, ProjectID: parent.ProjectID, SourceType: "job_run",
			JobRunID: parent.ID, Status: "waiting", TimeoutSecs: 3600,
			RequestedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour),
		}))
		kid := child(t, job, parent)
		testutil.MustAwaitChild(t, ctx, q, parent, kid.ID)

		require.NoError(t, complete(ctx, q, kid))

		assert.Equal(t, domain.RunStateWaiting, state(t, parent.ID))
		assert.Equal(t, []string{"canceled"}, openWaits(t, ctx, parent.ID, []*domain.JobRun{kid}))
	})

	t.Run("SDK-088 children that end at the same time queue the parent once", func(t *testing.T) {
		f := spawn(t, 20)

		var wg conc.WaitGroup
		errs := make([]error, len(f.kids))
		for i, kid := range f.kids {
			wg.Go(func() { errs[i] = complete(ctx, q, kid) })
		}
		wg.Wait()

		require.NoError(t, errors.Join(errs...))
		assert.Equal(t, domain.RunStateQueued, state(t, f.parent.ID))
		assert.Equal(t, 0, remainingChildren(t, ctx, f.parent.ID))
		assert.Equal(t, 1, queuedMoves(t, ctx, f.parent.ID))
	})

	t.Run("SDK-088 children canceled by one statement are all counted", func(t *testing.T) {
		f := spawn(t, 3)

		ids := lo.Map(f.kids, func(kid *domain.JobRun, _ int) string { return kid.ID })
		canceled, err := q.BulkCancelRuns(ctx, ids, time.Now(), "test")
		require.NoError(t, err)

		assert.Len(t, canceled, 3, "the parent is not part of the result")
		assert.Equal(t, domain.RunStateQueued, state(t, f.parent.ID))
		assert.Equal(t, 0, remainingChildren(t, ctx, f.parent.ID))
	})

	t.Run("SDK-088 a parent canceled with its children stays canceled", func(t *testing.T) {
		f := spawn(t, 1)

		_, err := q.BulkCancelRuns(ctx, []string{f.parent.ID, f.kids[0].ID}, time.Now(), "test")
		require.NoError(t, err)

		assert.Equal(t, domain.RunStateCanceled, state(t, f.parent.ID))
		assert.Equal(t, 0, queuedMoves(t, ctx, f.parent.ID))
	})

	t.Run("SDK-088 a later wait counts only its own children", func(t *testing.T) {
		job, parent := waitingParent(t)
		first := child(t, job, parent)
		testutil.MustAwaitChild(t, ctx, q, parent, first.ID)
		for _, move := range [][2]domain.RunStateName{
			{domain.RunStateWaiting, domain.RunStateQueued},
			{domain.RunStateQueued, domain.RunStateRunning},
			{domain.RunStateRunning, domain.RunStateWaiting},
		} {
			require.NoError(t, q.UpdateRunStatus(ctx, parent.ID, move[0], move[1], nil))
		}
		second := child(t, job, parent)
		testutil.MustAwaitChild(t, ctx, q, parent, second.ID)
		require.Equal(t, 1, remainingChildren(t, ctx, parent.ID))

		require.NoError(t, complete(ctx, q, first))
		assert.Equal(t, domain.RunStateWaiting, state(t, parent.ID))

		require.NoError(t, complete(ctx, q, second))
		assert.Equal(t, domain.RunStateQueued, state(t, parent.ID))
	})

	t.Run("SDK-088 a child end held up behind another awaited spawn leaves the parent waiting", func(t *testing.T) {
		f := spawn(t, 1)
		job, err := q.GetJob(ctx, f.parent.JobID)
		require.NoError(t, err)
		scope, err := store.NewProjectScope(job.ProjectID)
		require.NoError(t, err)

		var wg conc.WaitGroup
		defer wg.Wait()
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		spawning := store.New(tx)
		_, err = spawning.CountChildRunsForUpdate(ctx, scope, f.parent.ID)
		require.NoError(t, err)
		second := testutil.MustCreateRun(t, ctx, spawning, job,
			&testutil.RunOpts{Status: &running, ParentRunID: &f.parent.ID})
		testutil.MustAwaitChild(t, ctx, spawning, f.parent, second.ID)

		// The statement starts while only the first wait exists and stops at the counter.
		var endErr error
		wg.Go(func() { endErr = complete(ctx, q, f.kids[0]) })
		require.Eventually(t, func() bool {
			var blocked bool
			err := testDB.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&blocked)
			return err == nil && blocked
		}, 10*time.Second, 10*time.Millisecond)
		require.NoError(t, tx.Commit(ctx))
		wg.Wait()

		require.NoError(t, endErr)
		assert.Equal(t, domain.RunStateWaiting, state(t, f.parent.ID))
		assert.Equal(t, 1, remainingChildren(t, ctx, f.parent.ID))
	})

	t.Run("SDK-088 a child end that rolls back counts nothing", func(t *testing.T) {
		f := spawn(t, 1)

		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, complete(ctx, store.New(tx), f.kids[0]))
		require.NoError(t, tx.Rollback(ctx))

		assert.Equal(t, domain.RunStateWaiting, state(t, f.parent.ID))
		assert.Equal(t, []string{"waiting"}, openWaits(t, ctx, f.parent.ID, f.kids))
		assert.Equal(t, 1, remainingChildren(t, ctx, f.parent.ID))
	})
}

// SEC-080: the child limit counts every run a run has started, spawned or
// continued into, whether or not that run still exists.
func TestRunStartedChildren(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-started-children"))
	scope, err := store.NewProjectScope(job.ProjectID)
	require.NoError(t, err)
	running, completed := domain.RunStateRunning, domain.RunStateCompleted
	parent := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &running})
	ended := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &completed, ParentRunID: &parent.ID})
	testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &running, ParentRunID: &parent.ID})
	next := testutil.BuildRun(job, &testutil.RunOpts{Status: &running})
	next.ContinuationOf = parent.ID
	require.NoError(t, q.CreateRun(ctx, next))

	// Retention removes a run that ended long ago.
	_, err = testDB.Pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, ended.ID)
	require.NoError(t, err)

	started, err := q.CountChildRunsForUpdate(ctx, scope, parent.ID)
	require.NoError(t, err)
	assert.Equal(t, 3, started)
}

// BenchmarkChildLimitCheck is the check a spawn makes before it creates a
// child, by how many runs the parent has started.
func BenchmarkChildLimitCheck(b *testing.B) {
	ctx := context.Background()
	for _, started := range []int{10, 1000, 10000} {
		b.Run(fmt.Sprintf("started=%d", started), func(b *testing.B) {
			require.NoError(b, testDB.CleanTables(ctx))
			counter := &testutil.RoundTrips{}
			config, err := pgxpool.ParseConfig(testDB.ConnStr)
			require.NoError(b, err)
			config.ConnConfig.Tracer = counter
			pool, err := pgxpool.NewWithConfig(ctx, config)
			require.NoError(b, err)
			b.Cleanup(pool.Close)
			q := store.New(pool)

			job := baseJob(newID(), testutil.ID("project-child-limit"))
			require.NoError(b, q.CreateJob(ctx, job))
			completed := domain.RunStateCompleted
			parent := testutil.MustCreateRun(b, ctx, q, job, nil)
			var wg conc.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range started / 8 {
						run := testutil.BuildRun(job, &testutil.RunOpts{Status: &completed, ParentRunID: &parent.ID})
						assert.NoError(b, q.CreateRun(ctx, run))
					}
				})
			}
			wg.Wait()
			for range started % 8 {
				testutil.MustCreateRun(b, ctx, q, job, &testutil.RunOpts{Status: &completed, ParentRunID: &parent.ID})
			}
			_, err = pool.Exec(ctx, `ANALYZE runs, run_child_waits`)
			require.NoError(b, err)
			scope, err := store.NewProjectScope(job.ProjectID)
			require.NoError(b, err)

			counter.Reset()
			b.ReportAllocs()
			for b.Loop() {
				require.NoError(b, store.WithTx(ctx, pool, func(tx *store.Queries) error {
					_, err := tx.CountChildRunsForUpdate(ctx, scope, parent.ID)
					return err
				}))
			}
			counter.Report(b, b.N)
		})
	}
}
