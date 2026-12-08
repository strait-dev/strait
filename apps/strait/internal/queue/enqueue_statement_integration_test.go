//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"
	"strait/internal/usage"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countedQueue is a queue wired as the server wires it, whose round trips are counted.
type countedQueue struct {
	*queue.PgQueQueue
	pool  *pgxpool.Pool
	trips *testutil.RoundTrips
}

func newCountedQueue(t *testing.T, ctx context.Context, limits string, leased bool) countedQueue {
	t.Helper()
	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	trips := &testutil.RoundTrips{ScopedOnly: true}
	pool, err := testDB.TracedPool(ctx, trips)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool, Limits: parsed})
	require.NoError(t, err)
	if leased {
		runCtx, stop := context.WithCancel(context.Background())
		var background conc.WaitGroup
		background.Go(func() { assert.NoError(t, svc.RunLeases(runCtx)) })
		t.Cleanup(func() { stop(); background.Wait() })
	}
	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
		TickInterval: 10 * time.Millisecond, ConsumerName: "counted-" + newID(), ReceiveWindow: 100,
		RunAdmission: queue.UsageRunAdmission(svc), RunCounter: queue.UsageRunCounter(svc),
	})
	tickerCtx, stopTicker := context.WithCancel(context.Background())
	var ticker conc.WaitGroup
	ticker.Go(func() { q.RunTicker(tickerCtx) })
	t.Cleanup(func() { stopTicker(); ticker.Wait() })
	return countedQueue{PgQueQueue: q, pool: pool, trips: trips}
}

// roundTrips reports how many round trips fn made with the context it is given.
func (q countedQueue) roundTrips(ctx context.Context, fn func(ctx context.Context)) int64 {
	q.trips.Reset()
	fn(q.trips.Scope(ctx))
	return q.trips.Count()
}

// runUsage is the committed usage of the runs meter: the daily total and what leases
// counted and have not flushed.
func runUsage(t *testing.T, ctx context.Context, projectID string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT (SELECT COALESCE(SUM(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'runs')
		     + (SELECT COALESCE(SUM(s.consumed), 0) FROM usage_lease_stripes s
		        JOIN usage_leases l ON l.id = s.lease_id WHERE l.project_id = $1 AND l.meter = 'runs')`, projectID).Scan(&n))
	return n
}

func readyEvents(t *testing.T, ctx context.Context, runID string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = $1`, runID).Scan(&n))
	return n
}

func TestEnqueueStatement_Integration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	setup := func(t *testing.T) (string, *domain.Job) {
		t.Helper()
		mustClean(t, ctx)
		projectID := testutil.ID("enqueue-statement-" + newID())
		return projectID, mustCreateJob(t, ctx, mustStore(t), projectID)
	}
	newRun := func(job *domain.Job) *domain.JobRun {
		return &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Priority: 1}
	}
	claimable := func(t *testing.T, q countedQueue, run *domain.JobRun) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			claimed, err := q.DequeueN(ctx, 10)
			require.NoError(c, err)
			require.Len(c, claimed, 1)
			assert.Equal(c, run.ID, claimed[0].ID)
		}, 10*time.Second, 20*time.Millisecond)
	}

	t.Run("RUNS-018 a trigger's run, count and ready event are one round trip", func(t *testing.T) {
		projectID, job := setup(t)
		q := newCountedQueue(t, ctx, "", false)
		require.NoError(t, q.Enqueue(ctx, newRun(job)))

		run := newRun(job)
		trips := q.roundTrips(ctx, func(ctx context.Context) { require.NoError(t, q.Enqueue(ctx, run)) })

		assert.EqualValues(t, 1, trips)
		assert.EqualValues(t, 2, runUsage(t, ctx, projectID))
		assert.EqualValues(t, 1, readyEvents(t, ctx, run.ID))
		assert.Equal(t, domain.RunStateQueued, run.Status)
		assert.False(t, run.CreatedAt.IsZero())
	})

	t.Run("RUNS-018 a sent event is claimed", func(t *testing.T) {
		_, job := setup(t)
		q := newCountedQueue(t, ctx, "", false)
		run := newRun(job)
		require.NoError(t, q.Enqueue(ctx, run))
		claimable(t, q, run)
	})

	t.Run("USE-036 a run counted on a lease is one round trip", func(t *testing.T) {
		projectID, job := setup(t)
		q := newCountedQueue(t, ctx, `{"default":{"runs_per_day":100000}}`, true)
		require.Eventually(t, func() bool {
			require.NoError(t, q.Enqueue(ctx, newRun(job)))
			var leases int
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT count(*) FROM usage_leases WHERE project_id = $1`, projectID).Scan(&leases))
			return leases == 1
		}, 10*time.Second, 20*time.Millisecond)
		require.NoError(t, q.Enqueue(ctx, newRun(job)))
		before := runUsage(t, ctx, projectID)

		trips := q.roundTrips(ctx, func(ctx context.Context) { require.NoError(t, q.Enqueue(ctx, newRun(job))) })

		assert.EqualValues(t, 1, trips)
		assert.Equal(t, before+1, runUsage(t, ctx, projectID))

		t.Run("a lease taken back counts the run in the database instead", func(t *testing.T) {
			_, err := testDB.Pool.Exec(ctx, `DELETE FROM usage_leases WHERE project_id = $1`, projectID)
			require.NoError(t, err)
			before := runUsage(t, ctx, projectID)
			run := newRun(job)

			require.NoError(t, q.Enqueue(ctx, run))

			assert.Equal(t, before+1, runUsage(t, ctx, projectID))
			assert.EqualValues(t, 1, readyEvents(t, ctx, run.ID))
		})
	})

	t.Run("RUNS-209 a limit decided by the database refuses and leaves nothing", func(t *testing.T) {
		projectID, job := setup(t)
		q := newCountedQueue(t, ctx, `{"default":{"runs_per_day":1}}`, false)
		require.NoError(t, q.Enqueue(ctx, newRun(job)))

		refused := newRun(job)
		require.ErrorIs(t, q.Enqueue(ctx, refused), usage.ErrOverLimit)

		assert.EqualValues(t, 1, runUsage(t, ctx, projectID))
		assert.EqualValues(t, 1, jobRunCount(t, ctx, projectID))
		assert.Zero(t, readyEvents(t, ctx, refused.ID))
	})

	t.Run("USE-006 a keyed trigger claims its key and writes in four round trips, and its repeat writes nothing", func(t *testing.T) {
		projectID, job := setup(t)
		q := newCountedQueue(t, ctx, "", false)
		require.NoError(t, q.Enqueue(ctx, newRun(job)))
		keyed := func() *domain.JobRun {
			run := newRun(job)
			run.IdempotencyKey = "key-1"
			return run
		}

		first := keyed()
		trips := q.roundTrips(ctx, func(ctx context.Context) { require.NoError(t, q.Enqueue(ctx, first)) })
		repeat := keyed()
		require.ErrorIs(t, q.Enqueue(ctx, repeat), domain.ErrIdempotencyConflict)

		assert.EqualValues(t, 4, trips, "begin, claim, run and commit")
		assert.EqualValues(t, 2, runUsage(t, ctx, projectID))
		assert.Zero(t, readyEvents(t, ctx, repeat.ID))
	})

	t.Run("RUNS-018 a caller's transaction takes one round trip and rolls back whole", func(t *testing.T) {
		projectID, job := setup(t)
		q := newCountedQueue(t, ctx, "", false)
		require.NoError(t, q.Enqueue(ctx, newRun(job)))
		tx, err := q.pool.Begin(ctx)
		require.NoError(t, err)
		run := newRun(job)

		trips := q.roundTrips(ctx, func(ctx context.Context) { require.NoError(t, q.EnqueueInTx(ctx, tx, run)) })
		require.NoError(t, tx.Rollback(ctx))

		assert.EqualValues(t, 1, trips)
		assert.EqualValues(t, 1, runUsage(t, ctx, projectID))
		assert.Zero(t, readyEvents(t, ctx, run.ID))
		assert.EqualValues(t, 1, jobRunCount(t, ctx, projectID))
	})

	t.Run("RUNS-018 a run of a job that does not exist is refused and leaves nothing", func(t *testing.T) {
		projectID, job := setup(t)
		q := newCountedQueue(t, ctx, "", false)
		require.NoError(t, q.Enqueue(ctx, newRun(job)))
		run := newRun(job)
		run.JobID = newID()

		err := q.Enqueue(ctx, run)

		_, terminal := queue.AsTerminalEnqueue(err)
		require.True(t, terminal, "got %v", err)
		assert.EqualValues(t, 1, runUsage(t, ctx, projectID))
		assert.Zero(t, readyEvents(t, ctx, run.ID))
	})

	t.Run("RUNS-018 a delayed run is counted and sends no event", func(t *testing.T) {
		projectID, job := setup(t)
		q := newCountedQueue(t, ctx, "", false)
		run := newRun(job)
		run.ScheduledAt = new(time.Now().Add(time.Hour))

		require.NoError(t, q.Enqueue(ctx, run))

		assert.Equal(t, domain.RunStateScheduled, run.Status)
		assert.EqualValues(t, 1, runUsage(t, ctx, projectID))
		assert.Zero(t, readyEvents(t, ctx, run.ID))
	})
}
