//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func acceptedRun(job *domain.Job, key string) *domain.JobRun {
	return &domain.JobRun{
		ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, TriggeredBy: domain.TriggerCron,
		IdempotencyKey: key, QueueName: job.Queue, ExecutionMode: job.ExecutionMode,
	}
}

func enqueueAccepted(ctx context.Context, q *queue.PgQueQueue, runs []*domain.JobRun) error {
	return mustWithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		return q.EnqueueAcceptedBatchInTx(txCtx, tx, runs)
	})
}

func mustWithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	return store.New(testDB.Pool).WithTx(ctx, fn)
}

func TestTRIG047_AcceptedBatchCreatesClaimableRunsInFewRoundTrips(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	projects := []string{newID(), newID()}
	runs := make([]*domain.JobRun, 0, 10*len(projects))
	for _, projectID := range projects {
		for range 10 {
			job := mustCreateJob(t, ctx, st, projectID)
			runs = append(runs, acceptedRun(job, "schedule:"+job.ID))
		}
	}
	later := time.Now().Add(time.Hour)
	runs[0].ScheduledAt = &later

	counter := &testutil.RoundTrips{ScopedOnly: true}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(t, err)
	defer pool.Close()
	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool,
		queue.WithBackpressureController(queue.NewBackpressure(pool, queue.BackpressureConfig{
			DefaultMaxTokens: 100, DefaultRefillPerSec: 1,
		}, true))), queue.PgQueConfig{TickInterval: 10 * time.Millisecond, ConsumerName: "accepted-" + newID()})
	// The route of a queue is set up once per process.
	require.NoError(t, q.PrepareRouteForJob(ctx, &domain.Job{ID: runs[0].JobID, ProjectID: runs[0].ProjectID}))
	require.NoError(t, q.PrepareRouteForJob(ctx, &domain.Job{ID: runs[10].JobID, ProjectID: runs[10].ProjectID}))

	require.NoError(t, store.New(pool).WithTx(counter.Scope(ctx), func(txCtx context.Context, tx store.DBTX) error {
		return q.EnqueueAcceptedBatchInTx(txCtx, tx, runs)
	}))
	assert.Less(t, counter.Count(), int64(len(runs)), "the cost grows with projects and routes, not with runs")

	var queued, scheduled, keys, ready int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE state = 'queued'), count(*) FILTER (WHERE state = 'scheduled'),
		       (SELECT count(*) FROM trigger_keys),
		       (SELECT count(*) FROM strait_pgque_ready_events e JOIN runs ready ON ready.id = e.run_id)
		FROM runs`).Scan(&queued, &scheduled, &keys, &ready))
	assert.Equal(t, len(runs)-1, queued)
	assert.Equal(t, 1, scheduled)
	assert.Equal(t, len(runs), keys)
	assert.Equal(t, len(runs)-1, ready)

	var tokens float64
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT tokens FROM project_rate_limits WHERE project_id = $1`, projects[0]).Scan(&tokens))
	assert.InDelta(t, 90, tokens, 2, "each run spends one backpressure token")
}

func TestTRIG025_AcceptedBatchWithAHeldKeyCreatesNothing(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)
	q := mustQueue(t)

	projectID := newID()
	first, second := mustCreateJob(t, ctx, st, projectID), mustCreateJob(t, ctx, st, projectID)
	require.NoError(t, q.PrepareRouteForJob(ctx, first))
	require.NoError(t, enqueueAccepted(ctx, q, []*domain.JobRun{acceptedRun(first, "schedule:held")}))

	err := enqueueAccepted(ctx, q, []*domain.JobRun{
		acceptedRun(second, "schedule:free"), acceptedRun(first, "schedule:held"),
	})
	require.ErrorIs(t, err, domain.ErrIdempotencyConflict)

	var runs int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs`).Scan(&runs))
	assert.Equal(t, 1, runs)
}

func TestTRIG045_AcceptedBatchOverBackpressureCreatesNothing(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)

	projectID := newID()
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool,
		queue.WithBackpressureController(queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
			DefaultMaxTokens: 1, DefaultRefillPerSec: 1,
		}, true))), queue.PgQueConfig{})
	job := mustCreateJob(t, ctx, st, projectID)
	require.NoError(t, q.PrepareRouteForJob(ctx, job))

	err := enqueueAccepted(ctx, q, []*domain.JobRun{acceptedRun(job, "a"), acceptedRun(job, "b")})
	require.ErrorIs(t, err, queue.ErrEnqueueThrottled)

	var runs int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs`).Scan(&runs))
	assert.Zero(t, runs)
}

func TestTRIG045_AcceptedBatchOnANewRouteCreatesNothingUntilItIsPrepared(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	st := mustStore(t)
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{})
	job := mustCreateJob(t, ctx, st, newID())
	runs := []*domain.JobRun{acceptedRun(job, "a"), acceptedRun(job, "b")}

	var unprepared *queue.UnpreparedRoutesError
	require.ErrorAs(t, enqueueAccepted(ctx, q, runs), &unprepared)
	require.Len(t, unprepared.RouteKeys, 1)

	require.NoError(t, q.PrepareRoutes(ctx, unprepared.RouteKeys))
	require.NoError(t, enqueueAccepted(ctx, q, runs))

	var created int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs`).Scan(&created))
	assert.Equal(t, 2, created)
}

// The runs of a batch are inserted in a pipeline; executors still hear of them
// once the transaction commits.
func TestTRIG047_AcceptedBatchWakesExecutorsOnCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	pool := testutil.WakingPool(t, testDB.ConnStr)
	q := queueOn(t, pool)
	projectID := newID()
	runs := []*domain.JobRun{
		acceptedRun(mustCreateJob(t, ctx, st, projectID), ""),
		acceptedRun(mustCreateJob(t, ctx, st, projectID), ""),
	}
	require.NoError(t, q.PrepareRouteForJob(ctx, &domain.Job{}))
	listener := listenQueueWake(t, ctx)
	defer listener.Close(context.Background())

	require.NoError(t, store.New(pool).WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		return q.EnqueueAcceptedBatchInTx(txCtx, tx, runs)
	}))

	assert.Equal(t, 1, countQueueWakeNotifications(t, ctx, listener))
}
