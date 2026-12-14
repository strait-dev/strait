//go:build integration

package scheduler_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
)

// intLeadDueRuns leads with a session of its own, as the server does.
func intLeadDueRuns(t *testing.T) scheduler.DueRunLead {
	t.Helper()
	url := getTestDB(t).ConnStr
	return func(ctx context.Context) (scheduler.DueRunSession, bool, error) {
		return store.LeadDueRuns(ctx, url)
	}
}

func intCreateDelayedRun(t *testing.T, ctx context.Context, st *store.Queries, job *domain.Job, scheduledAt time.Time) *domain.JobRun {
	t.Helper()
	run := &domain.JobRun{
		ID:          intNewID(),
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		Status:      domain.RunStateScheduled,
		ScheduledAt: &scheduledAt,
		TriggeredBy: domain.TriggerManual,
	}
	require.NoError(t, st.CreateRun(ctx,
		run))

	return run
}

func intCountRunsByStatus(t *testing.T, ctx context.Context, st *store.Queries, jobID string, status domain.RunStateName) int {
	t.Helper()
	var count int
	require.NoError(t, getTestDB(t).Pool.
		QueryRow(ctx,
			`SELECT COUNT(*)
		FROM runs
		WHERE definition_id = $1::uuid AND state = $2`,

			jobID, status).Scan(&count))

	return count
}

func intWaitForRunStatusCount(t *testing.T, ctx context.Context, st *store.Queries, jobID string, status domain.RunStateName, want int) {
	t.Helper()
	deadline := time.After(3 * time.Second)
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-deadline:
			got := intCountRunsByStatus(t, ctx, st, jobID, status)
			require.Failf(t, "test failure", "timed out waiting for %d %s runs, got %d", want, status, got)
		case <-tick.C:
			if got := intCountRunsByStatus(t, ctx, st, jobID, status); got == want {
				return
			}
		}
	}
}

func TestIntegration_DelayedPoller_ImmediateActivation(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	job := intCreateJob(t, ctx, st, testutil.ID("proj-poller-immediate"))
	intCreateDelayedRun(t, ctx, st, job, time.Now().Add(-time.Minute))

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	concWG.Go(func() {
		scheduler.NewDelayedPoller(st, slog.Default(), time.Hour).Run(runCtx)
		close(done)
	})

	intWaitForRunStatusCount(t, ctx, st, job.ID, domain.RunStateQueued, 1)
	cancel()
	<-done
}

func TestIntegration_DelayedPoller_DrainsABacklogInBatches(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	job := intCreateJob(t, ctx, st, testutil.ID("proj-poller-backlog"))
	for range 7 {
		intCreateDelayedRun(t, ctx, st, job, time.Now().Add(-time.Minute))
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	concWG.Go(func() {
		scheduler.NewDelayedPoller(st, slog.Default(), time.Hour).
			WithBatchLimit(3).
			Run(runCtx)
		close(done)
	})

	intWaitForRunStatusCount(t, ctx, st, job.ID, domain.RunStateQueued, 7)
	cancel()
	<-done
}

// A poller that looks on a fixed interval starts a run up to one interval after
// its time. This one is due between two looks.
func TestTRIG121_DelayedRunsAndRetriesStartOnTheirTime(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	q := queue.NewPgQueQueue(getTestDB(t).Pool, queue.NewPostgresRunWriter(getTestDB(t).Pool), queue.PgQueConfig{})
	job := intCreateJob(t, ctx, st, testutil.ID("proj-poller-on-time"))
	var start time.Time
	require.NoError(t, getTestDB(t).Pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&start))
	const runs = 8
	for i := range runs {
		intCreateDelayedRun(t, ctx, st, job, start.Add(2*time.Second+time.Duration(i)*333*time.Millisecond))
	}
	retry := intCreateDelayedRun(t, ctx, st, job, start.Add(-time.Minute))
	_, err := getTestDB(t).Pool.Exec(ctx,
		`UPDATE runs SET state = 'queued', queued_at = now(), next_retry_at = $2 WHERE id = $1`, retry.ID, start.Add(2500*time.Millisecond))
	require.NoError(t, err)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	concWG.Go(func() {
		scheduler.NewDelayedPoller(st, slog.Default(), time.Second).WithPromoter(q).WithLead(intLeadDueRuns(t)).Run(runCtx)
	})

	var released time.Time
	require.Eventually(t, func() bool {
		var due bool
		err := getTestDB(t).Pool.QueryRow(ctx,
			`SELECT next_retry_at IS NULL, updated_at FROM runs WHERE id = $1`, retry.ID).Scan(&due, &released)
		return err == nil && due
	}, 10*time.Second, 20*time.Millisecond)
	retryLate := released.Sub(start.Add(2500 * time.Millisecond))

	require.Eventually(t, func() bool {
		return intCountRunsByStatus(t, ctx, st, job.ID, domain.RunStateQueued) == runs+1
	}, 10*time.Second, 20*time.Millisecond)
	cancel()

	var worst float64
	require.NoError(t, getTestDB(t).Pool.QueryRow(ctx, `
		SELECT max(extract(epoch FROM queued_at - scheduled_at))::float8 FROM runs
		WHERE definition_id = $1::uuid AND id <> $2`, job.ID, retry.ID).Scan(&worst))
	t.Logf("latest start of %d delayed runs: %.3fs late; retry: %s late", runs, worst, retryLate)
	assert.Less(t, worst, 0.25, "delayed runs start on their time")
	assert.Less(t, retryLate, 250*time.Millisecond, "a retry starts on its time")
	assert.GreaterOrEqual(t, retryLate, time.Duration(0), "a retry does not start early")
}

// The leader sleeps up to a second. A run made due sooner than the time it sleeps to has to wake it.
func TestTRIG121_ARunMadeDueSoonerWakesTheLeader(t *testing.T) {
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	url := getTestDB(t).ConnStr
	job := intCreateJob(t, ctx, st, testutil.ID("proj-poller-wake"))
	run := intCreateDelayedRun(t, ctx, st, job, time.Now().Add(time.Hour))

	session, leads, err := store.LeadDueRuns(ctx, url)
	require.NoError(t, err)
	require.True(t, leads)
	defer func() { _ = session.Close(ctx) }()

	t.Run("TRIG-121 one session leads at a time, and not for the timers", func(t *testing.T) {
		second, leads, err := store.LeadDueRuns(ctx, url)
		require.NoError(t, err)
		assert.False(t, leads)
		assert.Nil(t, second)

		timers, leads, err := store.LeadTimers(ctx, url)
		require.NoError(t, err)
		require.True(t, leads, "the timer driver has a lock of its own")
		require.NoError(t, timers.Close(ctx))
	})

	t.Run("TRIG-121 a run rescheduled to a sooner time wakes the leader", func(t *testing.T) {
		waking := store.New(testutil.WakingPool(t, url))
		scope, err := store.NewProjectScope(job.ProjectID)
		require.NoError(t, err)
		require.NoError(t, waking.RescheduleRun(ctx, scope, run.ID, time.Now().Add(time.Second), nil))

		start := time.Now()
		require.NoError(t, session.Wait(ctx, 5*time.Second))
		assert.Less(t, time.Since(start), time.Second)
	})

	t.Run("TRIG-034 a leader whose server session ended stops leading and another takes over", func(t *testing.T) {
		_, err := getTestDB(t).Pool.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE application_name = 'strait-due-runs' AND datname = current_database()`)
		require.NoError(t, err)

		require.Error(t, session.Wait(ctx, 2*time.Second), "the leader sees its session gone")
		require.Eventually(t, func() bool {
			next, leads, err := store.LeadDueRuns(ctx, url)
			if err == nil && leads {
				_ = next.Close(ctx)
			}
			return err == nil && leads
		}, 5*time.Second, 50*time.Millisecond, "the lock went with the session")
	})
}

func TestIntegration_DelayedPoller_KeepsFutureRunsDelayed(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	job := intCreateJob(t, ctx, st, testutil.ID("proj-poller-future"))
	for range 2 {
		intCreateDelayedRun(t, ctx, st, job, time.Now().Add(-time.Minute))
	}
	for range 3 {
		intCreateDelayedRun(t, ctx, st, job, time.Now().Add(time.Hour))
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	concWG.Go(func() {
		scheduler.NewDelayedPoller(st, slog.Default(), time.Hour).
			WithBatchLimit(10).
			Run(runCtx)
		close(done)
	})

	intWaitForRunStatusCount(t, ctx, st, job.ID, domain.RunStateQueued, 2)
	require.Equal(t, 3, intCountRunsByStatus(t, ctx,
		st, job.ID,
		domain.RunStateScheduled,
	))

	cancel()
	<-done
}

func TestIntegration_DelayedPoller_ConcurrentPollersShareBacklog(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	job := intCreateJob(t, ctx, st, testutil.ID("proj-poller-concurrent"))
	for range 10 {
		intCreateDelayedRun(t, ctx, st, job, time.Now().Add(-time.Minute))
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	doneA := make(chan struct{})
	doneB := make(chan struct{})
	concWG.Go(func() {
		scheduler.NewDelayedPoller(st, slog.Default(), time.Hour).
			WithBatchLimit(3).
			Run(runCtx)
		close(doneA)
	})
	concWG.Go(func() {
		scheduler.NewDelayedPoller(st, slog.Default(), time.Hour).
			WithBatchLimit(3).
			Run(runCtx)
		close(doneB)
	})

	intWaitForRunStatusCount(t, ctx, st, job.ID, domain.RunStateQueued, 10)
	cancel()
	<-doneA
	<-doneB
}
