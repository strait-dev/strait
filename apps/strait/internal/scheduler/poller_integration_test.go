//go:build integration

package scheduler_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
)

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
		scheduler.NewDelayedPoller(st, slog.Default(), time.Hour).Job().Run(runCtx)
		close(done)
	})

	intWaitForRunStatusCount(t, ctx, st, job.ID, domain.RunStateQueued, 1)
	cancel()
	<-done
}

func TestIntegration_DelayedPoller_DrainsMultipleBatchesPerTick(t *testing.T) {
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
			WithMaxBatchesPerTick(3).
			Job().Run(runCtx)
		close(done)
	})

	intWaitForRunStatusCount(t, ctx, st, job.ID, domain.RunStateQueued, 7)
	cancel()
	<-done
}

func TestIntegration_DelayedPoller_RespectsPerTickBound(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	job := intCreateJob(t, ctx, st, testutil.ID("proj-poller-bound"))
	for range 8 {
		intCreateDelayedRun(t, ctx, st, job, time.Now().Add(-time.Minute))
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	concWG.Go(func() {
		scheduler.NewDelayedPoller(st, slog.Default(), time.Hour).
			WithBatchLimit(3).
			WithMaxBatchesPerTick(2).
			Job().Run(runCtx)
		close(done)
	})

	intWaitForRunStatusCount(t, ctx, st, job.ID, domain.RunStateQueued, 6)
	require.Equal(t, 2, intCountRunsByStatus(t, ctx,
		st, job.ID,
		domain.RunStateScheduled,
	))

	cancel()
	<-done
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
			Job().Run(runCtx)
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
			WithMaxBatchesPerTick(4).
			Job().Run(runCtx)
		close(doneA)
	})
	concWG.Go(func() {
		scheduler.NewDelayedPoller(st, slog.Default(), time.Hour).
			WithBatchLimit(3).
			WithMaxBatchesPerTick(4).
			Job().Run(runCtx)
		close(doneB)
	})

	intWaitForRunStatusCount(t, ctx, st, job.ID, domain.RunStateQueued, 10)
	cancel()
	<-doneA
	<-doneB
}
