//go:build integration

package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
	"strait/internal/workers"
)

type noWorkerAvailableDispatcher struct{ closesNothing }

func (noWorkerAvailableDispatcher) WorkerDispatch(context.Context, *domain.JobRun, *domain.Job) (*workertask.Result, error) {
	return nil, errors.Join(errors.New("dispatcher unavailable"), workers.ErrNoWorkerForQueue)
}

// closesNothing is for fakes with no worker task to close.
type closesNothing struct{}

func (closesNothing) CompleteWorkerTask(context.Context, *workertask.Result, domain.WorkerTaskStatus) error {
	return nil
}

type staticQueueSnapshotter struct {
	queues []domain.WorkerQueueRef
}

func (s staticQueueSnapshotter) SnapshotWorkerQueueAvailability() domain.WorkerQueueAvailability {
	return domain.WorkerQueueAvailability{Queues: s.queues, SlotsAvailable: math.MaxInt32}
}

type successfulWorkerDispatcher struct {
	closesNothing
	calls atomic.Int32
}

func (d *successfulWorkerDispatcher) WorkerDispatch(context.Context, *domain.JobRun, *domain.Job) (*workertask.Result, error) {
	d.calls.Add(1)
	return &workertask.Result{Status: workertask.StatusSuccess, Output: json.RawMessage(`{"ok":true}`)}, nil
}

type timeoutWorkerDispatcher struct {
	closesNothing
	calls         atomic.Int32
	cancellations atomic.Int32
}

func (d *timeoutWorkerDispatcher) WorkerDispatch(ctx context.Context, _ *domain.JobRun, _ *domain.Job) (*workertask.Result, error) {
	d.calls.Add(1)
	<-ctx.Done()
	d.cancellations.Add(1)
	return nil, ctx.Err()
}

func mustCreateWorkerModeJob(t *testing.T, ctx context.Context, st *store.Queries, projectID string) *domain.Job {
	t.Helper()

	job := &domain.Job{
		ID:            newID(),
		ProjectID:     projectID,
		Name:          "worker-job-" + newID(),
		Slug:          "worker-slug-" + newID(),
		MaxAttempts:   3,
		TimeoutSecs:   30,
		Enabled:       true,
		ExecutionMode: domain.ExecutionModeWorker,
		Queue:         "default",
	}
	require.NoError(t, st.CreateJob(ctx,
		job))

	return job
}

func TestWorkerModePollClaimsAndDispatchesWithWorkerPlane(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateWorkerModeJob(t, ctx, st, testutil.ID("project-worker-mode-dispatch"))

	run := &domain.JobRun{
		ID:            newID(),
		JobID:         job.ID,
		ProjectID:     job.ProjectID,
		Priority:      10,
		ExecutionMode: domain.ExecutionModeWorker,
		QueueName:     "default",
	}
	require.NoError(t, q.Enqueue(ctx,
		run))

	dispatcher := &successfulWorkerDispatcher{}
	pool := worker.NewPool(1)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:                pool,
		Queue:               q,
		Store:               st,
		TxPool:              env.DB.Pool,
		HTTPClient:          loopbackHTTPClient(),
		PollInterval:        50 * time.Millisecond,
		HeartbeatInterval:   50 * time.Millisecond,
		WebhookMaxAttempts:  1,
		MaxDequeueBatchSize: 1,
		QueueSnapshotter:    staticQueueSnapshotter{queues: []domain.WorkerQueueRef{{ProjectID: job.ProjectID, QueueName: "default"}}},
		WorkerDispatcher:    dispatcher,
	})
	t.Cleanup(func() {
		exec.CloseCache()
		_ = pool.Shutdown(context.Background())
	})

	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go exec.Run(execCtx)

	deadline := time.After(10 * time.Second)
	for {
		select {
		case <-deadline:
			require.Fail(t, "timed out waiting for worker-mode run to complete")
		default:
		}

		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)

		if got.Status != domain.RunStateCompleted {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		require.NotEqual(t, 0, dispatcher.
			calls.Load())

		var result map[string]bool
		require.NoError(t, json.
			Unmarshal(
				got.Result,
				&result))
		require.True(t, result["ok"])

		cancel()
		return
	}
}

func TestWorkerModeNoWorkerAvailableRequeuesWithCleanQueuedFields(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateWorkerModeJob(t, ctx, st, testutil.ID("project-worker-mode-requeue"))

	run := &domain.JobRun{
		ID:            newID(),
		JobID:         job.ID,
		ProjectID:     job.ProjectID,
		Priority:      1,
		ExecutionMode: domain.ExecutionModeWorker,
	}
	require.NoError(t, q.Enqueue(ctx,
		run))

	pgQueue := newWorkerQueue(t, env)
	pool := worker.NewPool(1)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:                pool,
		Queue:               pgQueue,
		Store:               st,
		TxPool:              env.DB.Pool,
		HTTPClient:          loopbackHTTPClient(),
		PollInterval:        50 * time.Millisecond,
		HeartbeatInterval:   50 * time.Millisecond,
		WebhookMaxAttempts:  1,
		MaxDequeueBatchSize: 1,
		WorkerDispatcher:    noWorkerAvailableDispatcher{},
	})
	t.Cleanup(func() {
		exec.CloseCache()
		_ = pool.Shutdown(context.Background())
	})

	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go exec.Run(execCtx)

	deadline := time.After(10 * time.Second)
	for {
		select {
		case <-deadline:
			require.Fail(t, "timed out waiting for worker-mode run to requeue")
		default:
		}

		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)

		if got.Status != domain.RunStateQueued {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		require.False(t, got.StartedAt !=
			nil || got.
			HeartbeatAt != nil ||
			got.FinishedAt !=
				nil || got.NextRetryAt !=
			nil)
		require.False(t, got.Error !=
			"" ||
			got.FailureReason != "")

		cancel()
		return
	}
}

func TestWorkerModeDispatchHonorsJobTimeoutAndRequeues_DISP108(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)

	st := store.New(env.DB.Pool)
	q := newWorkerQueue(t, env)
	job := mustCreateWorkerModeJob(t, ctx, st, testutil.ID("project-worker-mode-timeout"))
	job.TimeoutSecs = 1
	require.NoError(t, st.UpdateJob(ctx, testutil.AccessProjectScope(job.ProjectID), job))

	run := &domain.JobRun{
		ID:            newID(),
		JobID:         job.ID,
		ProjectID:     job.ProjectID,
		Priority:      1,
		ExecutionMode: domain.ExecutionModeWorker,
		QueueName:     "default",
	}
	require.NoError(t, q.Enqueue(ctx,
		run))

	dispatcher := &timeoutWorkerDispatcher{}
	pool := worker.NewPool(1)
	exec := worker.NewExecutor(worker.ExecutorConfig{
		Pool:                pool,
		Queue:               q,
		Store:               st,
		TxPool:              env.DB.Pool,
		HTTPClient:          loopbackHTTPClient(),
		PollInterval:        50 * time.Millisecond,
		HeartbeatInterval:   50 * time.Millisecond,
		WebhookMaxAttempts:  1,
		MaxDequeueBatchSize: 1,
		QueueSnapshotter:    staticQueueSnapshotter{queues: []domain.WorkerQueueRef{{ProjectID: job.ProjectID, QueueName: "default"}}},
		WorkerDispatcher:    dispatcher,
	})
	t.Cleanup(func() {
		exec.CloseCache()
		_ = pool.Shutdown(context.Background())
	})

	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go exec.Run(execCtx)

	deadline := time.After(8 * time.Second)
	lastStatus := domain.RunStateName("")
	lastAttempt := 0
	lastError := ""
	for {
		select {
		case <-deadline:
			require.Failf(t, "test failure",
				"timed out waiting for worker-mode timeout requeue; last status/attempt/error = %q/%d/%q",
				lastStatus,
				lastAttempt,
				lastError,
			)
		default:
		}

		got, err := st.GetRun(ctx, run.ID)
		require.NoError(t, err)

		lastStatus = got.Status
		lastAttempt = got.Attempt
		lastError = got.Error
		if got.Status == domain.RunStateQueued && got.Attempt == 2 {
			if got.Error != "execution timed out" {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			require.NotEqual(t, 0, dispatcher.
				calls.Load())
			require.NotEqual(t, 0, dispatcher.
				cancellations.
				Load())

			var nextRetryAt *time.Time
			require.NoError(t, env.DB.
				Pool.QueryRow(ctx,
				`SELECT next_retry_at FROM runs WHERE id = $1`,

				run.ID).Scan(&nextRetryAt))
			require.NotNil(t, nextRetryAt)

			cancel()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}
