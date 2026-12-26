package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/testutil/tasks"
	"strait/internal/workers"
)

// fakeWorkerDispatcher is a test double for WorkerRunDispatcher. It answers every
// dispatch with task and err and records how the executor closed the assignment.
type fakeWorkerDispatcher struct {
	task  *workertask.Result
	err   error
	calls atomic.Int32

	completeCalls  atomic.Int32
	completeStatus domain.WorkerTaskStatus
}

func (f *fakeWorkerDispatcher) WorkerDispatch(_ context.Context, _ *domain.JobRun, _ *domain.Job) (*workertask.Result, error) {
	f.calls.Add(1)
	return f.task, f.err
}

func (f *fakeWorkerDispatcher) CompleteWorkerTask(_ context.Context, _ *workertask.Result, status domain.WorkerTaskStatus) error {
	f.completeStatus = status
	f.completeCalls.Add(1)
	return nil
}

type blockingWorkerDispatcher struct {
	started chan struct{}
	release chan struct{}
}

func (b *blockingWorkerDispatcher) WorkerDispatch(_ context.Context, _ *domain.JobRun, _ *domain.Job) (*workertask.Result, error) {
	close(b.started)
	<-b.release
	return &workertask.Result{Status: workertask.StatusSuccess}, nil
}

func (b *blockingWorkerDispatcher) CompleteWorkerTask(context.Context, *workertask.Result, domain.WorkerTaskStatus) error {
	return nil
}

type contextDeadlineWorkerDispatcher struct {
	started     chan struct{}
	hasDeadline atomic.Bool
	calls       atomic.Int32
}

func (d *contextDeadlineWorkerDispatcher) WorkerDispatch(ctx context.Context, _ *domain.JobRun, _ *domain.Job) (*workertask.Result, error) {
	d.calls.Add(1)
	if _, ok := ctx.Deadline(); ok {
		d.hasDeadline.Store(true)
	}
	close(d.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (d *contextDeadlineWorkerDispatcher) CompleteWorkerTask(context.Context, *workertask.Result, domain.WorkerTaskStatus) error {
	return nil
}

func newWorkerModeExecutor(t *testing.T, store *mockExecutorStore, dispatcher WorkerRunDispatcher) (*Executor, *mockPipelineCallback) {
	t.Helper()
	cb := &mockPipelineCallback{}

	pool := NewPool(2)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             &mockExecQueue{},
		Store:             store,
		PollInterval:      time.Millisecond,
		HeartbeatInterval: time.Hour,
		HTTPClient:        http.DefaultClient,
		PipelineCallback:  cb,
		WorkerDispatcher:  dispatcher,
	})
	return exec, cb
}

func workerModeJob(maxAttempts int) *domain.Job {
	return &domain.Job{
		ID:            "job-1",
		ProjectID:     "proj-1",
		ExecutionMode: domain.ExecutionModeWorker,
		Queue:         "default",
		MaxAttempts:   maxAttempts,
		TimeoutSecs:   30,
	}
}

func TestFinalizeWorkerRunResult_SuccessUsesExecutorCompletionPath(t *testing.T) {
	t.Parallel()
	startedAt := time.Now().Add(-time.Second)
	run := &domain.JobRun{
		ID:        "run-1",
		JobID:     "job-1",
		ProjectID: "proj-1",
		Status:    domain.RunStateRunning,
		Attempt:   1,
		StartedAt: &startedAt,
	}
	job := workerModeJob(3)
	ms := &mockExecutorStore{
		getRunFn: func(_ context.Context, id string) (*domain.JobRun, error) {
			require.Equal(t,
				run.ID, id)

			return run, nil
		},
		getJobFn: func(_ context.Context, id string) (*domain.Job, error) {
			require.Equal(t,
				job.ID, id)

			return job, nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, &fakeWorkerDispatcher{})

	taskStatus, err := exec.FinalizeWorkerRunResult(context.Background(), answeredTask(run), workertask.Result{Status: "success", Output: json.RawMessage(`{"ok":true}`)})
	require.NoError(
		t, err)
	require.Equal(t,
		domain.WorkerTaskStatusCompleted,

		taskStatus,
	)

	call := requireOnlyStatusTransition(t, ms.statusUpdates(), domain.RunStateRunning, domain.RunStateCompleted)
	require.Equal(t,
		`{"ok":true}`, string(call.
			fields["result"].(json.
			RawMessage),
		))
}

func TestFinalizeWorkerRunResult_FailureUsesExecutorRetryPath(t *testing.T) {
	t.Parallel()
	startedAt := time.Now().Add(-time.Second)
	run := &domain.JobRun{
		ID:        "run-1",
		JobID:     "job-1",
		ProjectID: "proj-1",
		Status:    domain.RunStateRunning,
		Attempt:   1,
		StartedAt: &startedAt,
	}
	job := workerModeJob(3)
	ms := &mockExecutorStore{
		getRunFn: func(context.Context, string) (*domain.JobRun, error) {
			return run, nil
		},
		getJobFn: func(context.Context, string) (*domain.Job, error) {
			return job, nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, &fakeWorkerDispatcher{})

	taskStatus, err := exec.FinalizeWorkerRunResult(context.Background(), answeredTask(run), workertask.Result{Status: "failed", Error: "boom"})
	require.NoError(
		t, err)
	require.Equal(t,
		domain.WorkerTaskStatusFailed,

		taskStatus,
	)

	call := requireOnlyStatusTransition(t, ms.statusUpdates(), domain.RunStateRunning, domain.RunStateQueued)
	require.EqualValues(t, 2, call.fields["attempt"])
	require.Equal(t,
		"boom", call.fields["error"])
}

func TestFinalizeWorkerRunResult_AbandonedTask(t *testing.T) {
	t.Parallel()

	t.Run("WRK-190 a task its worker abandoned fails the attempt as a crash", func(t *testing.T) {
		t.Parallel()
		run := testRun(1)
		job := workerModeJob(1)
		ms := &mockExecutorStore{
			getRunFn: func(context.Context, string) (*domain.JobRun, error) { return run, nil },
			getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil },
		}
		exec, _ := newWorkerModeExecutor(t, ms, &fakeWorkerDispatcher{})

		taskStatus, err := exec.FinalizeWorkerRunResult(context.Background(), answeredTask(run), workertask.Result{Status: workertask.StatusAbandoned, Error: "stream lost"})

		require.NoError(t, err)
		assert.Equal(t, domain.WorkerTaskStatusFailed, taskStatus)
		call := requireOnlyStatusTransition(t, ms.statusUpdates(), domain.RunStateRunning, domain.RunStateDeadLetter)
		assert.Equal(t, domain.FailureReasonCrash, call.fields["failure_reason"])
		assert.Equal(t, "stream lost", call.fields["error"])
	})
}

// TestExecuteWorkerMode_SuccessRoutesToHandleSuccess_DISP007 verifies that a worker
// returning Status="success" transitions the run to completed.
func TestExecuteWorkerMode_SuccessRoutesToHandleSuccess_DISP007(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{task: &workertask.Result{Status: workertask.StatusSuccess}}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(3), nil
		},
	}
	exec, cb := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	exec.executeWorkerMode(context.Background(), run, workerModeJob(3))

	waitForCondition(t, 2*time.Second, func() bool { return cb.calls.Load() >= 1 }, "callback")

	requireStatusUpdateTo(t, ms.statusUpdates(), domain.RunStateCompleted)
}

func TestExecuteWorkerMode_TimesOutWorkerDispatchUsingExecutionPolicy_WRK091(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	dispatcher := &contextDeadlineWorkerDispatcher{started: make(chan struct{})}
	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(3), nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	job := workerModeJob(3)
	policy := defaultExecutionPolicy(job)
	policy.timeoutSecs = 1

	done := make(chan struct{})
	start := time.Now()
	concWG.Go(func() {
		exec.executeWorkerMode(context.Background(), run, job, policy)
		close(done)
	})

	select {
	case <-dispatcher.started:
	case <-time.After(time.Second):
		require.Fail(t, "worker dispatch did not start")
	}
	require.True(t,
		dispatcher.hasDeadline.
			Load())

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		require.Fail(t, "worker-mode dispatch did not return after policy timeout")
	}
	if elapsed := time.Since(start); elapsed < time.Second || elapsed > 2500*time.Millisecond {
		require.Failf(t, "test failure",

			"worker-mode timeout elapsed = %s, want about 1s", elapsed)
	}

	timeoutUpdate := requireRetryTransition(t, ms.statusUpdates())
	require.EqualValues(t, 2, timeoutUpdate.
		fields["attempt"])
	require.Equal(t,
		"execution timed out",

		timeoutUpdate.
			fields["error"])
}

func TestExecuteWorkerMode_ParentCancellationRequeuesWithoutTimeout(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	dispatcher := &contextDeadlineWorkerDispatcher{started: make(chan struct{})}
	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(3), nil
		},
		updateRunStatusFn: func(ctx context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
			require.False(t,
				to == domain.RunStateQueued &&
					ctx.Err() != nil)

			return nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	job := workerModeJob(3)
	policy := defaultExecutionPolicy(job)
	policy.timeoutSecs = 30
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	concWG.Go(func() {
		exec.executeWorkerMode(ctx, run, job, policy)
		close(done)
	})

	select {
	case <-dispatcher.started:
	case <-time.After(time.Second):
		require.Fail(t, "worker dispatch did not start")
	}
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "worker-mode dispatch did not return after parent cancellation")
	}

	requeueUpdate := requireRetryTransition(t, ms.statusUpdates())
	if _, ok := requeueUpdate.fields["attempt"]; ok {
		require.Failf(t, "test failure",

			"cancellation requeue should not increment attempt: %+v", requeueUpdate.fields)
	}
	require.Nil(t, requeueUpdate.
		fields["error"])
}

func TestExecuteWorkerMode_CanceledRunEndsTheCall(t *testing.T) {
	t.Parallel()
	concWG := tasks.New(t)
	defer concWG.Wait()

	dispatcher := &contextDeadlineWorkerDispatcher{started: make(chan struct{})}
	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(3), nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)
	run := testRun(1)
	exec.heartbeat = NewHeartbeatManager(&cancelAwareHeartbeatStore{canceled: []string{run.ID}}, time.Hour)
	job := workerModeJob(3)
	policy := defaultExecutionPolicy(job)
	policy.timeoutSecs = 30

	done := make(chan struct{})
	concWG.Go(func() {
		exec.executeWorkerMode(context.Background(), run, job, policy)
		close(done)
	})
	select {
	case <-dispatcher.started:
	case <-time.After(time.Second):
		require.Fail(t, "worker dispatch did not start")
	}
	exec.heartbeat.flush(context.Background())
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "the canceled run did not end the worker call")
	}

	for _, update := range ms.statusUpdates() {
		require.Equal(t, domain.RunStateRunning, update.to, "a canceled run is not written again")
	}
}

func TestExecuteWorkerMode_SuccessPersistsWorkerOutput_WRK078(t *testing.T) {
	t.Parallel()
	wantOutput := json.RawMessage(`{"answer":42}`)
	dispatcher := &fakeWorkerDispatcher{task: &workertask.Result{Status: workertask.StatusSuccess, Output: wantOutput}}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(3), nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	exec.executeWorkerMode(context.Background(), run, workerModeJob(3))

	completed := waitForStatusUpdate(t, ms, domain.RunStateCompleted)
	got, ok := completed.fields["result"].(json.RawMessage)
	require.True(t,
		ok)
	require.Equal(t,
		string(wantOutput), string(got))
}

func TestExecuteWorkerMode_CompletesWorkerTaskAfterRunResultPersists(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{task: &workertask.Result{Status: workertask.StatusSuccess, Output: json.RawMessage(`{"ok":true}`)}}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(3), nil
		},
		updateRunStatusFn: func(_ context.Context, _ string, _, to domain.RunStateName, fields map[string]any) error {
			if to == domain.RunStateCompleted {
				require.EqualValues(t, 0, dispatcher.completeCalls.
					Load())

				if got, ok := fields["result"].(json.RawMessage); !ok || string(got) != `{"ok":true}` {
					require.Failf(t, "test failure",

						"completed run fields result = %v, want worker output", fields["result"])
				}
			}
			return nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	exec.executeWorkerMode(context.Background(), run, workerModeJob(3))

	waitForCondition(t, 2*time.Second, func() bool {
		return dispatcher.completeCalls.Load() == 1
	}, "worker task completion")
	require.Equal(t,
		domain.WorkerTaskStatusCompleted,

		dispatcher.
			completeStatus,
	)
}

func TestExecuteWorkerMode_DoesNotCompleteWorkerTaskWhenRunPersistenceFails(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{task: &workertask.Result{Status: workertask.StatusSuccess, Output: json.RawMessage(`{"ok":true}`)}}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(3), nil
		},
		updateRunStatusFn: func(_ context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
			if to == domain.RunStateCompleted {
				return errors.New("persist failed")
			}
			return nil
		},
		getRunFn: func(context.Context, string) (*domain.JobRun, error) { return testRun(1), nil },
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	exec.executeWorkerMode(context.Background(), run, workerModeJob(3))

	time.Sleep(50 * time.Millisecond)
	require.EqualValues(t, 0, dispatcher.completeCalls.
		Load())
}

// TestExecuteWorkerMode_FailedStatusRoutesToHandleFailure verifies that a
// worker reporting Status="failed" with maxAttempts=1 transitions the run to
// dead_letter, NOT completed. This is the regression for the bug at
// executor_dispatch.go where handleSuccess was called unconditionally.
func TestExecuteWorkerMode_FailedStatusRoutesToHandleFailure(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{task: &workertask.Result{Status: "failed", Error: "boom: divide by zero"}}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(1), nil
		},
	}
	exec, cb := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	exec.executeWorkerMode(context.Background(), run, workerModeJob(1))

	waitForCondition(t, 2*time.Second, func() bool { return cb.calls.Load() >= 1 }, "callback")

	updates := ms.statusUpdates()
	requireNoStatusUpdateTo(t, updates, domain.RunStateCompleted)
	deadLetter := requireStatusUpdateTo(t, updates, domain.RunStateDeadLetter)
	if msg, ok := deadLetter.fields["error"].(string); !ok || msg == "" {
		require.Failf(t, "test failure",

			"expected error message in failure fields, got: %+v", deadLetter.fields)
	}
}

// TestExecuteWorkerMode_FailedWithEmptyErrorUsesDefault_DISP112 asserts that a worker
// reporting "failed" without an error_message gets a synthesized default,
// so the run is still recorded with a non-empty error string.
func TestExecuteWorkerMode_FailedWithEmptyErrorUsesDefault_DISP112(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{task: &workertask.Result{Status: "failed"}}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(1), nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	exec.executeWorkerMode(context.Background(), run, workerModeJob(1))

	deadLetter := waitForStatusUpdate(t, ms, domain.RunStateDeadLetter)
	msg, _ := deadLetter.fields["error"].(string)
	require.NotEmpty(t, msg)
}

// TestExecuteWorkerMode_NilResultTreatedAsFailure asserts the defensive path
// when WorkerDispatch returns (nil, nil): we don't silently mark the run as
// completed; we route to handleFailure with a malformed-result error.
func TestExecuteWorkerMode_NilResultTreatedAsFailure(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(1), nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	exec.executeWorkerMode(context.Background(), run, workerModeJob(1))

	waitForStatusUpdate(t, ms, domain.RunStateDeadLetter)

	requireNoStatusUpdateTo(t, ms.statusUpdates(), domain.RunStateCompleted)
}

// TestExecuteWorkerMode_UnknownStatusTreatedAsFailure_WRK081 asserts an unrecognized
// status string (e.g. "in_progress" leaked from a future protocol version) is
// treated as a failure rather than silently completed.
func TestExecuteWorkerMode_UnknownStatusTreatedAsFailure_WRK081(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{task: &workertask.Result{Status: "weird-future-status"}}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(1), nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	exec.executeWorkerMode(context.Background(), run, workerModeJob(1))

	waitForStatusUpdate(t, ms, domain.RunStateDeadLetter)

	requireNoStatusUpdateTo(t, ms.statusUpdates(), domain.RunStateCompleted)
}

// A run claimed for a slot that was gone goes back to the queue unchanged but for a short wait. Sent back at once
// it would be claimed and refused in a loop while the count of open slots is behind.
func TestExecuteWorkerMode_DispatchErrorRequeuesOnNoWorker_RUNS276(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{
		err: fmt.Errorf("dispatcher busy: %w", workers.ErrNoWorkerForQueue),
	}
	ms := &mockExecutorStore{}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)
	exec.queue = &mockExecQueue{enqueueExistingFn: func(context.Context, *domain.JobRun) error {
		assert.Fail(t, "a run that waits is sent again by the release of due runs")
		return nil
	}}

	run := testRun(1)
	run.Status = domain.RunStateRunning
	before := time.Now()
	exec.executeWorkerMode(context.Background(), run, workerModeJob(3))

	requeue := requireRetryTransition(t, ms.statusUpdates())
	wakeAt, ok := requeue.fields["next_retry_at"].(*time.Time)
	require.True(t, ok)
	assert.WithinDuration(t, before.Add(noFreeWorkerWait), *wakeAt, 500*time.Millisecond)
	delete(requeue.fields, "next_retry_at")
	assert.Equal(t, map[string]any{"error": nil, "finished_at": nil, "heartbeat_at": nil, "started_at": nil}, requeue.fields)
}

// WRK-063: a run whose job no live worker runs stays out of the queue for a moment and spends no
// attempt. Requeued at once it would be claimed and refused in a loop.
func TestExecuteWorkerMode_WaitsForAWorkerOfTheJob_WRK063(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{}
	exec, _ := newWorkerModeExecutor(t, ms, &fakeWorkerDispatcher{err: fmt.Errorf("pick: %w", workers.ErrNoWorkerForJob)})
	run := testRun(1)
	run.Status = domain.RunStateRunning
	before := time.Now()
	exec.executeWorkerMode(context.Background(), run, workerModeJob(3))

	updates := ms.statusUpdates()
	require.NotEmpty(t, updates)
	last := updates[len(updates)-1]
	assert.Equal(t, domain.RunStateWaiting, last.to)
	assert.NotContains(t, last.fields, "attempt")
	wakeAt, ok := last.fields["next_retry_at"].(*time.Time)
	require.True(t, ok)
	assert.WithinDuration(t, before.Add(noWorkerForJobWait), *wakeAt, time.Second)
}

// WRK-251: a call that reached no worker costs no attempt, whatever kept it from one, and the run waits
// a moment, so that it is not claimed and refused in a loop.
func TestExecuteWorkerMode_CallNotSentKeepsTheAttempt_WRK251_RUNS276(t *testing.T) {
	t.Parallel()
	for name, cause := range map[string]error{
		"refused":       workers.ErrNoWorkerForQueue,
		"database away": fmt.Errorf("record task: %w", context.DeadlineExceeded),
	} {
		ms := &mockExecutorStore{}
		exec, _ := newWorkerModeExecutor(t, ms, &fakeWorkerDispatcher{err: fmt.Errorf("%w: %w", workers.ErrCallNotSent, cause)})
		run := testRun(1)
		run.Status = domain.RunStateRunning
		before := time.Now()
		exec.executeWorkerMode(context.Background(), run, workerModeJob(1))

		updates := ms.statusUpdates()
		require.NotEmpty(t, updates, name)
		last := updates[len(updates)-1]
		assert.Equal(t, domain.RunStateWaiting, last.to, name)
		assert.NotContains(t, last.fields, "attempt", name)
		wakeAt, ok := last.fields["next_retry_at"].(*time.Time)
		require.True(t, ok, name)
		assert.WithinDuration(t, before.Add(time.Second), *wakeAt, 500*time.Millisecond, name)
	}
}

// TestExecuteWorkerMode_RegistersHeartbeatWhileDispatchInFlight verifies that
// worker-mode runs participate in the executor heartbeat loop for the full
// duration of the remote task. Without this, long-running worker-mode runs
// appear stale to the reaper and get crashed mid-execution.
func TestExecuteWorkerMode_RegistersHeartbeatWhileDispatchInFlight(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	dispatcher := &blockingWorkerDispatcher{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	ms := &mockExecutorStore{}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)
	run := testRun(1)

	done := make(chan struct{})
	concWG.Go(func() {
		defer close(done)
		exec.executeWorkerMode(context.Background(), run, workerModeJob(3))
	})

	select {
	case <-dispatcher.started:
	case <-time.After(2 * time.Second):
		require.Fail(t, "timed out waiting for worker dispatch to start")
	}

	waitForCondition(t, 2*time.Second, func() bool {
		return exec.heartbeat.ActiveCount() == 1
	}, "worker heartbeat registration")

	close(dispatcher.release)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.Fail(t, "timed out waiting for worker dispatch to finish")
	}
	require.Equal(t, 0, exec.heartbeat.
		ActiveCount())
}

func TestExecuteWorkerMode_NilDispatcherRequeuesWithCleanQueuedFields(t *testing.T) {
	t.Parallel()

	ms := &mockExecutorStore{}
	exec, _ := newWorkerModeExecutor(t, ms, nil)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.executeWorkerMode(context.Background(), run, workerModeJob(3))

	requeue := requireRetryTransition(t, ms.statusUpdates())
	assertQueuedResetFields(t, requeue.fields)
}

func TestExecuteWorkerMode_NilDispatcherRequeuesDequeuedRun(t *testing.T) {
	t.Parallel()

	ms := &mockExecutorStore{}
	exec, _ := newWorkerModeExecutor(t, ms, nil)

	run := testRun(1)
	run.Status = domain.RunStateRunning
	exec.executeWorkerMode(context.Background(), run, workerModeJob(3))

	requeue := requireStatusTransition(t, ms.statusUpdates(), domain.RunStateRunning, domain.RunStateQueued)
	assertQueuedResetFields(t, requeue.fields)
}

// TestExecuteWorkerMode_TrustsExplicitFailureOverErrorField is an adversarial
// guard: a worker reporting status="success" but with a non-empty error
// message should be trusted as success (the explicit status wins). This
// documents the precedence order: the alternative (treating a non-empty
// error as failure regardless of status) would let a misbehaving worker
// downgrade its own success outcomes by always sending an error string.
func TestExecuteWorkerMode_TrustsExplicitFailureOverErrorField(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{task: &workertask.Result{Status: workertask.StatusSuccess, Error: "warning: ignored"}}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(3), nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	run := testRun(1)
	exec.executeWorkerMode(context.Background(), run, workerModeJob(3))

	waitForStatusUpdate(t, ms, domain.RunStateCompleted)
}

func waitForStatusUpdate(t *testing.T, store *mockExecutorStore, status domain.RunStateName) statusUpdateCall {
	t.Helper()

	waitForCondition(t, 2*time.Second, func() bool {
		for _, update := range store.statusUpdates() {
			if update.to == status {
				return true
			}
		}
		return false
	}, string(status)+" transition")

	return requireStatusUpdateTo(t, store.statusUpdates(), status)
}

func assertQueuedResetFields(t *testing.T, fields map[string]any) {
	t.Helper()
	require.NotNil(t,
		fields)

	wantNil := []string{
		"error",
		"finished_at",
		"heartbeat_at",
		"next_retry_at",
		"started_at",
	}
	for _, key := range wantNil {
		value, ok := fields[key]
		require.True(t,
			ok)
		require.Nil(t, value)
	}
}

func TestExecuteWorkerMode_DisconnectRequeueLeavesRunAlone(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{err: workers.ErrWorkerTaskRequeued}
	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return workerModeJob(3), nil
		},
	}
	exec, _ := newWorkerModeExecutor(t, ms, dispatcher)

	exec.executeWorkerMode(context.Background(), testRun(1), workerModeJob(3))

	t.Run("DUR-045 a run the disconnect cleanup requeued gets no second transition or lost attempt", func(t *testing.T) {
		t.Parallel()
		updates := ms.statusUpdates()
		require.Empty(t, updates, "the cleanup owns the requeue")
		require.Empty(t, ms.scheduleRetries())
	})
}
