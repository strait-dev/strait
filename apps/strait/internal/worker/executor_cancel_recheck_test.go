package worker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingEndpoint answers every call with status and counts the calls.
func countingEndpoint(t *testing.T, status int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	calls := &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv, calls
}

// movesOutOfRunning lists the states the executor wrote the run into.
func movesOutOfRunning(ms *mockExecutorStore) []domain.RunStateName {
	var moves []domain.RunStateName
	for _, update := range ms.statusUpdates() {
		if update.to != domain.RunStateRunning {
			moves = append(moves, update.to)
		}
	}
	return moves
}

// A run canceled after it was claimed is not called, and nothing is written over the cancel.
func TestExecute_RunCanceledBeforeTheCallIsNotCalled(t *testing.T) {
	t.Parallel()
	srv, calls := countingEndpoint(t, http.StatusOK)
	ms := &mockExecutorStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) { return testJob(srv.URL, 3, 5), nil },
		listCanceledFn: func(_ context.Context, ids []string) ([]string, error) {
			return ids, nil
		},
	}
	exec := newTestExecutor(t, ms, nil, 0, srv.Client())

	exec.execute(context.Background(), testRun(1))

	assert.Zero(t, calls.Load())
	assert.Empty(t, movesOutOfRunning(ms))
}

// When the cancel cannot be ruled out the endpoint is not called; the run waits and is tried later.
func TestExecute_UnreadableCancelStateDefersTheCall(t *testing.T) {
	t.Parallel()
	srv, calls := countingEndpoint(t, http.StatusOK)
	ms := &mockExecutorStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) { return testJob(srv.URL, 3, 5), nil },
		listCanceledFn: func(context.Context, []string) ([]string, error) {
			return nil, errors.New("database unavailable")
		},
	}
	exec := newTestExecutor(t, ms, nil, 0, srv.Client())

	exec.execute(context.Background(), testRun(1))

	assert.Zero(t, calls.Load())
	assert.Equal(t, []domain.RunStateName{domain.RunStateWaiting}, movesOutOfRunning(ms))
}

// A cancel that lands while the primary call fails also stops the fallback call.
func TestExecute_RunCanceledBeforeTheFallbackIsNotCalledAgain(t *testing.T) {
	t.Parallel()
	primary, primaryCalls := countingEndpoint(t, http.StatusTooManyRequests)
	fallback, fallbackCalls := countingEndpoint(t, http.StatusOK)
	ms := &mockExecutorStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) {
			job := testJob(primary.URL, 3, 5)
			job.FallbackEndpointURL = fallback.URL
			return job, nil
		},
		listCanceledFn: func(_ context.Context, ids []string) ([]string, error) {
			if primaryCalls.Load() == 0 {
				return nil, nil
			}
			return ids, nil
		},
	}
	exec := newTestExecutor(t, ms, nil, 0, primary.Client())

	exec.execute(context.Background(), testRun(1))

	require.EqualValues(t, 1, primaryCalls.Load())
	assert.Zero(t, fallbackCalls.Load())
	assert.Empty(t, movesOutOfRunning(ms))
}

// The worker dispatcher refuses to assign a canceled run; the executor writes nothing for it.
func TestExecuteWorkerMode_RunCanceledBeforeAssignmentIsLeftAlone(t *testing.T) {
	t.Parallel()
	dispatcher := &fakeWorkerDispatcher{err: fmt.Errorf("record task: %w", domain.ErrRunCanceled)}
	ms := &mockExecutorStore{
		getJobFn: func(context.Context, string) (*domain.Job, error) { return workerModeJob(3), nil },
	}
	exec, _, _ := newWorkerModeExecutor(t, ms, dispatcher)

	exec.executeWorkerMode(context.Background(), testRun(1), workerModeJob(3))

	require.EqualValues(t, 1, dispatcher.calls.Load())
	assert.Empty(t, movesOutOfRunning(ms))
}
