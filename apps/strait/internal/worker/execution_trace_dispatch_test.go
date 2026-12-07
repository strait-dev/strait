package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/require"
)

func TestExecutor_ExecutionTracing_Enabled_CapturesTrace(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(5 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		return testJob(server.URL, 1, 5), nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
	exec.executionTraceMode = executionTraceFull
	run := testRun(1)
	run.CreatedAt = time.Now().Add(-50 * time.Millisecond)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)

	traceValue, ok := calls[0].fields["execution_trace"]
	require.True(t,
		ok)

	trace, ok := traceValue.(*domain.ExecutionTrace)
	require.True(t,
		ok)
	require.Positive(t,
		trace.QueueWaitMs)
	require.Positive(t,
		trace.DispatchMs)
	require.Positive(t,
		trace.TotalMs)
}

func TestExecutor_ExecutionTracing_OnFailure_CapturesTrace(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(5 * time.Millisecond)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("upstream failed"))
	}))
	defer server.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		return testJob(server.URL, 1, 5), nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
	exec.executionTraceMode = executionTraceFull
	run := testRun(1)
	run.CreatedAt = time.Now().Add(-50 * time.Millisecond)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateDeadLetter,
		calls[0].to)

	traceValue, ok := calls[0].fields["execution_trace"]
	require.True(t,
		ok)

	trace, ok := traceValue.(*domain.ExecutionTrace)
	require.True(t,
		ok)
	require.Positive(t,
		trace.QueueWaitMs)
	require.Positive(t,
		trace.DispatchMs)
	require.Positive(t,
		trace.TotalMs)
}

func TestExecutor_ExecutionTracing_OnTimeout_CapturesTrace(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(1500 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		return testJob(server.URL, 1, 1), nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
	exec.executionTraceMode = executionTraceFull
	run := testRun(1)
	run.CreatedAt = time.Now().Add(-50 * time.Millisecond)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateDeadLetter,
		calls[0].
			to)

	traceValue, ok := calls[0].fields["execution_trace"]
	require.True(t,
		ok)

	trace, ok := traceValue.(*domain.ExecutionTrace)
	require.True(t,
		ok)
	require.Positive(t,
		trace.QueueWaitMs)
	require.Positive(t,
		trace.TotalMs)
}
