//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	orcstore "strait/internal/store"
	"strait/internal/testutil"
)

// Mock publisher for worker tests.

// Mock pipeline callback.

type mockPipelineCallback struct {
	onTerminalFn func(ctx context.Context, run *domain.JobRun) error
	calls        atomic.Int32
}

func (m *mockPipelineCallback) OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error {
	m.calls.Add(1)
	if m.onTerminalFn != nil {
		return m.onTerminalFn(ctx, run)
	}
	return nil
}

// notifyPipelineCallback tests.

func TestNotifyPipelineCallback_NilCallback(t *testing.T) {
	t.Parallel()
	e := &Executor{pipelineCallback: nil}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1"}
	// Should not panic.
	e.notifyPipelineCallback(context.Background(), run)
}

func TestNotifyPipelineCallback_Success(t *testing.T) {
	t.Parallel()
	var capturedRunID string
	cb := &mockPipelineCallback{
		onTerminalFn: func(_ context.Context, run *domain.JobRun) error {
			capturedRunID = run.ID
			return nil
		},
	}
	e := &Executor{pipelineCallback: cb, logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-99", JobID: "job-1"}

	e.notifyPipelineCallback(context.Background(), run)
	require.NoError(t, e.callbackWG.Wait(context.Background()))
	require.EqualValues(t, 1, cb.calls.Load())
	require.Equal(t,
		"run-99", capturedRunID,
	)
}

func TestNotifyPipelineCallback_Error(t *testing.T) {
	t.Parallel()
	cb := &mockPipelineCallback{
		onTerminalFn: func(_ context.Context, _ *domain.JobRun) error {
			return errors.New("callback failed")
		},
	}
	e := &Executor{pipelineCallback: cb, logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1"}

	// Should not panic, should log error.
	e.notifyPipelineCallback(context.Background(), run)
	require.NoError(t, e.callbackWG.Wait(context.Background()))
	require.EqualValues(t, 1, cb.calls.Load())
}

// resolveExecutionPolicy tests.

func TestResolveExecutionPolicy_NoPipelineStep(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{}
	e := &Executor{store: ms, logger: noopLogger()}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: ""}
	fallback := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	got, err := e.resolveExecutionPolicy(context.Background(), run, fallback)
	require.NoError(
		t, err)
	require.False(t,
		got.maxAttempts !=
			3 || got.
			timeoutSecs !=
			30,
	)
}

func TestResolveExecutionPolicy_StepRunNotFound(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return nil, nil
		},
	}
	e := &Executor{store: ms, logger: noopLogger()}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: "wsr-missing"}
	fallback := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	_, err := e.resolveExecutionPolicy(context.Background(), run, fallback)
	require.ErrorIs(t,
		err, orcstore.
			ErrPipelineStepRunNotFound)
}

func TestResolveExecutionPolicy_StepRunError(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return nil, errors.New("db error")
		},
	}
	e := &Executor{store: ms, logger: noopLogger()}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: "wsr-1"}
	fallback := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	_, err := e.resolveExecutionPolicy(context.Background(), run, fallback)
	require.Error(t,
		err)
}

func TestResolveExecutionPolicy_PipelineRunNotFound(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "wsr-1", PipelineRunID: "wr-missing", StepRef: "step-a"}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return nil, nil
		},
	}
	e := &Executor{store: ms, logger: noopLogger()}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: "wsr-1"}
	fallback := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	got, err := e.resolveExecutionPolicy(context.Background(), run, fallback)
	require.NoError(
		t, err)
	require.Equal(t, 3, got.maxAttempts)
}

func TestResolveExecutionPolicy_PipelineRunError(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "wsr-1", PipelineRunID: "wr-1", StepRef: "step-a"}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return nil, errors.New("db error")
		},
	}
	e := &Executor{store: ms, logger: noopLogger()}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: "wsr-1"}
	fallback := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	_, err := e.resolveExecutionPolicy(context.Background(), run, fallback)
	require.Error(t,
		err)
}

func TestResolveExecutionPolicy_OverridesFromStep(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "wsr-1", PipelineRunID: "wr-1", StepRef: "step-a"}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 2}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{
					StepRef:               "step-other",
					RetryMaxAttempts:      10,
					TimeoutSecsOverride:   120,
					RetryBackoff:          "linear",
					RetryInitialDelaySecs: 5,
					RetryMaxDelaySecs:     600,
				},
				{
					StepRef:               "step-a",
					RetryMaxAttempts:      7,
					TimeoutSecsOverride:   90,
					RetryBackoff:          domain.RetryBackoffFixed,
					RetryInitialDelaySecs: 10,
					RetryMaxDelaySecs:     300,
				},
			}, nil
		},
	}
	e := &Executor{store: ms, logger: noopLogger()}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: "wsr-1"}
	fallback := executionPolicy{
		maxAttempts: 3,
		timeoutSecs: 30,
		retry:       domain.RetryPolicy{Backoff: domain.RetryBackoffExponential, InitialDelaySecs: 1, MaxDelaySecs: 3600},
	}

	got, err := e.resolveExecutionPolicy(context.Background(), run, fallback)
	require.NoError(
		t, err)

	testutil.AssertEqual(t, got, executionPolicy{
		maxAttempts: 7,
		timeoutSecs: 90,
		retry:       domain.RetryPolicy{Backoff: domain.RetryBackoffFixed, InitialDelaySecs: 10, MaxDelaySecs: 300},
	}, cmp.AllowUnexported(executionPolicy{}))
}

func TestResolveExecutionPolicy_StepNotFoundInList(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "wsr-1", PipelineRunID: "wr-1", StepRef: "step-missing"}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "step-a", RetryMaxAttempts: 10},
				{StepRef: "step-b", RetryMaxAttempts: 5},
			}, nil
		},
	}
	e := &Executor{store: ms, logger: noopLogger()}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: "wsr-1"}
	fallback := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	got, err := e.resolveExecutionPolicy(context.Background(), run, fallback)
	require.NoError(
		t, err)
	require.Equal(t, 3, got.maxAttempts)

	// Step not found → returns fallback unchanged.
}

func TestResolveExecutionPolicy_ListStepsError(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "wsr-1", PipelineRunID: "wr-1", StepRef: "step-a"}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return nil, errors.New("db error")
		},
	}
	e := &Executor{store: ms, logger: noopLogger()}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: "wsr-1"}
	fallback := executionPolicy{maxAttempts: 3, timeoutSecs: 30}

	_, err := e.resolveExecutionPolicy(context.Background(), run, fallback)
	require.Error(t,
		err)
}

func TestResolveExecutionPolicy_PartialOverrides(t *testing.T) {
	t.Parallel()
	ms := &mockExecutorStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "wsr-1", PipelineRunID: "wr-1", StepRef: "step-a"}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{
					StepRef:          "step-a",
					RetryMaxAttempts: 5,
					// Other fields zero, should NOT override fallback.
				},
			}, nil
		},
	}
	e := &Executor{store: ms, logger: noopLogger()}

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", PipelineStepRunID: "wsr-1"}
	fallback := executionPolicy{
		maxAttempts: 3,
		timeoutSecs: 60,
		retry:       domain.RetryPolicy{Backoff: domain.RetryBackoffExponential, InitialDelaySecs: 2, MaxDelaySecs: 1800},
	}

	got, err := e.resolveExecutionPolicy(context.Background(), run, fallback)
	require.NoError(
		t, err)

	testutil.AssertEqual(t, got, executionPolicy{
		maxAttempts: 5,
		timeoutSecs: 60,
		retry:       domain.RetryPolicy{Backoff: domain.RetryBackoffExponential, InitialDelaySecs: 2, MaxDelaySecs: 1800},
	}, cmp.AllowUnexported(executionPolicy{}))
}

// dispatchToEndpoint tests.

func TestDispatchToEndpoint_Success_DISP001(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "run-1", r.Header.Get("X-Run-Id"))
		assert.Equal(t, "job-1", r.Header.Get("X-Job-Id"))
		assert.Equal(t, "1", r.Header.Get("X-Attempt"))

		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"result":"ok"}`)
	}))
	defer srv.Close()

	e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", Attempt: 1, Payload: json.RawMessage(`{"input":"data"}`)}

	result, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)
	require.NoError(t, err)
	require.JSONEq(t,
		`{"result":"ok"}`,
		string(result),
	)
}

func TestDispatchToEndpoint_SuccessWithTextBodyReturnsJSONString_DISP002(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "ok")
	}))
	defer srv.Close()

	e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", Attempt: 1}

	result, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)
	require.NoError(
		t, err)
	require.True(t,
		json.Valid(result))
	require.Equal(t,
		`"ok"`, string(result))
}

func TestDispatchToEndpoint_WithExtraHeaders(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t,
			"secret-value", r.
				Header.Get("X-Secret-My_key"))

		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", Attempt: 1}
	headers := map[string]string{"X-Secret-MY_KEY": "secret-value"}

	_, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, headers)
	require.NoError(
		t, err)
}

func TestDispatchToEndpoint_NonOKStatus(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, "service down")
	}))
	defer srv.Close()

	e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", Attempt: 1}

	_, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)
	require.Error(t,
		err)

	var endpointErr *domain.EndpointError
	require.ErrorAs(t,
		err, &endpointErr)
	require.Equal(t,
		http.StatusServiceUnavailable,

		endpointErr.
			StatusCode,
	)
}

func TestDispatchToEndpoint_EmptyBody_DISP003(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	e := &Executor{httpClient: srv.Client(), logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", Attempt: 1}

	result, err := e.dispatchToEndpoint(context.Background(), srv.URL, run, nil)
	require.NoError(
		t, err)
	require.Nil(t, result)
}

func TestDispatchToEndpoint_InvalidURL(t *testing.T) {
	t.Parallel()
	e := &Executor{httpClient: http.DefaultClient, logger: noopLogger()}
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", JobID: "job-1", Attempt: 1}

	_, err := e.dispatchToEndpoint(context.Background(), "://invalid", run, nil)
	require.Error(t,
		err)
}

// handleSuccess through execute, with the pipeline callback.

func TestExecutor_HandleSuccess_CallsBack(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"done":true}`)
	}))
	defer srv.Close()

	cb := &mockPipelineCallback{}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return testJob(srv.URL, 3, 30), nil
		},
	}

	pool := NewPool(4)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             &mockExecQueue{},
		Store:             ms,
		PollInterval:      time.Millisecond,
		HeartbeatInterval: time.Hour,
		HTTPClient:        srv.Client(),
		PipelineCallback:  cb,
	})

	run := testRun(1)
	exec.execute(context.Background(), run)

	waitForCondition(t, 2*time.Second, func() bool {
		return cb.calls.Load() >= 1
	}, "callback call")
	require.EqualValues(t, 1, cb.calls.Load())

	updates := ms.statusUpdates()
	found := false
	for _, u := range updates {
		if u.to == domain.RunStateCompleted {
			found = true
		}
	}
	require.True(t,
		found)
}

// handleFailure with the pipeline callback.

func TestExecutor_HandleFailure_CallsBack(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		fmt.Fprint(w, "error")
	}))
	defer srv.Close()

	cb := &mockPipelineCallback{}

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return testJob(srv.URL, 1, 30), nil // maxAttempts=1 → immediate failure.
		},
	}

	pool := NewPool(4)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             &mockExecQueue{},
		Store:             ms,
		PollInterval:      time.Millisecond,
		HeartbeatInterval: time.Hour,
		HTTPClient:        srv.Client(),
		PipelineCallback:  cb,
	})

	run := testRun(1)
	exec.execute(context.Background(), run)

	waitForCondition(t, 2*time.Second, func() bool {
		return cb.calls.Load() >= 1
	}, "callback call")
	require.EqualValues(t, 1, cb.calls.Load())

	updates := ms.statusUpdates()
	found := false
	for _, u := range updates {
		if u.to == domain.RunStateDeadLetter {
			found = true
		}
	}
	require.True(t,
		found)
}

// Pipeline step run → execution policy override through execute.

func TestExecutor_Execute_WithPipelinePolicyOverride(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"ok":true}`)
	}))
	defer srv.Close()

	ms := &mockExecutorStore{
		getJobFn: func(_ context.Context, _ string) (*domain.Job, error) {
			return testJob(srv.URL, 3, 30), nil
		},
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "wsr-1", PipelineRunID: "wr-1", StepRef: "step-a"}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{
					StepRef:             "step-a",
					RetryMaxAttempts:    10,
					TimeoutSecsOverride: 120,
				},
			}, nil
		},
	}

	pool := NewPool(4)
	t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })

	exec := NewExecutor(ExecutorConfig{
		JWTSigningKey:     testRunTokenKey,
		Pool:              pool,
		Queue:             &mockExecQueue{},
		Store:             ms,
		PollInterval:      time.Millisecond,
		HeartbeatInterval: time.Hour,
		HTTPClient:        srv.Client(),
	})

	run := testRun(1)
	run.PipelineStepRunID = "wsr-1"
	exec.execute(context.Background(), run)

	updates := ms.statusUpdates()
	found := false
	for _, u := range updates {
		if u.to == domain.RunStateCompleted {
			found = true
		}
	}
	require.True(t,
		found)
}

// noopLogger returns a logger that discards all output.
func noopLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

// waitForCondition polls until cond returns true or the timeout expires.
func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	deadline := time.After(timeout)
	for {
		if cond() {
			return
		}
		select {
		case <-ticker.C:
		case <-deadline:
			require.Failf(t, "test failure", "timed out waiting for %s", desc)
		}
	}
}
