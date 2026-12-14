package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func newSnapshotExecutor(t *testing.T) (exec *Executor, captured <-chan *domain.JobRun) {
	t.Helper()
	ch := make(chan *domain.JobRun, 1)
	exec = newLimitedExecutor(t, &mockExecutorStore{}, http.DefaultClient, func(c *ExecutorConfig) {
		c.WorkflowCallback = &mockWorkflowCallback{
			onTerminalFn: func(_ context.Context, run *domain.JobRun) error {
				cp := *run
				cp.Result = append(json.RawMessage(nil), run.Result...)
				if run.FinishedAt != nil {
					finished := *run.FinishedAt
					cp.FinishedAt = &finished
				}
				ch <- &cp
				return nil
			},
		}
	})
	return exec, ch
}

func awaitTerminalRun(t *testing.T, exec *Executor, ch <-chan *domain.JobRun) *domain.JobRun {
	t.Helper()
	require.NoError(t, exec.callbackWG.Wait(t.Context()))
	select {
	case run := <-ch:
		return run
	default:
		t.Fatal("workflow callback did not capture the terminal run")
		return nil
	}
}

func TestRUNS_TerminalCallbackSeesPersistedOutcome(t *testing.T) {
	t.Parallel()

	t.Run("success carries result and clears failure reason", func(t *testing.T) {
		t.Parallel()
		exec, ch := newSnapshotExecutor(t)
		run := testRun(1)
		run.FailureReason = domain.FailureReasonJobError
		job := testJob("https://example.com", 1, 30)
		result := json.RawMessage(`{"done":true}`)

		require.True(t, exec.handleSuccess(context.Background(), run, job, result))
		got := awaitTerminalRun(t, exec, ch)

		assert.Equal(t, domain.RunStateCompleted, got.Status)
		assert.Equal(t, result, got.Result)
		assert.Empty(t, got.FailureReason)
		assert.NotNil(t, got.FinishedAt)
	})

	t.Run("failure carries error, failure reason, and finish time", func(t *testing.T) {
		t.Parallel()
		exec, ch := newSnapshotExecutor(t)
		run := testRun(1)
		job := testJob("https://example.com", 1, 30)
		policy := defaultExecutionPolicy(job).forRun(run)

		require.True(t, exec.handleFailure(context.Background(), run, job, policy, errors.New("boom"), nil))
		got := awaitTerminalRun(t, exec, ch)

		assert.Equal(t, domain.RunStateDeadLetter, got.Status)
		assert.Equal(t, "boom", got.Error)
		assert.Equal(t, domain.FailureReasonJobError, got.FailureReason)
		assert.NotNil(t, got.FinishedAt)
	})

	t.Run("attempt timeout terminal move carries its error and reason", func(t *testing.T) {
		t.Parallel()
		exec, ch := newSnapshotExecutor(t)
		run := testRun(1)
		job := testJob("https://example.com", 1, 30)
		policy := defaultExecutionPolicy(job).forRun(run)

		exec.handleTimeout(context.Background(), run, job, policy, nil)
		got := awaitTerminalRun(t, exec, ch)

		assert.Equal(t, domain.RunStateDeadLetter, got.Status)
		assert.Equal(t, executionTimedOutError, got.Error)
		assert.Equal(t, domain.FailureReasonJobError, got.FailureReason)
		assert.NotNil(t, got.FinishedAt)
	})

	t.Run("system failure and refusal carry their reason", func(t *testing.T) {
		t.Parallel()
		for name, end := range map[string]func(*Executor, *domain.JobRun, *domain.Job){
			"system": func(exec *Executor, run *domain.JobRun, _ *domain.Job) {
				exec.handleSystemFailure(context.Background(), run, "job could not be loaded")
			},
			"refused": func(exec *Executor, run *domain.JobRun, job *domain.Job) {
				exec.refuseRun(context.Background(), run, job, "endpoint is not allowed")
			},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				exec, ch := newSnapshotExecutor(t)
				run := testRun(1)
				job := testJob("https://example.com", 1, 30)

				end(exec, run, job)
				got := awaitTerminalRun(t, exec, ch)

				assert.Equal(t, domain.RunStateDeadLetter, got.Status)
				assert.NotEmpty(t, got.Error)
				assert.NotEmpty(t, got.FailureReason)
				assert.NotNil(t, got.FinishedAt)
			})
		}
	})
}

func TestRUNS_RunTimeoutCallbackSeesOutcome(t *testing.T) {
	t.Parallel()
	exec, ch := newSnapshotExecutor(t)
	run := testRun(1)
	job := testJob("https://example.com", 1, 30)

	exec.handleRunTimeout(context.Background(), run, job, nil)
	got := awaitTerminalRun(t, exec, ch)

	assert.Equal(t, domain.RunStateTimedOut, got.Status)
	assert.Equal(t, runTimedOutError, got.Error)
	assert.Equal(t, domain.FailureReasonNone, got.FailureReason)
	assert.NotNil(t, got.FinishedAt)
}
