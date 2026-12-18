package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
)

// A result that reaches the executor of a worker mode run is checked as the one of an HTTP endpoint is.
func TestAWorkerResultThatCannotBeStoredFailsTheAttempt(t *testing.T) {
	t.Parallel()

	t.Run("DISP-184 the check finds it", func(t *testing.T) {
		t.Parallel()
		exec := newTestExecutor(t, &mockExecutorStore{}, &mockExecQueue{}, time.Hour, nil)

		result, err := exec.checkedAnswer(context.Background(), testRun(1), testJob("", 3, 30),
			workertask.Result{AssignmentID: "a", Status: "success", Output: []byte(`"\u0000"`)})

		require.NoError(t, err)
		assert.Equal(t, string(domain.RunStateFailed), result.Status)
		assert.Contains(t, result.Error, "the answer cannot be stored")
		assert.Empty(t, result.Output)
	})

	t.Run("DISP-184 only the database finds it", func(t *testing.T) {
		t.Parallel()
		store := &mockExecutorStore{updateRunStatusFn: func(_ context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
			if to == domain.RunStateCompleted {
				return &pgconn.PgError{Code: "22P05"}
			}
			return nil
		}}
		exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, nil)
		job, run := testJob("", 3, 30), testRun(1)
		run.Status = domain.RunStateRunning

		status, written := exec.applyWorkerRunResult(context.Background(), run, job, defaultExecutionPolicy(job).forRun(run),
			workertask.Result{Status: "success", Output: []byte(`{"ok":true}`)})

		assert.True(t, written)
		assert.Equal(t, domain.WorkerTaskStatusFailed, status)
		retry := requireLastStatusUpdateTo(t, store.statusUpdates(), domain.RunStateQueued)
		assert.Equal(t, domain.RunStateRunning, retry.from)
		assert.Contains(t, retry.fields["error"], "the answer cannot be stored")
	})
}

// The error text can quote what the customer sent, so the move that writes it must not be refused for it.
func TestAnErrorTextIsStoredWithoutWhatPostgresRefuses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		attempt int
		to      domain.RunStateName
	}{{1, domain.RunStateQueued}, {3, domain.RunStateDeadLetter}} {
		t.Run("DISP-185 "+string(tc.to), func(t *testing.T) {
			t.Parallel()
			store := &mockExecutorStore{}
			exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, nil)
			job, run := testJob("", 3, 30), testRun(tc.attempt)

			exec.handleFailure(context.Background(), run, job, defaultExecutionPolicy(job).forRun(run), errors.New("broken \x00 pipe \xff"), nil)

			assert.Contains(t, requireLastStatusUpdateTo(t, store.statusUpdates(), tc.to).fields["error"], "broken  pipe ")
		})
	}
}
