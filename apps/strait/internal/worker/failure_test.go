package worker

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"strait/internal/deadletter"
	"strait/internal/dispatch"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failureRowsMaxAttempts is the attempt limit every row below runs with.
const failureRowsMaxAttempts = 3

// failureRowsRun drives one failed attempt and returns the single state write it
// made. The write must be a legal move, because the store rejects any other.
func failureRowsRun(t *testing.T, attempt int, drive func(*Executor, *domain.JobRun, *domain.Job, executionPolicy)) (statusUpdateCall, *mockExecutorStore) {
	t.Helper()

	store := &mockExecutorStore{}
	exec := newSnoozeTestExecutor(t, store, 0)

	return failureRowsDrive(t, exec, store, attempt, drive), store
}

func failureRowsDrive(t *testing.T, exec *Executor, store *mockExecutorStore, attempt int, drive func(*Executor, *domain.JobRun, *domain.Job, executionPolicy)) statusUpdateCall {
	t.Helper()

	run := testRun(attempt)
	run.Status = domain.RunStateRunning
	job := testJob("http://localhost", failureRowsMaxAttempts, 30)
	run.ProjectID = job.ProjectID

	drive(exec, run, job, executionPolicy{maxAttempts: failureRowsMaxAttempts, timeoutSecs: 30})

	calls := store.statusUpdates()
	require.Len(t, calls, 1)

	reason, _ := calls[0].fields["failure_reason"].(domain.FailureReason)
	_, err := domain.TransitionRun(calls[0].from, calls[0].to, reason)
	require.NoError(t, err, "the write must be a legal move with a matching reason")

	return calls[0]
}

func failureRowsFail(err error) func(*Executor, *domain.JobRun, *domain.Job, executionPolicy) {
	return func(e *Executor, run *domain.JobRun, job *domain.Job, policy executionPolicy) {
		e.handleFailure(context.Background(), run, job, policy, err, nil)
	}
}

func failureRowsTimeout(e *Executor, run *domain.JobRun, job *domain.Job, policy executionPolicy) {
	e.handleTimeout(context.Background(), run, job, policy, nil)
}

func assertFailureRowsRetried(t *testing.T, call statusUpdateCall, attempt int) {
	t.Helper()
	assert.Equal(t, domain.RunStateQueued, call.to)
	assert.False(t, call.to.IsFinal())
	assert.EqualValues(t, attempt+1, call.fields["attempt"])
	assert.NotContains(t, call.fields, "failure_reason", "a retried attempt records no run failure")
}

func assertFailureRowsDeadLettered(t *testing.T, call statusUpdateCall, reason domain.FailureReason) {
	t.Helper()
	assert.Equal(t, domain.RunStateDeadLetter, call.to)
	assert.Equal(t, reason, call.fields["failure_reason"])
}

func TestRunFailureRows(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-098 a retryable failure on the last attempt ends dead_letter with its reason", func(t *testing.T) {
		t.Parallel()
		call, store := failureRowsRun(t, failureRowsMaxAttempts, failureRowsFail(&dispatch.TargetRejectedError{Status: 502}))

		assertFailureRowsDeadLettered(t, call, domain.FailureReasonJobError)
		assert.Empty(t, store.scheduleRetries())
	})

	t.Run("RUNS-110 a 4xx other than 429 with attempts left is not retried", func(t *testing.T) {
		t.Parallel()
		call, store := failureRowsRun(t, 1, failureRowsFail(&dispatch.TargetRejectedError{Status: 403}))

		assertFailureRowsDeadLettered(t, call, domain.FailureReasonNonRetryable)
		assert.Empty(t, store.scheduleRetries())
	})

	t.Run("RUNS-125 an attempt timeout with attempts left is retried", func(t *testing.T) {
		t.Parallel()
		call, store := failureRowsRun(t, 1, failureRowsTimeout)

		assertFailureRowsRetried(t, call, 1)
		assert.Len(t, store.scheduleRetries(), 1)
	})

	t.Run("RUNS-126 an attempt timeout on the last attempt ends dead_letter job_error", func(t *testing.T) {
		t.Parallel()
		call, store := failureRowsRun(t, failureRowsMaxAttempts, failureRowsTimeout)

		assertFailureRowsDeadLettered(t, call, domain.FailureReasonJobError)
		assert.Empty(t, store.scheduleRetries())
	})

	t.Run("RUNS-135 a target unreachable on every attempt ends dead_letter unreachable", func(t *testing.T) {
		t.Parallel()
		unreachable := fmt.Errorf("%w: dial tcp: connection refused", dispatch.ErrTargetUnreachable)

		for attempt := 1; attempt < failureRowsMaxAttempts; attempt++ {
			call, _ := failureRowsRun(t, attempt, failureRowsFail(unreachable))
			assertFailureRowsRetried(t, call, attempt)
		}
		last, _ := failureRowsRun(t, failureRowsMaxAttempts, failureRowsFail(unreachable))
		assertFailureRowsDeadLettered(t, last, domain.FailureReasonUnreachable)
	})

	t.Run("RUNS-136 a 400, 404 or 422 is not retried and ends dead_letter non_retryable", func(t *testing.T) {
		t.Parallel()
		for _, status := range []int{400, 404, 422} {
			call, store := failureRowsRun(t, 1, failureRowsFail(&dispatch.TargetRejectedError{Status: status}))

			assertFailureRowsDeadLettered(t, call, domain.FailureReasonNonRetryable)
			assert.Empty(t, store.scheduleRetries(), "status %d", status)
		}
	})

	t.Run("RUNS-137 a 500 or 503 is retried and then ends dead_letter job_error", func(t *testing.T) {
		t.Parallel()
		for _, status := range []int{500, 503} {
			rejected := &dispatch.TargetRejectedError{Status: status}

			first, _ := failureRowsRun(t, 1, failureRowsFail(rejected))
			assertFailureRowsRetried(t, first, 1)

			last, _ := failureRowsRun(t, failureRowsMaxAttempts, failureRowsFail(rejected))
			assertFailureRowsDeadLettered(t, last, domain.FailureReasonJobError)
		}
	})

	t.Run("RUNS-138 a blocked target is not retried and ends dead_letter non_retryable", func(t *testing.T) {
		t.Parallel()
		blocked := fmt.Errorf("%w: private address", dispatch.ErrTargetBlocked)
		call, store := failureRowsRun(t, 1, failureRowsFail(blocked))

		assertFailureRowsDeadLettered(t, call, domain.FailureReasonNonRetryable)
		assert.Empty(t, store.scheduleRetries())
	})

	t.Run("RUNS-141 a platform failure ends dead_letter system_error", func(t *testing.T) {
		t.Parallel()
		call, store := failureRowsRun(t, 1, func(e *Executor, run *domain.JobRun, job *domain.Job, _ executionPolicy) {
			e.handleDispatchSetupFailure(context.Background(), run, job, &dispatch.SetupError{
				Permanent: true,
				Err:       errors.New("signing key missing"),
			})
		})

		assertFailureRowsDeadLettered(t, call, domain.FailureReasonSystemError)
		assert.Empty(t, store.scheduleRetries())
	})
}

// fakeDLQStore holds the dead-letter depths the cap reads.
type fakeDLQStore struct {
	perJob     map[string]int
	perProject map[string]int
	masked     []string
}

func newFakeDLQStore() *fakeDLQStore {
	return &fakeDLQStore{perJob: map[string]int{}, perProject: map[string]int{}}
}

func (f *fakeDLQStore) DLQDepth(_ context.Context, projectID, jobID string) (int, error) {
	return f.perJob[projectID+":"+jobID], nil
}

func (f *fakeDLQStore) DLQDepthByProject(_ context.Context, projectID string) (int, error) {
	return f.perProject[projectID], nil
}

func (f *fakeDLQStore) MaskOldestDLQRow(_ context.Context, projectID, jobID string) (string, error) {
	id := "victim-" + projectID + ":" + jobID
	f.masked = append(f.masked, id)
	return id, nil
}

func (f *fakeDLQStore) DLQDepths(context.Context, []domain.DLQScope) (domain.DLQCounts, error) {
	return domain.DLQCounts{Jobs: map[domain.DLQScope]int{}, Projects: map[string]int{}}, nil
}

func (f *fakeDLQStore) MaskDLQOverflow(context.Context, map[domain.DLQScope]int) (int64, error) {
	return 0, nil
}

func TestRunFailureRows_DeadLetterCap(t *testing.T) {
	t.Parallel()

	const atCap = 2
	run := func(t *testing.T, policy deadletter.Policy) (statusUpdateCall, *fakeDLQStore) {
		t.Helper()
		job := testJob("http://localhost", failureRowsMaxAttempts, 30)
		dlq := newFakeDLQStore()
		dlq.perJob[job.ProjectID+":"+job.ID] = atCap

		store := &mockExecutorStore{}
		exec := newSnoozeTestExecutor(t, store, 0)
		exec.deadLetterCap = deadletter.NewCap(dlq, deadletter.Limits{MaxPerJob: atCap, Policy: policy}, nil)

		call := failureRowsDrive(t, exec, store, failureRowsMaxAttempts, failureRowsFail(&dispatch.TargetRejectedError{Status: 500}))
		return call, dlq
	}

	t.Run("RUNS-142 drop_oldest masks the oldest dead letter and dead letters the run", func(t *testing.T) {
		t.Parallel()
		call, dlq := run(t, deadletter.DropOldest)

		assertFailureRowsDeadLettered(t, call, domain.FailureReasonJobError)
		assert.Len(t, dlq.masked, 1)
	})

	t.Run("RUNS-142 reject ends the run failed with the overflow in its error", func(t *testing.T) {
		t.Parallel()
		call, dlq := run(t, deadletter.Reject)

		assert.Equal(t, domain.RunStateFailed, call.to)
		assert.Equal(t, domain.FailureReasonJobError, call.fields["failure_reason"])
		assert.Contains(t, call.fields["error"], "dlq overflow")
		assert.Empty(t, dlq.masked)
	})
}
