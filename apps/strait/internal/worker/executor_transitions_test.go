package worker

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	orcstore "strait/internal/store"
)

func TestSystemFailureTransition_PreservesSourceStatus(t *testing.T) {
	t.Parallel()

	finishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateQueued,
	}

	transition := newSystemFailureTransition(run, "pool unavailable", finishedAt)
	require.Equal(t, domain.
		RunStateQueued,
		transition.
			from,
	)
	require.Equal(t, domain.
		RunStateDeadLetter,

		transition.
			to)
	require.True(t, transition.
		finished.
		Equal(finishedAt),
	)
	require.Equal(t, orcstore.WriteTime(finishedAt), transition.fields.FinishedAt)
	require.Equal(t, orcstore.WriteValue("pool unavailable"), transition.fields.Error)
	require.Equal(t, domain.FailureReasonSystemError, transition.fields.FailureReason)
}

func TestSuccessfulRunTransition_WithResultTraceAndDuration(t *testing.T) {
	t.Parallel()

	startedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	finishedAt := startedAt.Add(1500 * time.Millisecond)
	result := json.RawMessage(`{"ok":true}`)
	trace := &domain.ExecutionTrace{DispatchMs: 42}
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateRunning,
		StartedAt: &startedAt,
	}
	exec := &Executor{executionTraceMode: executionTraceFull}

	transition := exec.newSuccessfulRunTransition(run, result, trace, finishedAt)
	require.Equal(t, domain.
		RunStateCompleted,
		transition.
			to,
	)
	require.True(t, transition.
		finished.
		Equal(finishedAt),
	)
	require.Equal(t, 1500*
		time.Millisecond,
		transition.
			execDur)
	require.True(t, transition.
		started,
	)
	require.Equal(t, orcstore.WriteTime(finishedAt), transition.fields.FinishedAt)
	require.Equal(t, orcstore.WriteValue(result), transition.fields.Result)
	require.Equal(t, trace, transition.fields.DispatchTrace)
}

func TestSuccessfulRunTransition_EmptyResultSkipsOptionalFields(t *testing.T) {
	t.Parallel()

	finishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	trace := &domain.ExecutionTrace{DispatchMs: 42}
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateRunning,
	}
	exec := &Executor{executionTraceMode: executionTraceOff}

	transition := exec.newSuccessfulRunTransition(run, nil, trace, finishedAt)
	require.EqualValues(t, 0, transition.
		execDur,
	)
	require.False(t, transition.
		started,
	)

	require.Empty(t, transition.fields.Result)
	require.Empty(t, transition.fields.DispatchTrace)
}

func TestTimeoutRunTransition_Retry(t *testing.T) {
	t.Parallel()

	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Attempt:   1,
		Priority:  4,
	}
	job := &domain.Job{
		ID:                 "job-1",
		RetryPriorityBoost: 2,
	}
	policy := executionPolicy{
		maxAttempts: 3,
		retry:       domain.RetryPolicy{Backoff: domain.RetryBackoffFixed, InitialDelaySecs: 1, MaxDelaySecs: 30},
	}

	finishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	transition := newTimeoutRunTransition(run, job, policy, finishedAt)
	require.True(t, transition.
		retry)
	require.False(t, transition.
		retryAt.
		Before(finishedAt))
	require.EqualValues(t, 2, transition.requeue["attempt"])
	require.Equal(t, executionTimedOutError,

		transition.requeue["error"])
	require.NotContains(t, transition.requeue, "failure_reason")
	require.EqualValues(t, 6, transition.requeue["priority"])
	require.Nil(t, transition.requeue["started_at"])
	require.Nil(t, transition.requeue["finished_at"])
}

func TestTimeoutRunTransition_Terminal(t *testing.T) {
	t.Parallel()

	finishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Attempt:   3,
		Priority:  4,
	}
	job := &domain.Job{
		ID:                 "job-1",
		RetryPriorityBoost: 2,
	}
	policy := executionPolicy{maxAttempts: 3}

	transition := newTimeoutRunTransition(run, job, policy, finishedAt)
	require.False(t, transition.
		retry,
	)
	require.True(t, transition.
		retryAt.
		IsZero())
	require.Equal(t, orcstore.WriteTime(finishedAt), transition.fields.FinishedAt)
	require.Equal(t, orcstore.WriteValue(executionTimedOutError), transition.fields.Error)
	require.Equal(t, domain.FailureReasonJobError, transition.fields.FailureReason)

	require.Nil(t, transition.requeue)
	require.Empty(t, transition.fields.Attempt)
}

func TestFailureRunTransition_RetryTracksPoisonMetadata(t *testing.T) {
	t.Parallel()

	threshold := 3
	errInput := &domain.EndpointError{StatusCode: 500, Body: "db down"}
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Attempt:   1,
		Priority:  4,
	}
	job := &domain.Job{
		ID:                  "job-1",
		RetryPriorityBoost:  2,
		PoisonPillThreshold: &threshold,
	}
	policy := executionPolicy{
		maxAttempts: 3,
		retry:       domain.RetryPolicy{Backoff: domain.RetryBackoffFixed, InitialDelaySecs: 1, MaxDelaySecs: 30},
	}

	finishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	transition := newFailureRunTransition(
		run,
		job,
		policy,
		errInput,
		errInput.Error(),
		domain.FailureReasonJobError,
		finishedAt,
	)
	require.True(t, transition.
		retry)
	require.False(t, transition.
		retryAt.
		Before(finishedAt))
	require.Nil(t, transition.
		poisonPill)
	require.Equal(t, errInput.
		Error(),
		transition.
			errMsg,
	)
	require.Equal(t, domain.FailureReasonJobError, transition.reason)
	require.EqualValues(t, 2, transition.requeue["attempt"])
	require.EqualValues(t, 6, transition.requeue["priority"])

	meta, ok := transition.requeue["metadata"].(map[string]string)
	require.True(t, ok)
	require.Equal(t, errorHashForError(errInput),
		meta["_error_hash"])
	require.Equal(t, "1",
		meta["_error_hash_count"])
}

func TestFailureRunTransition_PoisonPillTerminal(t *testing.T) {
	t.Parallel()

	threshold := 3
	finishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	errInput := &domain.EndpointError{StatusCode: 500, Body: "db down"}
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Attempt:   2,
		Priority:  4,
		Metadata: map[string]string{
			"_error_hash":       errorHashForError(errInput),
			"_error_hash_count": "2",
		},
	}
	job := &domain.Job{
		ID:                  "job-1",
		RetryPriorityBoost:  2,
		PoisonPillThreshold: &threshold,
	}
	policy := executionPolicy{maxAttempts: 5}

	transition := newFailureRunTransition(run, job, policy, errInput, errInput.Error(), domain.FailureReasonJobError, finishedAt)
	require.False(t, transition.
		retry,
	)
	require.NotNil(t, transition.
		poisonPill,
	)
	require.Equal(t, 3, transition.
		poisonPill.
		count,
	)
	require.Equal(t, threshold,
		transition.
			poisonPill.
			threshold,
	)
	require.Contains(t, transition.
		errMsg, "poison pill detected (same error 3 times)")
	require.Equal(t, orcstore.WriteTime(finishedAt), transition.fields.FinishedAt)

	require.Empty(t, transition.fields.Attempt)
	require.Nil(t, transition.requeue)
	require.Equal(t, "3", run.Metadata["_error_hash_count"])
}

func TestFailureRunTransition_NonRetryableSkipsPoisonMetadata(t *testing.T) {
	t.Parallel()

	threshold := 3
	errInput := &domain.EndpointError{StatusCode: 400, Body: "bad request"}
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Attempt:   1,
	}
	job := &domain.Job{
		ID:                  "job-1",
		PoisonPillThreshold: &threshold,
	}
	policy := executionPolicy{maxAttempts: 3}
	finishedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	transition := newFailureRunTransition(run, job, policy, errInput, errInput.Error(), domain.FailureReasonNonRetryable, finishedAt)
	require.False(t, transition.
		retry,
	)
	require.Nil(t, transition.
		poisonPill)
	require.Nil(t, run.Metadata)

	require.Nil(t, transition.requeue)
	require.Equal(t, orcstore.WriteTime(finishedAt), transition.fields.FinishedAt)
	require.Equal(t, orcstore.WriteValue(errInput.Error()), transition.fields.Error)
}
