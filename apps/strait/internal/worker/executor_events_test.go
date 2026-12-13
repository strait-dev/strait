package worker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestCompletedRunEvent_UsesTransitionAndRunState(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	startedAt := createdAt.Add(time.Hour)
	trace := &domain.ExecutionTrace{DispatchMs: 42}
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateCompleted,
		Attempt:   2,
		CreatedAt: createdAt,
		StartedAt: &startedAt,
		QueueWait: 250 * time.Millisecond,
	}
	job := &domain.Job{ID: "job-1"}
	transition := successfulRunTransition{
		to:      domain.RunStateCompleted,
		execDur: 1500 * time.Millisecond,
	}

	event := newCompletedRunEvent(run, job, trace, transition)
	require.Equal(t,
		EventCompleted,

		event.Type)
	require.Equal(t,
		run, event.
			Run)
	require.Equal(t,
		job, event.
			Job)
	require.Equal(t,
		domain.
			RunStateRunning,
		event.FromStatus,
	)
	require.Equal(t,
		domain.
			RunStateCompleted,
		event.ToStatus,
	)
	require.Equal(t,
		trace,
		event.
			ExecTrace)
	require.Equal(t,
		1500*
			time.
				Millisecond, event.ExecDur,
	)
	require.Equal(t, 2, event.
		Attempt)
	require.Equal(t,
		250*time.
			Millisecond, event.QueueWait,
	)
}

func TestTerminalRunEvent_UsesTerminalStatusAndRunState(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	startedAt := createdAt.Add(time.Hour)
	trace := &domain.ExecutionTrace{DispatchMs: 24}
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateTimedOut,
		Attempt:   3,
		CreatedAt: createdAt,
		StartedAt: &startedAt,
		QueueWait: 300 * time.Millisecond,
	}
	job := &domain.Job{ID: "job-1"}

	event := newTerminalRunEvent(EventTimedOut, run, job, domain.RunStateTimedOut, trace)
	require.Equal(t,
		EventTimedOut,

		event.Type)
	require.Equal(t,
		run, event.
			Run)
	require.Equal(t,
		job, event.
			Job)
	require.Equal(t,
		domain.
			RunStateRunning,
		event.FromStatus,
	)
	require.Equal(t,
		domain.
			RunStateTimedOut,
		event.ToStatus,
	)
	require.Equal(t,
		trace,
		event.
			ExecTrace)
	require.EqualValues(t, 0, event.
		ExecDur)
	require.Equal(t, 3, event.
		Attempt)
	require.Equal(t,
		300*time.
			Millisecond, event.QueueWait,
	)
}

func TestTerminalRunEvent_DeadLettered(t *testing.T) {
	t.Parallel()

	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateDeadLetter,
		Attempt:   4,
	}
	job := &domain.Job{ID: "job-1"}

	event := newTerminalRunEvent(EventDeadLettered, run, job, domain.RunStateDeadLetter, nil)
	require.Equal(t,
		EventDeadLettered,

		event.Type)
	require.Equal(t,
		domain.
			RunStateDeadLetter,
		event.ToStatus,
	)
	require.Equal(t, 4, event.
		Attempt)
	require.EqualValues(t, 0, event.
		QueueWait)
}

func TestRetriedRunEvent_UsesNextAttemptAndRunState(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	startedAt := createdAt.Add(time.Hour)
	trace := &domain.ExecutionTrace{DispatchMs: 12}
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateRunning,
		Attempt:   2,
		CreatedAt: createdAt,
		StartedAt: &startedAt,
		QueueWait: 400 * time.Millisecond,
	}
	job := &domain.Job{ID: "job-1"}

	event := newRetriedRunEvent(run, job, trace)
	require.Equal(t,
		EventRetried,

		event.Type)
	require.Equal(t,
		run, event.
			Run)
	require.Equal(t,
		job, event.
			Job)
	require.Equal(t,
		domain.
			RunStateRunning,
		event.FromStatus,
	)
	require.Equal(t,
		domain.
			RunStateQueued,
		event.ToStatus,
	)
	require.Equal(t,
		trace,
		event.
			ExecTrace)
	require.Equal(t, 3, event.
		Attempt)
	require.Equal(t,
		400*time.
			Millisecond, event.QueueWait,
	)
	require.EqualValues(t, 0, event.
		ExecDur)
}

func TestSystemFailedRunEvent_UsesTransitionAndRunState(t *testing.T) {
	t.Parallel()

	createdAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	startedAt := createdAt.Add(time.Hour)
	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		JobID:     "job-1",
		Status:    domain.RunStateDeadLetter,
		Attempt:   5,
		CreatedAt: createdAt,
		StartedAt: &startedAt,
		QueueWait: 500 * time.Millisecond,
	}
	transition := systemFailureTransition{
		from: domain.RunStateQueued,
		to:   domain.RunStateDeadLetter,
	}

	event := newSystemFailedRunEvent(run, transition)
	require.Equal(t,
		EventSystemFailed,

		event.Type)
	require.Equal(t,
		run, event.
			Run)
	require.Nil(t, event.
		Job)
	require.Equal(t,
		domain.
			RunStateQueued,
		event.FromStatus,
	)
	require.Equal(t,
		domain.
			RunStateDeadLetter,
		event.ToStatus,
	)
	require.Equal(t, 5, event.
		Attempt)
	require.Equal(t,
		500*time.
			Millisecond, event.QueueWait,
	)
	require.Nil(t, event.
		ExecTrace)
	require.EqualValues(t, 0, event.
		ExecDur)
}
