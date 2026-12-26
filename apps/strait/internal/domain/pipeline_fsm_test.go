package domain

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidatePipelineTransition_AllValidTransitions(t *testing.T) {
	t.Parallel()
	for from, toStatuses := range validPipelineTransitions {
		for _, to := range toStatuses {
			t.Run(fmt.Sprintf("%s->%s", from, to), func(t *testing.T) {
				t.Parallel()
				assert.NoError(
					t, ValidatePipelineTransition(from, to))
			})
		}
	}
}

func TestValidatePipelineTransition_InvalidTransitions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		from PipelineRunStatus
		to   PipelineRunStatus
	}{
		{WfStatusCompleted, WfStatusRunning},
		{WfStatusFailed, WfStatusCompleted},
		{WfStatusFailed, WfStatusRunning},
		{WfStatusTimedOut, WfStatusRunning},
		{WfStatusCanceled, WfStatusRunning},
		{PipelineRunStatus("pending"), WfStatusRunning},
		{WfStatusRunning, PipelineRunStatus("pending")},
		{WfStatusFailed, PipelineRunStatus("compensating")},
		{PipelineRunStatus("unknown"), WfStatusRunning},
	}

	for _, tc := range tests {
		t.Run(fmt.Sprintf("%s->%s", tc.from, tc.to), func(t *testing.T) {
			t.Parallel()
			assert.Error(t,
				ValidatePipelineTransition(tc.from, tc.to))
		})
	}
}

func TestValidatePipelineTransition_UnknownStatus(t *testing.T) {
	t.Parallel()
	err := ValidatePipelineTransition(PipelineRunStatus("unknown"), WfStatusRunning)
	require.Error(t,
		err)

	var unknownErr *UnknownValueError
	require.ErrorAs(t,
		err, &unknownErr)
}

func TestValidatePipelineTransition_TerminalHaveNoTransitions(t *testing.T) {
	t.Parallel()
	// These statuses have zero outbound transitions.
	fullyTerminal := []PipelineRunStatus{WfStatusCompleted, WfStatusFailed, WfStatusTimedOut, WfStatusCanceled}
	for _, status := range fullyTerminal {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()
			transitions, ok := validPipelineTransitions[status]
			assert.True(t,
				ok)
			assert.Empty(t, transitions)
		})
	}
}

func TestAllPipelineStatusesCovered(t *testing.T) {
	t.Parallel()
	allStatuses := []PipelineRunStatus{
		WfStatusRunning,
		WfStatusPaused,
		WfStatusCompleted,
		WfStatusFailed,
		WfStatusTimedOut,
		WfStatusCanceled,
	}

	for _, status := range allStatuses {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()
			assert.Contains(t, validPipelineTransitions, status)
		})
	}
	require.Len(t,
		validPipelineTransitions,

		len(allStatuses))
}

func TestPipelineRunStatusIsTerminal_AllStatuses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		status   PipelineRunStatus
		expected bool
	}{
		{WfStatusRunning, false},
		{WfStatusPaused, false},
		{WfStatusCompleted, true},
		{WfStatusFailed, true},
		{WfStatusTimedOut, true},
		{WfStatusCanceled, true},
	}

	for _, tc := range tests {
		t.Run(string(tc.status), func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.expected, tc.status.IsTerminal())
		})
	}
}

func TestPipelineRunStatusIsValid(t *testing.T) {
	t.Parallel()
	valid := []PipelineRunStatus{
		WfStatusRunning,
		WfStatusPaused,
		WfStatusTimedOut,
	}
	for _, status := range valid {
		require.True(t,
			status.
				IsValid())
	}
	for _, status := range []PipelineRunStatus{"not-valid", "pending", "compensating", "compensated", "compensation_failed"} {
		require.False(t, status.IsValid(), status)
	}
}

func TestValidatePipelineTransition_ErrorTypes(t *testing.T) {
	t.Parallel()
	t.Run("transition_error_from_terminal", func(t *testing.T) {
		t.Parallel()
		err := ValidatePipelineTransition(WfStatusCompleted, WfStatusRunning)
		var te *InvalidTransitionError
		require.ErrorAs(t,
			err, &te,
		)
		require.False(t,
			te.From != string(WfStatusCompleted) || te.To != string(WfStatusRunning))
	})

	t.Run("unknown_status_error", func(t *testing.T) {
		t.Parallel()
		err := ValidatePipelineTransition(PipelineRunStatus("bogus"), WfStatusRunning)
		var ue *UnknownValueError
		require.ErrorAs(t,
			err, &ue,
		)
		require.Equal(t,
			"pipeline_run_status", ue.Subject)
	})

	t.Run("self_transition_running", func(t *testing.T) {
		t.Parallel()
		err := ValidatePipelineTransition(WfStatusRunning, WfStatusRunning)
		var te *InvalidTransitionError
		require.ErrorAs(t,
			err, &te,
		)
	})
}

func BenchmarkValidatePipelineTransition(b *testing.B) {
	for b.Loop() {
		_ = ValidatePipelineTransition(WfStatusRunning, WfStatusCompleted)
	}
}

func TestValidateStepTransition_AllValidTransitions(t *testing.T) {
	t.Parallel()
	for from, toStatuses := range validStepTransitions {
		for _, to := range toStatuses {
			t.Run(fmt.Sprintf("%s->%s", from, to), func(t *testing.T) {
				t.Parallel()
				assert.NoError(
					t, ValidateStepTransition(from, to))
			})
		}
	}
}

func TestValidateStepTransition_InvalidTransitions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		from StepRunStatus
		to   StepRunStatus
	}{
		{"completed_to_running", StepCompleted, StepRunning},
		{"completed_to_pending", StepCompleted, StepPending},
		{"failed_to_running", StepFailed, StepRunning},
		{"failed_to_pending", StepFailed, StepPending},
		{"skipped_to_running", StepSkipped, StepRunning},
		{"skipped_to_pending", StepSkipped, StepPending},
		{"canceled_to_running", StepCanceled, StepRunning},
		{"canceled_to_pending", StepCanceled, StepPending},
		{"pending_to_failed", StepPending, StepFailed},
		{"running_to_running", StepRunning, StepRunning},
		{"running_to_pending", StepRunning, StepPending},
		{"running_to_waiting", StepRunning, StepWaiting},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateStepTransition(tc.from, tc.to)
			require.Error(t,
				err)
		})
	}
}

func TestValidateStepTransition_UnknownStatus(t *testing.T) {
	t.Parallel()
	err := ValidateStepTransition(StepRunStatus("unknown"), StepRunning)
	require.Error(t,
		err)

	var unknownErr *UnknownValueError
	require.ErrorAs(t,
		err, &unknownErr)
}

func TestValidateStepTransition_TerminalHaveNoTransitions(t *testing.T) {
	t.Parallel()
	terminalStatuses := []StepRunStatus{StepCompleted, StepFailed, StepSkipped, StepCanceled}
	for _, status := range terminalStatuses {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()
			transitions, ok := validStepTransitions[status]
			assert.True(t,
				ok)
			assert.Empty(t, transitions)
		})
	}
}

func TestAllStepStatusesCovered(t *testing.T) {
	t.Parallel()
	allStatuses := []StepRunStatus{
		StepPending,
		StepWaiting,
		StepRunning,
		StepCompleted,
		StepFailed,
		StepSkipped,
		StepCanceled,
	}

	for _, status := range allStatuses {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()
			assert.Contains(t, validStepTransitions, status)
		})
	}
	require.Len(t,
		validStepTransitions,

		len(allStatuses))
}

func TestValidateStepTransition_ErrorTypes(t *testing.T) {
	t.Parallel()
	t.Run("transition_error_from_terminal", func(t *testing.T) {
		t.Parallel()
		err := ValidateStepTransition(StepCompleted, StepRunning)
		var te *InvalidTransitionError
		require.ErrorAs(t,
			err, &te,
		)
		require.False(t,
			te.From != string(StepCompleted) || te.To != string(StepRunning))
	})

	t.Run("unknown_status_error", func(t *testing.T) {
		t.Parallel()
		err := ValidateStepTransition(StepRunStatus("bogus"), StepRunning)
		var ue *UnknownValueError
		require.ErrorAs(t,
			err, &ue,
		)
		require.Equal(t,
			"step_run_status", ue.Subject)
	})

	t.Run("self_transition_running", func(t *testing.T) {
		t.Parallel()
		err := ValidateStepTransition(StepRunning, StepRunning)
		var te *InvalidTransitionError
		require.ErrorAs(t,
			err, &te,
		)
	})
}

func BenchmarkValidateStepTransition(b *testing.B) {
	for b.Loop() {
		_ = ValidateStepTransition(StepPending, StepRunning)
	}
}

func TestStepRunStatusIsTerminal_AllStatuses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		status   StepRunStatus
		expected bool
	}{
		{StepPending, false},
		{StepWaiting, false},
		{StepRunning, false},
		{StepCompleted, true},
		{StepFailed, true},
		{StepSkipped, true},
		{StepCanceled, true},
	}

	for _, tc := range tests {
		t.Run(string(tc.status), func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.expected, tc.status.IsTerminal())
		})
	}
}
