package rest

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestValidatePipelineSteps_MaxStepLimit(t *testing.T) {
	t.Parallel()

	steps := make([]pipelineStepRequest, 1001)
	for i := range steps {
		steps[i] = pipelineStepRequest{StepRef: "s", JobID: "job-1"}
	}

	err := strictURLServer().validatePipelineSteps(t.Context(), steps)
	require.Error(t, err)
}

func TestValidatePipelineSteps_StepLimit(t *testing.T) {
	t.Parallel()

	build := func(n int) []pipelineStepRequest {
		steps := make([]pipelineStepRequest, n)
		for i := range steps {
			steps[i] = pipelineStepRequest{StepRef: fmt.Sprintf("s%d", i), JobID: "job-1"}
		}
		return steps
	}

	t.Run("PIPE-015 exactly the limit is accepted", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, strictURLServer().validatePipelineSteps(t.Context(), build(maxPipelineSteps)))
	})

	t.Run("PIPE-015 one over the limit is rejected and names the limit", func(t *testing.T) {
		t.Parallel()
		err := strictURLServer().validatePipelineSteps(t.Context(), build(maxPipelineSteps+1))
		require.ErrorContains(t, err, fmt.Sprintf("more than %d steps", maxPipelineSteps))
	})
}

func TestValidatePipelineSteps_InvalidResourceClass_PIPE016(t *testing.T) {
	t.Parallel()

	steps := []pipelineStepRequest{{
		StepRef:       "s1",
		JobID:         "job-1",
		ResourceClass: "xlarge",
	}}

	err := strictURLServer().validatePipelineSteps(t.Context(), steps)
	require.Error(t, err)
}

func TestValidatePipelineSteps_RejectsUnknownStepType_PIPE004(t *testing.T) {
	t.Parallel()

	steps := []pipelineStepRequest{{
		StepRef:  "s1",
		StepType: "approval_bypass",
		JobID:    "job-1",
	}}

	err := strictURLServer().validatePipelineSteps(t.Context(), steps)
	require.Error(t, err)
	require.Contains(
		t, err.Error(), "invalid step_type")
}

func TestValidatePipelineSteps_RejectsOversizedSleepDuration_PIPE017(t *testing.T) {
	t.Parallel()

	steps := []pipelineStepRequest{{
		StepRef:           "sleep-too-long",
		StepType:          domain.PipelineStepTypeSleep,
		SleepDurationSecs: domain.MaxSleepDurationSecs + 1,
	}}

	err := strictURLServer().validatePipelineSteps(t.Context(), steps)
	require.Error(t, err)
	require.Contains(
		t, err.Error(), "sleep_duration_secs must be <=")
}

func TestValidatePipelineSteps_AllowsMaxSleepDuration(t *testing.T) {
	t.Parallel()

	steps := []pipelineStepRequest{{
		StepRef:           "sleep-max",
		StepType:          domain.PipelineStepTypeSleep,
		SleepDurationSecs: domain.MaxSleepDurationSecs,
	}}
	require.NoError(t, strictURLServer().validatePipelineSteps(t.Context(), steps))
}

func TestValidatePipelineSteps_RejectsInvalidEventNotifyURL_PIPE018(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		notifyURL string
		want      string
	}{
		{
			name:      "localhost",
			notifyURL: "http://localhost/hook",
			want:      "event_notify_url",
		},
		{
			name:      "private ip",
			notifyURL: "http://192.168.1.10/hook",
			want:      "event_notify_url",
		},
		{
			name:      "non http scheme",
			notifyURL: "file:///etc/passwd",
			want:      "event_notify_url",
		},
		{
			name:      "disallowed port",
			notifyURL: "https://example.com:4444/hook",
			want:      "port 4444 is not allowed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			steps := []pipelineStepRequest{{
				StepRef:        "wait",
				StepType:       domain.PipelineStepTypeWaitForEvent,
				EventKey:       "external.signal",
				EventNotifyURL: tt.notifyURL,
			}}

			err := strictURLServer().validatePipelineSteps(t.Context(), steps)
			require.Error(t, err)
			require.Contains(
				t, err.Error(), tt.want,
			)
		})
	}
}

func TestValidatePipelineSteps_AllowsValidEventNotifyURL(t *testing.T) {
	t.Parallel()

	steps := []pipelineStepRequest{{
		StepRef:        "wait",
		StepType:       domain.PipelineStepTypeWaitForEvent,
		EventKey:       "external.signal",
		EventNotifyURL: "https://example.com:443/hook",
	}}
	require.NoError(t, strictURLServer().validatePipelineSteps(t.Context(), steps))
}

func TestValidatePipelineStepAcyclic_DuplicateDependencyIsNotCycle_PIPE012(t *testing.T) {
	t.Parallel()

	steps := []pipelineStepRequest{
		{StepRef: "a", JobID: "job-a"},
		{StepRef: "b", JobID: "job-b", DependsOn: []string{"a", "a"}},
	}
	require.NoError(t, strictURLServer().validatePipelineSteps(t.Context(), steps))
}
