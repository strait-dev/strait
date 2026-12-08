package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An event_emit_key step wakes a wait only when the wait is recorded in the
// environment of the workflow that emits. A workflow has no environment of its
// own: it sits in the environment of the jobs it can run, and a workflow whose
// jobs span environments, or that runs no job, sits in none. A wait recorded in
// none is woken only by a step in none.
func TestEmitEventIfConfigured_Environment(t *testing.T) {
	t.Parallel()

	const (
		envA = "00000000-0000-0000-0000-00000000000a"
		envB = "00000000-0000-0000-0000-00000000000b"
	)
	emitter := &domain.WorkflowRun{ID: "wr-emit", WorkflowID: "wf-emit", WorkflowVersion: 3, ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}

	tests := []struct {
		name string
		// emitterEnvs is what the store lists for the jobs of the emitting workflow.
		emitterEnvs []string
		// lookupError fails the environment lookup of the emitting workflow.
		lookupError error
		// source and waitEnv describe the wait: where it waits and the
		// environment recorded on it.
		source    string
		waitEnv   string
		wantWoken bool
	}{
		{
			name:        "a workflow wait in the emitter's environment is woken",
			emitterEnvs: []string{envA},
			source:      domain.EventSourceWorkflowStep,
			waitEnv:     envA,
			wantWoken:   true,
		},
		{
			name:        "a workflow wait recorded in another environment is left waiting",
			emitterEnvs: []string{envA},
			source:      domain.EventSourceWorkflowStep,
			waitEnv:     envB,
		},
		{
			name:        "a job run wait in the emitter's environment is woken",
			emitterEnvs: []string{envA},
			source:      domain.EventSourceJobRun,
			waitEnv:     envA,
			wantWoken:   true,
		},
		{
			name:        "a job run wait recorded in another environment is left waiting",
			emitterEnvs: []string{envA},
			source:      domain.EventSourceJobRun,
			waitEnv:     envB,
		},
		{
			name:        "a wait in no environment is left waiting by an environment emitter",
			emitterEnvs: []string{envA},
			source:      domain.EventSourceJobRun,
		},
		{
			name:        "a step in no environment does not wake a wait in an environment",
			emitterEnvs: []string{""},
			source:      domain.EventSourceWorkflowStep,
			waitEnv:     envA,
		},
		{
			name:        "a step in no environment wakes a wait in no environment",
			emitterEnvs: []string{""},
			source:      domain.EventSourceWorkflowStep,
			wantWoken:   true,
		},
		{
			name:        "a workflow with no job wakes a wait in no environment",
			emitterEnvs: nil,
			source:      domain.EventSourceWorkflowStep,
			wantWoken:   true,
		},
		{
			name:        "a workflow with no job does not wake a wait in an environment",
			emitterEnvs: nil,
			source:      domain.EventSourceWorkflowStep,
			waitEnv:     envA,
		},
		{
			name:        "a workflow whose jobs span environments does not wake a wait in an environment",
			emitterEnvs: []string{envA, envB},
			source:      domain.EventSourceWorkflowStep,
			waitEnv:     envA,
		},
		{
			name:        "a workflow whose jobs span environments wakes a wait in no environment",
			emitterEnvs: []string{envA, envB},
			source:      domain.EventSourceWorkflowStep,
			wantWoken:   true,
		},
		{
			name:        "a failed environment lookup of the emitter wakes nothing",
			lookupError: errors.New("db down"),
			source:      domain.EventSourceWorkflowStep,
			wantWoken:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			trigger := domain.EventTrigger{SourceType: tt.source, EnvironmentID: tt.waitEnv}
			switch tt.source {
			case domain.EventSourceJobRun:
				trigger.JobRunID = "run-wait"
			default:
				trigger.WorkflowRunID = "wr-wait"
			}
			trigger.ID = "evt-1"
			trigger.EventKey = "emit:key"
			trigger.ProjectID = "proj-1"
			trigger.Status = domain.EventTriggerStatusWaiting

			var received string
			var requeued string
			ms := &mockCallbackStore{
				getEventTriggerByEventKeyProjectFn: func(_ context.Context, _, _ string) (*domain.EventTrigger, error) {
					found := trigger
					return &found, nil
				},
				listWorkflowEnvironmentIDsFn: func(_ context.Context, scope store.ProjectScope, workflowID string, _ int) ([]string, error) {
					assert.NotNil(t, scope)
					assert.Equal(t, "wf-emit", workflowID, "only the emitter's environment is read")
					if tt.lookupError != nil {
						return nil, tt.lookupError
					}
					return tt.emitterEnvs, nil
				},
				updateEventTriggerStatusFn: func(_ context.Context, id, status string, _ json.RawMessage, _ *time.Time, _ string) error {
					if status == domain.EventTriggerStatusReceived {
						received = id
					}
					return nil
				},
				updateRunStatusFn: func(_ context.Context, id string, _, _ domain.RunStateName, _ map[string]any) error {
					requeued = id
					return nil
				},
			}
			cb := newTestCallback(ms)

			cb.emitEventIfConfigured(context.Background(),
				&domain.WorkflowStepRun{ID: "sr-1", Output: json.RawMessage(`{"ok":true}`)},
				&domain.WorkflowStep{StepRef: "emit", EventEmitKey: "emit:key"},
				emitter,
			)

			if tt.wantWoken {
				require.Equal(t, "evt-1", received, "the wait must be received")
				if tt.source == domain.EventSourceJobRun {
					require.Equal(t, "run-wait", requeued, "the job run must be queued again")
				}
				return
			}
			require.Empty(t, received, "a wait outside the emitter's environment must stay waiting")
			require.Empty(t, requeued)
		})
	}
}
