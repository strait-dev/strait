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

// An event_emit_key step wakes a wait only when the wait sits in the
// environment of the workflow that emits. A workflow has no environment of its
// own: it sits in the environment of the jobs it can run, and a workflow whose
// jobs span environments sits in none, so it wakes nothing.
func TestEmitEventIfConfigured_Environment(t *testing.T) {
	t.Parallel()

	const (
		envA = "00000000-0000-0000-0000-00000000000a"
		envB = "00000000-0000-0000-0000-00000000000b"
	)
	emitter := &domain.WorkflowRun{ID: "wr-emit", WorkflowID: "wf-emit", WorkflowVersion: 3, ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}
	waiter := &domain.WorkflowRun{ID: "wr-wait", WorkflowID: "wf-wait", WorkflowVersion: 2, ProjectID: "proj-1"}

	tests := []struct {
		name string
		// workflowEnvs is what the store lists for each workflow's jobs.
		workflowEnvs map[string][]string
		// runEnv is the environment of the job run that waits.
		runEnv      string
		trigger     domain.EventTrigger
		lookupError map[string]error
		wantWoken   bool
	}{
		{
			name:         "a workflow wait in the emitter's environment is woken",
			workflowEnvs: map[string][]string{"wf-emit": {envA}, "wf-wait": {envA}},
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: waiter.ID},
			wantWoken:    true,
		},
		{
			name:         "a workflow wait in another environment is left waiting",
			workflowEnvs: map[string][]string{"wf-emit": {envA}, "wf-wait": {envB}},
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: waiter.ID},
		},
		{
			name:         "a job run wait in the emitter's environment is woken",
			workflowEnvs: map[string][]string{"wf-emit": {envA}},
			runEnv:       envA,
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceJobRun, JobRunID: "run-wait"},
			wantWoken:    true,
		},
		{
			name:         "a job run wait in another environment is left waiting",
			workflowEnvs: map[string][]string{"wf-emit": {envA}},
			runEnv:       envB,
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceJobRun, JobRunID: "run-wait"},
		},
		{
			name:         "a job run wait of a project level job is left waiting by an environment emitter",
			workflowEnvs: map[string][]string{"wf-emit": {envA}},
			runEnv:       "",
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceJobRun, JobRunID: "run-wait"},
		},
		{
			name:         "a project level emitter does not wake a wait in an environment",
			workflowEnvs: map[string][]string{"wf-emit": {""}, "wf-wait": {envA}},
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: waiter.ID},
		},
		{
			name:         "a project level emitter wakes a project level wait",
			workflowEnvs: map[string][]string{"wf-emit": {""}, "wf-wait": {""}},
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: waiter.ID},
			wantWoken:    true,
		},
		{
			name:         "a workflow with no job sits at the project level",
			workflowEnvs: map[string][]string{},
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: waiter.ID},
			wantWoken:    true,
		},
		{
			name:         "an emitter whose jobs span environments wakes nothing",
			workflowEnvs: map[string][]string{"wf-emit": {envA, envB}, "wf-wait": {envA}},
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: waiter.ID},
		},
		{
			name:         "a wait whose jobs span environments is woken by nothing",
			workflowEnvs: map[string][]string{"wf-emit": {envA}, "wf-wait": {envA, envB}},
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: waiter.ID},
		},
		{
			name:         "a trigger bound to a different environment than its job run is left waiting",
			workflowEnvs: map[string][]string{"wf-emit": {envA}},
			runEnv:       envA,
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceJobRun, JobRunID: "run-wait", EnvironmentID: envB},
		},
		{
			name:         "a failed environment lookup of the emitter wakes nothing",
			workflowEnvs: map[string][]string{"wf-wait": {envA}},
			lookupError:  map[string]error{"wf-emit": errors.New("db down")},
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: waiter.ID},
		},
		{
			name:         "a failed environment lookup of the wait wakes nothing",
			workflowEnvs: map[string][]string{"wf-emit": {envA}},
			lookupError:  map[string]error{"wf-wait": errors.New("db down")},
			trigger:      domain.EventTrigger{SourceType: domain.EventSourceWorkflowStep, WorkflowRunID: waiter.ID},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			trigger := tt.trigger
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
				getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
					if id == waiter.ID {
						return waiter, nil
					}
					return nil, store.ErrWorkflowRunNotFound
				},
				listWorkflowEnvironmentIDsFn: func(_ context.Context, scope store.ProjectScope, workflowID string, _ int) ([]string, error) {
					assert.NotNil(t, scope)
					if err := tt.lookupError[workflowID]; err != nil {
						return nil, err
					}
					return tt.workflowEnvs[workflowID], nil
				},
				getRunEnvironmentIDFn: func(_ context.Context, _ store.ProjectScope, _ string) (string, error) {
					return tt.runEnv, nil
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
				if tt.trigger.SourceType == domain.EventSourceJobRun {
					require.Equal(t, "run-wait", requeued, "the job run must be queued again")
				}
				return
			}
			require.Empty(t, received, "a wait outside the emitter's environment must stay waiting")
			require.Empty(t, requeued)
		})
	}
}
