package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

type mockPipelineLookup struct {
	mu        sync.Mutex
	pipelines map[string]*domain.Pipeline
}

func (m *mockPipelineLookup) GetPipelineBySlug(_ context.Context, projectID, slug string) (*domain.Pipeline, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := projectID + "/" + slug
	if wf, ok := m.pipelines[key]; ok {
		return wf, nil
	}
	return nil, fmt.Errorf("pipeline %q not found in project %q", slug, projectID)
}

type triggerCall struct {
	pipelineID  string
	projectID   string
	payload     json.RawMessage
	triggeredBy string
	extraTags   map[string]string
}

type mockPipelineTriggerer struct {
	mu    sync.Mutex
	calls []triggerCall
	err   error
}

func (m *mockPipelineTriggerer) TriggerPipeline(_ context.Context, pipelineID, projectID string, payload json.RawMessage, triggeredBy string, _ []domain.StepOverride, extraTags map[string]string) (*domain.PipelineRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, triggerCall{
		pipelineID:  pipelineID,
		projectID:   projectID,
		payload:     payload,
		triggeredBy: triggeredBy,
		extraTags:   extraTags,
	})
	if m.err != nil {
		return nil, m.err
	}
	return &domain.PipelineRun{ID: "wfr-test-1"}, nil
}

func TestOnCompleteTrigger_HappyPath(t *testing.T) {
	t.Parallel()
	lookup := &mockPipelineLookup{
		pipelines: map[string]*domain.Pipeline{
			"proj-1/deploy": {ID: "wf-deploy-1"},
		},
	}
	trigger := &mockPipelineTriggerer{}
	oct := NewOnCompleteTrigger(lookup, trigger, nil, nil, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                        "job-1",
		ProjectID:                 "proj-1",
		OnCompleteTriggerPipeline: "deploy",
	}
	result := json.RawMessage(`{"output":"done"}`)

	oct.MaybeTrigger(context.Background(), run, job, result)

	trigger.mu.Lock()
	defer trigger.mu.Unlock()
	require.Len(t, trigger.
		calls, 1)

	call := trigger.calls[0]
	assert.Equal(t,
		"wf-deploy-1", call.
			pipelineID,
	)
	assert.Equal(t,
		domain.TriggerJobCompletion,

		call.
			triggeredBy,
	)
	assert.Equal(t,
		"job-1", call.extraTags["source_job_id"])
	assert.Equal(t,
		"run-1", call.extraTags["source_run_id"])
}

func TestOnCompleteTrigger_NoPipelineConfigured(t *testing.T) {
	t.Parallel()
	trigger := &mockPipelineTriggerer{}
	oct := NewOnCompleteTrigger(nil, trigger, nil, nil, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{ID: "job-1", ProjectID: "proj-1"}

	oct.MaybeTrigger(context.Background(), run, job, nil)

	trigger.mu.Lock()
	defer trigger.mu.Unlock()
	require.Empty(t, trigger.
		calls)
}

//nolint:paralleltest,tparallel // the parent asserts after the subtests, so each must have finished
func TestOnCompleteTrigger_NonCompletedStatus(t *testing.T) {
	t.Parallel()
	trigger := &mockPipelineTriggerer{}
	oct := NewOnCompleteTrigger(&mockPipelineLookup{
		pipelines: map[string]*domain.Pipeline{
			"proj-1/deploy": {ID: "wf-1"},
		},
	}, trigger, nil, nil, nil)

	// Failed runs should NOT trigger.
	for _, status := range []domain.RunStateName{
		domain.RunStateFailed,
		domain.RunStateTimedOut,
		domain.RunStateCanceled,
		domain.RunStateDeadLetter,
	} {
		t.Run(string(status), func(_ *testing.T) {
			run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: status}
			job := &domain.Job{
				ID:                        "job-1",
				ProjectID:                 "proj-1",
				OnCompleteTriggerPipeline: "deploy",
			}

			oct.MaybeTrigger(context.Background(), run, job, nil)
		})
	}

	trigger.mu.Lock()
	defer trigger.mu.Unlock()
	require.Empty(t, trigger.
		calls)
}

func TestOnCompleteTrigger_PipelineNotFound(t *testing.T) {
	t.Parallel()
	lookup := &mockPipelineLookup{pipelines: map[string]*domain.Pipeline{}}
	trigger := &mockPipelineTriggerer{}
	oct := NewOnCompleteTrigger(lookup, trigger, nil, nil, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                        "job-1",
		ProjectID:                 "proj-1",
		OnCompleteTriggerPipeline: "nonexistent",
	}

	// Should not panic, should not trigger.
	oct.MaybeTrigger(context.Background(), run, job, nil)

	trigger.mu.Lock()
	defer trigger.mu.Unlock()
	require.Empty(t, trigger.
		calls)
}

func TestOnCompleteTrigger_TriggerError(t *testing.T) {
	t.Parallel()
	lookup := &mockPipelineLookup{
		pipelines: map[string]*domain.Pipeline{
			"proj-1/deploy": {ID: "wf-1"},
		},
	}
	trigger := &mockPipelineTriggerer{err: errors.New("trigger failed")}
	oct := NewOnCompleteTrigger(lookup, trigger, nil, nil, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                        "job-1",
		ProjectID:                 "proj-1",
		OnCompleteTriggerPipeline: "deploy",
	}

	// Should not panic even if trigger fails.
	oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))

	trigger.mu.Lock()
	defer trigger.mu.Unlock()
	require.Len(t, trigger.
		calls, 1)
}

func TestOnCompleteTrigger_PayloadMapping(t *testing.T) {
	t.Parallel()
	lookup := &mockPipelineLookup{
		pipelines: map[string]*domain.Pipeline{
			"proj-1/deploy": {ID: "wf-1"},
		},
	}
	trigger := &mockPipelineTriggerer{}
	oct := NewOnCompleteTrigger(lookup, trigger, nil, nil, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                        "job-1",
		ProjectID:                 "proj-1",
		OnCompleteTriggerPipeline: "deploy",
		OnCompletePayloadMapping:  json.RawMessage(`{"user_id":"user.id","name":"user.name"}`),
	}
	result := json.RawMessage(`{"user":{"id":"u-123","name":"Alice"},"extra":"ignored"}`)

	oct.MaybeTrigger(context.Background(), run, job, result)

	trigger.mu.Lock()
	defer trigger.mu.Unlock()
	require.Len(t, trigger.
		calls, 1)

	var mapped map[string]any
	require.NoError(
		t, json.Unmarshal(trigger.
			calls[0].payload,

			&mapped))
	assert.Equal(t,
		"u-123", mapped["user_id"])
	assert.Equal(t,
		"Alice", mapped["name"])

	if _, ok := mapped["extra"]; ok {
		assert.Fail(t,

			"mapped payload should not contain 'extra'")
	}
}

func TestExtractPath(t *testing.T) {
	t.Parallel()
	data := map[string]any{
		"user": map[string]any{
			"id":   "u-123",
			"name": "Alice",
			"address": map[string]any{
				"city": "NYC",
			},
		},
		"status": "active",
	}

	tests := []struct {
		path     string
		expected any
	}{
		{"status", "active"},
		{"user.id", "u-123"},
		{"user.name", "Alice"},
		{"user.address.city", "NYC"},
		{"nonexistent", nil},
		{"user.nonexistent", nil},
		{"user.address.nonexistent", nil},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			t.Parallel()
			got := extractPath(data, tt.path)
			assert.Equal(t,
				tt.expected, got)
		})
	}
}

func TestApplyPayloadMapping_EmptyInputs(t *testing.T) {
	t.Parallel()

	// Empty result returns as-is.
	result, err := applyPayloadMapping(nil, json.RawMessage(`{"a":"b"}`))
	require.NoError(
		t, err)
	assert.Nil(t, result)

	// Empty mapping returns result as-is.
	input := json.RawMessage(`{"key":"val"}`)
	result, err = applyPayloadMapping(input, nil)
	require.NoError(
		t, err)
	assert.Equal(t,
		string(input), string(result))
}

func TestApplyPayloadMapping_NonObjectResult(t *testing.T) {
	t.Parallel()
	// Non-object result (array) should return as-is.
	input := json.RawMessage(`[1,2,3]`)
	result, err := applyPayloadMapping(input, json.RawMessage(`{"a":"0"}`))
	require.NoError(
		t, err)
	assert.Equal(t,
		string(input), string(result))
}

func TestOnCompleteTrigger_NilLookupAndTriggerer(t *testing.T) {
	t.Parallel()
	oct := NewOnCompleteTrigger(nil, nil, nil, nil, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                        "job-1",
		ProjectID:                 "proj-1",
		OnCompleteTriggerPipeline: "deploy",
	}

	// Should not panic.
	oct.MaybeTrigger(context.Background(), run, job, nil)
}
