package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// Mock helpers for job chaining.

type mockJobLookup struct {
	mu   sync.Mutex
	jobs map[string]*domain.Job
}

func (m *mockJobLookup) GetJobBySlug(_ context.Context, scope store.TenantScope, slug string) (*domain.Job, error) {
	projectID := scope.ProjectID()
	m.mu.Lock()
	defer m.mu.Unlock()
	key := projectID + "/" + slug
	if j, ok := m.jobs[key]; ok {
		return j, nil
	}
	return nil, fmt.Errorf("job %q not found in project %q", slug, projectID)
}

type enqueueCall struct {
	run *domain.JobRun
}

type mockJobEnqueuer struct {
	mu    sync.Mutex
	calls []enqueueCall
	err   error
}

func (m *mockJobEnqueuer) Enqueue(_ context.Context, run *domain.JobRun) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, enqueueCall{run: run})
	return m.err
}

// boundedJobLookup also knows the settings of the project.
type boundedJobLookup struct {
	*mockJobLookup

	maxDepth int
	err      error
}

func (b boundedJobLookup) GetProjectSettings(context.Context, store.ProjectScope) (domain.ProjectSettings, error) {
	return domain.ProjectSettings{MaxLineageDepth: b.maxDepth}, b.err
}

func TestOnComplete_ChainDepthFollowsTheProjectSetting(t *testing.T) {
	t.Parallel()
	projectID := "0197a1b2-0000-7000-8000-000000000001"
	tests := []struct {
		name     string
		lookup   func(*mockJobLookup) boundedJobLookup
		depth    int
		enqueued int
	}{
		{
			name: "SEC-080 below the project depth the chain goes on", depth: 2, enqueued: 1,
			lookup: func(m *mockJobLookup) boundedJobLookup { return boundedJobLookup{mockJobLookup: m, maxDepth: 3} },
		},
		{
			name: "SEC-080 at the project depth the chain stops", depth: 3,
			lookup: func(m *mockJobLookup) boundedJobLookup { return boundedJobLookup{mockJobLookup: m, maxDepth: 3} },
		},
		{
			name: "SEC-080 unreadable settings chain nothing",
			lookup: func(m *mockJobLookup) boundedJobLookup {
				return boundedJobLookup{mockJobLookup: m, maxDepth: 3, err: errors.New("down")}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			jobs := &mockJobLookup{jobs: map[string]*domain.Job{projectID + "/process": {ID: "job-process-1"}}}
			enqueuer := &mockJobEnqueuer{}
			oct := NewOnCompleteTrigger(nil, nil, tc.lookup(jobs), enqueuer, nil)
			run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted, LineageDepth: tc.depth}
			job := &domain.Job{ID: "job-1", ProjectID: projectID, OnCompleteTriggerJob: "process"}

			oct.MaybeTrigger(context.Background(), run, job, nil)

			assert.Len(t, enqueuer.calls, tc.enqueued)
		})
	}
}

// Unit tests for on_complete job triggers.

func TestOnComplete_TriggersDownstreamJob(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/process": {ID: "job-process-1"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                   "job-1",
		ProjectID:            "proj-1",
		OnCompleteTriggerJob: "process",
	}
	result := json.RawMessage(`{"output":"done"}`)

	oct.MaybeTrigger(context.Background(), run, job, result)

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)

	call := enqueuer.calls[0]
	assert.Equal(t,
		"job-process-1",
		call.run.
			JobID)
	assert.Equal(t,
		domain.TriggerJobChain,

		call.run.TriggeredBy,
	)
	assert.Equal(t,
		"run-1", call.run.
			ParentRunID,
	)
	assert.Equal(t,
		string(result), string(call.
			run.Payload,
		))
}

func TestOnComplete_TriggersDownstreamWorkflow(t *testing.T) {
	t.Parallel()
	lookup := &mockWorkflowLookup{
		workflows: map[string]*domain.Workflow{
			"proj-1/deploy": {ID: "wf-deploy-1"},
		},
	}
	trigger := &mockWorkflowTriggerer{}
	oct := NewOnCompleteTrigger(lookup, trigger, nil, nil, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                        "job-1",
		ProjectID:                 "proj-1",
		OnCompleteTriggerWorkflow: "deploy",
	}
	result := json.RawMessage(`{"output":"done"}`)

	oct.MaybeTrigger(context.Background(), run, job, result)

	trigger.mu.Lock()
	defer trigger.mu.Unlock()
	require.Len(t, trigger.
		calls, 1)
}

func TestOnComplete_TriggersBothJobAndWorkflow(t *testing.T) {
	t.Parallel()
	wfLookup := &mockWorkflowLookup{
		workflows: map[string]*domain.Workflow{
			"proj-1/deploy": {ID: "wf-1"},
		},
	}
	wfTrigger := &mockWorkflowTriggerer{}
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/process": {ID: "job-2"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(wfLookup, wfTrigger, jobLookup, enqueuer, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                        "job-1",
		ProjectID:                 "proj-1",
		OnCompleteTriggerWorkflow: "deploy",
		OnCompleteTriggerJob:      "process",
	}

	oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))

	wfTrigger.mu.Lock()
	assert.Len(t, wfTrigger.
		calls, 1)

	wfTrigger.mu.Unlock()

	enqueuer.mu.Lock()
	assert.Len(t, enqueuer.
		calls, 1)

	enqueuer.mu.Unlock()
}

func TestOnComplete_PassesOutputAsPayload(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	result := json.RawMessage(`{"user":{"id":"u-123"},"count":42}`)
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                   "job-1",
		ProjectID:            "proj-1",
		OnCompleteTriggerJob: "next",
	}

	oct.MaybeTrigger(context.Background(), run, job, result)

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)
	assert.Equal(t,
		string(result), string(enqueuer.
			calls[0].run.
			Payload))
}

func TestOnComplete_PayloadMappingForJob(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	result := json.RawMessage(`{"user":{"id":"u-123","name":"Alice"},"extra":"ignored"}`)
	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                       "job-1",
		ProjectID:                "proj-1",
		OnCompleteTriggerJob:     "next",
		OnCompletePayloadMapping: json.RawMessage(`{"user_id":"user.id","name":"user.name"}`),
	}

	oct.MaybeTrigger(context.Background(), run, job, result)

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)

	var mapped map[string]any
	require.NoError(
		t, json.Unmarshal(enqueuer.
			calls[0].
			run.Payload,
			&mapped,
		))
	assert.Equal(t,
		"u-123", mapped["user_id"])
	assert.Equal(t,
		"Alice", mapped["name"])

	if _, ok := mapped["extra"]; ok {
		assert.Fail(t,

			"extra should not be present after mapping")
	}
}

func TestOnComplete_NoTriggerConfigured(t *testing.T) {
	t.Parallel()
	enqueuer := &mockJobEnqueuer{}
	trigger := &mockWorkflowTriggerer{}
	oct := NewOnCompleteTrigger(nil, trigger, nil, enqueuer, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{ID: "job-1", ProjectID: "proj-1"}

	oct.MaybeTrigger(context.Background(), run, job, nil)

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Empty(t, enqueuer.
		calls)

	trigger.mu.Lock()
	defer trigger.mu.Unlock()
	require.Empty(t, trigger.
		calls)
}

func TestOnComplete_JobNotFound(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{jobs: map[string]*domain.Job{}}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                   "job-1",
		ProjectID:            "proj-1",
		OnCompleteTriggerJob: "nonexistent",
	}

	oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Empty(t, enqueuer.
		calls)
}

// Unit tests for on_failure triggers.

func TestOnFailure_TriggersOnDeadLetter(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/error-handler": {ID: "job-error-1"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{
		ProjectID:     testProjectID,
		ID:            "run-1",
		Status:        domain.RunStateDeadLetter,
		FailureReason: domain.FailureReasonJobError,
		Attempt:       3,
		Payload:       json.RawMessage(`{"order_id":"123"}`),
	}
	job := &domain.Job{
		ID:                  "job-1",
		ProjectID:           "proj-1",
		OnFailureTriggerJob: "error-handler",
	}

	oct.MaybeTriggerOnFailure(context.Background(), run, job, "connection refused")

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)

	call := enqueuer.calls[0]
	assert.Equal(t,
		domain.TriggerJobFailure,

		call.run.
			TriggeredBy,
	)

	var payload map[string]any
	require.NoError(
		t, json.Unmarshal(call.run.
			Payload,
			&payload,
		))
	assert.Equal(t,
		"connection refused",
		payload["error"])
	assert.Equal(t,
		"job-1", payload["source_job_id"])
}

func TestOnFailure_TriggersOnTimedOut(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/timeout-handler": {ID: "job-to-1"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateTimedOut}
	job := &domain.Job{
		ID:                  "job-1",
		ProjectID:           "proj-1",
		OnFailureTriggerJob: "timeout-handler",
	}

	oct.MaybeTriggerOnFailure(context.Background(), run, job, "execution timed out")

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)
}

func TestOnFailure_DoesNotTriggerOnSuccess(t *testing.T) {
	t.Parallel()
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, nil, enqueuer, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                  "job-1",
		ProjectID:           "proj-1",
		OnFailureTriggerJob: "error-handler",
	}

	oct.MaybeTriggerOnFailure(context.Background(), run, job, "")

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Empty(t, enqueuer.
		calls)
}

func TestOnFailure_TriggersWorkflow(t *testing.T) {
	t.Parallel()
	wfLookup := &mockWorkflowLookup{
		workflows: map[string]*domain.Workflow{
			"proj-1/error-flow": {ID: "wf-err-1"},
		},
	}
	wfTrigger := &mockWorkflowTriggerer{}
	oct := NewOnCompleteTrigger(wfLookup, wfTrigger, nil, nil, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "run-1", Status: domain.RunStateDeadLetter}
	job := &domain.Job{
		ID:                       "job-1",
		ProjectID:                "proj-1",
		OnFailureTriggerWorkflow: "error-flow",
	}

	oct.MaybeTriggerOnFailure(context.Background(), run, job, "database error")

	wfTrigger.mu.Lock()
	defer wfTrigger.mu.Unlock()
	require.Len(t, wfTrigger.
		calls, 1,
	)
	assert.Equal(t,
		domain.TriggerJobFailure,

		wfTrigger.
			calls[0].triggeredBy,
	)
}

func TestOnFailure_PassesErrorContext(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/handler": {ID: "job-h"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{
		ProjectID:     testProjectID,
		ID:            "run-1",
		Status:        domain.RunStateDeadLetter,
		FailureReason: domain.FailureReasonJobError,
		Attempt:       2,
		Payload:       json.RawMessage(`{"input":"data"}`),
	}
	job := &domain.Job{
		ID:                  "job-1",
		ProjectID:           "proj-1",
		OnFailureTriggerJob: "handler",
	}

	oct.MaybeTriggerOnFailure(context.Background(), run, job, "segfault")

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)

	var payload map[string]any
	require.NoError(
		t, json.Unmarshal(enqueuer.
			calls[0].
			run.Payload,
			&payload,
		))
	assert.Equal(t,
		"segfault", payload["error"])
	assert.Equal(t,
		"job_error", payload["failure_reason"])
	assert.Equal(t,
		"dead_letter", payload["status"])
	assert.InDelta(t,
		float64(2), payload["attempt"], 1e-9)
}

func TestOnFailure_PayloadMapping(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/handler": {ID: "job-h"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{
		ProjectID: testProjectID,
		ID:        "run-1",
		Status:    domain.RunStateDeadLetter,
	}
	job := &domain.Job{
		ID:                      "job-1",
		ProjectID:               "proj-1",
		OnFailureTriggerJob:     "handler",
		OnFailurePayloadMapping: json.RawMessage(`{"err":"error","run":"source_run_id"}`),
	}

	oct.MaybeTriggerOnFailure(context.Background(), run, job, "boom")

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)

	var payload map[string]any
	require.NoError(
		t, json.Unmarshal(enqueuer.
			calls[0].
			run.Payload,
			&payload,
		))
	assert.Equal(t,
		"boom", payload["err"])
	assert.Equal(t,
		"run-1", payload["run"])
}

// Chain depth enforcement tests.

func TestChainDepth_Enforcement(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{
		ProjectID:    testProjectID,
		ID:           "run-1",
		Status:       domain.RunStateCompleted,
		LineageDepth: domain.DefaultMaxLineageDepth, // at limit
	}
	job := &domain.Job{
		ID:                   "job-1",
		ProjectID:            "proj-1",
		OnCompleteTriggerJob: "next",
	}

	oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Empty(t, enqueuer.
		calls)
}

func TestChainDepth_Propagation(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{
		ProjectID:    testProjectID,
		ID:           "run-1",
		Status:       domain.RunStateCompleted,
		LineageDepth: 5,
	}
	job := &domain.Job{
		ID:                   "job-1",
		ProjectID:            "proj-1",
		OnCompleteTriggerJob: "next",
	}

	oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)
	assert.Equal(t, 6, enqueuer.calls[0].run.
		LineageDepth,
	)
}

func TestChainDepth_StartsAtZero(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{
		ProjectID:    testProjectID,
		ID:           "run-1",
		Status:       domain.RunStateCompleted,
		LineageDepth: 0,
	}
	job := &domain.Job{
		ID:                   "job-1",
		ProjectID:            "proj-1",
		OnCompleteTriggerJob: "next",
	}

	oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)
	assert.Equal(t, 1, enqueuer.calls[0].run.
		LineageDepth,
	)
}

func TestChainDepth_ExactlyAtLimit(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"proj-1/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	// depth = 9 should work (limit is 10)
	run := &domain.JobRun{
		ProjectID:    testProjectID,
		ID:           "run-ok",
		Status:       domain.RunStateCompleted,
		LineageDepth: domain.DefaultMaxLineageDepth - 1,
	}
	job := &domain.Job{
		ID:                   "job-1",
		ProjectID:            "proj-1",
		OnCompleteTriggerJob: "next",
	}

	oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))

	enqueuer.mu.Lock()
	okCalls := len(enqueuer.calls)
	enqueuer.mu.Unlock()
	require.Equal(t, 1, okCalls)

	// depth = 10 should NOT work
	run2 := &domain.JobRun{
		ProjectID:    testProjectID,
		ID:           "run-blocked",
		Status:       domain.RunStateCompleted,
		LineageDepth: domain.DefaultMaxLineageDepth,
	}

	oct.MaybeTrigger(context.Background(), run2, job, json.RawMessage(`{}`))

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)
}

// Fuzz tests for job chaining.

func FuzzPayloadMapping(f *testing.F) {
	f.Add([]byte(`{"a":"b"}`), []byte(`{"out":"a"}`))
	f.Add([]byte(`{"nested":{"deep":{"val":42}}}`), []byte(`{"v":"nested.deep.val"}`))
	f.Add([]byte(`[1,2,3]`), []byte(`{"x":"0"}`))
	f.Add([]byte(`"just a string"`), []byte(`{"x":"key"}`))
	f.Add([]byte(`null`), []byte(`{"x":"key"}`))
	f.Add([]byte(``), []byte(`{"x":"key"}`))
	f.Add([]byte(`{"a":"b"}`), []byte(``))

	f.Fuzz(func(_ *testing.T, result, mapping []byte) {
		// Must never panic.
		_, _ = applyPayloadMapping(json.RawMessage(result), json.RawMessage(mapping))
	})
}

func FuzzChainDepthOverflow(f *testing.F) {
	f.Add(0)
	f.Add(1)
	f.Add(9)
	f.Add(10)
	f.Add(11)
	f.Add(100)
	f.Add(-1)
	f.Add(1<<31 - 1)

	f.Fuzz(func(t *testing.T, depth int) {
		jobLookup := &mockJobLookup{
			jobs: map[string]*domain.Job{
				"p/j": {ID: "target"},
			},
		}
		enqueuer := &mockJobEnqueuer{}
		oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

		run := &domain.JobRun{
			ProjectID:    testProjectID,
			ID:           "r",
			Status:       domain.RunStateCompleted,
			LineageDepth: depth,
		}
		job := &domain.Job{
			ID:                   "j",
			ProjectID:            "p",
			OnCompleteTriggerJob: "j",
		}

		// Must never panic.
		oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))

		enqueuer.mu.Lock()
		defer enqueuer.mu.Unlock()

		if depth >= domain.DefaultMaxLineageDepth {
			assert.Empty(t, enqueuer.
				calls)
		} else if depth >= 0 {
			if len(enqueuer.calls) != 1 {
				assert.Failf(t, "test failure",

					"depth %d < max %d should trigger", depth, domain.DefaultMaxLineageDepth)
			} else if enqueuer.calls[0].run.LineageDepth != depth+1 {
				assert.Failf(t, "test failure",

					"downstream depth = %d, want %d", enqueuer.calls[0].run.LineageDepth, depth+1)
			}
		}
	})
}

// Adversarial tests for job chaining.

func TestChaining_MalformedPayloadMapping(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mapping string
	}{
		{"invalid json", `not valid json`},
		{"empty object", `{}`},
		{"null", `null`},
		{"array", `["a","b"]`},
		{"nested mapping", `{"a":{"b":"c"}}`},
		{"empty string value", `{"a":""}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := json.RawMessage(`{"key":"value"}`)
			_, _ = applyPayloadMapping(result, json.RawMessage(tt.mapping))
			// Must not panic.
		})
	}
}

func TestChaining_SQLInjectionInJobSlug(t *testing.T) {
	t.Parallel()
	maliciousSlugs := []string{
		"'; DROP TABLE jobs; --",
		"job' OR '1'='1",
		"job\x00null",
		"../../../etc/passwd",
		strings.Repeat("a", 10000),
	}

	for _, slug := range maliciousSlugs {
		t.Run(slug[:min(len(slug), 30)], func(t *testing.T) {
			t.Parallel()
			jobLookup := &mockJobLookup{jobs: map[string]*domain.Job{}}
			enqueuer := &mockJobEnqueuer{}
			oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

			run := &domain.JobRun{ProjectID: testProjectID, ID: "r", Status: domain.RunStateCompleted}
			job := &domain.Job{
				ID:                   "j",
				ProjectID:            "p",
				OnCompleteTriggerJob: slug,
			}

			// Must not panic.
			oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))

			enqueuer.mu.Lock()
			defer enqueuer.mu.Unlock()
			assert.Empty(t, enqueuer.
				calls)
		})
	}
}

func TestChaining_5MBOutputPayload(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"p/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	// Build ~5MB payload.
	largeStr := strings.Repeat("x", 5*1024*1024)
	result, err := json.Marshal(map[string]string{"data": largeStr})
	require.NoError(t, err)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "r", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                   "j",
		ProjectID:            "p",
		OnCompleteTriggerJob: "next",
	}

	oct.MaybeTrigger(context.Background(), run, job, result)

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)
	assert.GreaterOrEqual(t, len(enqueuer.
		calls[0].run.
		Payload),
		5*1024*
			1024)
}

func TestChaining_ConcurrentCompletions(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"p/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	var wg conc.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			run := &domain.JobRun{
				ProjectID: testProjectID,
				ID:        fmt.Sprintf("run-%d", i),
				Status:    domain.RunStateCompleted,
			}
			job := &domain.Job{
				ID:                   fmt.Sprintf("job-%d", i),
				ProjectID:            "p",
				OnCompleteTriggerJob: "next",
			}
			oct.MaybeTrigger(context.Background(), run, job, json.RawMessage(`{}`))
		})
	}
	wg.Wait()

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	assert.Len(t, enqueuer.
		calls, 50)
}

func TestChaining_NilOutputWithMapping(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"p/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	run := &domain.JobRun{ProjectID: testProjectID, ID: "r", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                       "j",
		ProjectID:                "p",
		OnCompleteTriggerJob:     "next",
		OnCompletePayloadMapping: json.RawMessage(`{"key":"some.path"}`),
	}

	// nil result with non-nil mapping should not panic.
	oct.MaybeTrigger(context.Background(), run, job, nil)

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)
}

func TestChaining_UnicodeInPayload(t *testing.T) {
	t.Parallel()
	jobLookup := &mockJobLookup{
		jobs: map[string]*domain.Job{
			"p/next": {ID: "job-next"},
		},
	}
	enqueuer := &mockJobEnqueuer{}
	oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

	result := json.RawMessage(`{"name":"Andre\u0301","city":"Sao Paulo"}`)
	run := &domain.JobRun{ProjectID: testProjectID, ID: "r", Status: domain.RunStateCompleted}
	job := &domain.Job{
		ID:                   "j",
		ProjectID:            "p",
		OnCompleteTriggerJob: "next",
	}

	oct.MaybeTrigger(context.Background(), run, job, result)

	enqueuer.mu.Lock()
	defer enqueuer.mu.Unlock()
	require.Len(t, enqueuer.
		calls, 1)
}

func TestOnFailure_AllTerminalFailureStatuses(t *testing.T) {
	t.Parallel()
	terminalFailures := []domain.RunStateName{
		domain.RunStateDeadLetter,
		domain.RunStateTimedOut,
		domain.RunStateDeadLetter,
		domain.RunStateDeadLetter,
	}

	for _, status := range terminalFailures {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()
			jobLookup := &mockJobLookup{
				jobs: map[string]*domain.Job{
					"p/handler": {ID: "job-h"},
				},
			}
			enqueuer := &mockJobEnqueuer{}
			oct := NewOnCompleteTrigger(nil, nil, jobLookup, enqueuer, nil)

			run := &domain.JobRun{ProjectID: testProjectID, ID: "r", Status: status}
			job := &domain.Job{
				ID:                  "j",
				ProjectID:           "p",
				OnFailureTriggerJob: "handler",
			}

			oct.MaybeTriggerOnFailure(context.Background(), run, job, "err")

			enqueuer.mu.Lock()
			defer enqueuer.mu.Unlock()
			assert.Len(t, enqueuer.
				calls, 1)
		})
	}
}

func TestOnFailure_NonTerminalStatusesDoNotTrigger(t *testing.T) {
	t.Parallel()
	nonTerminalStatuses := []domain.RunStateName{
		domain.RunStateQueued,
		domain.RunStateRunning,
		domain.RunStateRunning,
		domain.RunStateCompleted,
		domain.RunStateCanceled,
		domain.RunStateExpired,
		domain.RunStateWaiting,
		domain.RunStatePaused,
	}

	for _, status := range nonTerminalStatuses {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()
			enqueuer := &mockJobEnqueuer{}
			oct := NewOnCompleteTrigger(nil, nil, nil, enqueuer, nil)

			run := &domain.JobRun{ProjectID: testProjectID, ID: "r", Status: status}
			job := &domain.Job{
				ID:                  "j",
				ProjectID:           "p",
				OnFailureTriggerJob: "handler",
			}

			oct.MaybeTriggerOnFailure(context.Background(), run, job, "err")

			enqueuer.mu.Lock()
			defer enqueuer.mu.Unlock()
			assert.Empty(t, enqueuer.
				calls)
		})
	}
}

func TestIsTerminalFailureStatus(t *testing.T) {
	t.Parallel()
	tests := []struct {
		status domain.RunStateName
		want   bool
	}{
		{domain.RunStateDeadLetter, true},
		{domain.RunStateTimedOut, true},
		{domain.RunStateDeadLetter, true},
		{domain.RunStateDeadLetter, true},
		{domain.RunStateCompleted, false},
		{domain.RunStateQueued, false},
		{domain.RunStateCanceled, false},
		{domain.RunStateExpired, false},
	}

	for _, tt := range tests {
		t.Run(string(tt.status), func(t *testing.T) {
			t.Parallel()
			got := isTerminalFailureStatus(tt.status)
			assert.Equal(t,
				tt.want, got)
		})
	}
}
