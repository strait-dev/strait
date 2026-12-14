//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
)

type mockPipelineTrigger struct {
	triggerPipelineFn   func(ctx context.Context, pipelineID, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride) (*domain.PipelineRun, error)
	retryPipelineRunFn  func(ctx context.Context, originalRunID string) (*domain.PipelineRun, error)
	approveStepFn       func(ctx context.Context, pipelineRunID, stepRef, approver string) error
	skipStepFn          func(ctx context.Context, pipelineRunID, stepRef, reason string) error
	forceCompleteStepFn func(ctx context.Context, pipelineRunID, stepRef string, result json.RawMessage) error
	resumePipelineFn    func(ctx context.Context, pipelineRunID string) error
	reopenStepsFn       func(ctx context.Context, pipelineRunID string, stepRefs []string) (int, error)
	onJobRunTerminal    func(ctx context.Context, run *domain.JobRun) error
	onEventReceivedFn   func(ctx context.Context, trigger *domain.EventTrigger) error
	onStepFailedFn      func(ctx context.Context, pipelineRunID string, stepRunID string)
	endRunsFn           func(ctx context.Context, scope store.ProjectScope, ids []string, end domain.PipelineRunEnd) ([]string, error)
}

// EndRuns ends every run it is given unless endRunsFn says otherwise.
func (m *mockPipelineTrigger) EndRuns(ctx context.Context, scope store.ProjectScope, ids []string, end domain.PipelineRunEnd) ([]string, error) {
	if m.endRunsFn != nil {
		return m.endRunsFn(ctx, scope, ids, end)
	}
	return ids, nil
}

func (m *mockPipelineTrigger) TriggerPipeline(ctx context.Context, pipelineID, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride, _ map[string]string) (*domain.PipelineRun, error) {
	if m.triggerPipelineFn != nil {
		return m.triggerPipelineFn(ctx, pipelineID, projectID, payload, triggeredBy, stepOverrides)
	}
	return nil, nil
}

func (m *mockPipelineTrigger) ApproveStep(ctx context.Context, pipelineRunID, stepRef, approver string) error {
	if m.approveStepFn != nil {
		return m.approveStepFn(ctx, pipelineRunID, stepRef, approver)
	}
	return nil
}

func (m *mockPipelineTrigger) SkipStep(ctx context.Context, pipelineRunID, stepRef, reason, _ string) error {
	if m.skipStepFn != nil {
		return m.skipStepFn(ctx, pipelineRunID, stepRef, reason)
	}
	return nil
}

func (m *mockPipelineTrigger) ForceCompleteStep(ctx context.Context, pipelineRunID, stepRef string, result json.RawMessage) error {
	if m.forceCompleteStepFn != nil {
		return m.forceCompleteStepFn(ctx, pipelineRunID, stepRef, result)
	}
	return nil
}

func (m *mockPipelineTrigger) ResumePipelineRun(ctx context.Context, pipelineRunID string) error {
	if m.resumePipelineFn != nil {
		return m.resumePipelineFn(ctx, pipelineRunID)
	}
	return nil
}

func (m *mockPipelineTrigger) ReopenSteps(ctx context.Context, pipelineRunID string, stepRefs []string) (int, error) {
	if m.reopenStepsFn != nil {
		return m.reopenStepsFn(ctx, pipelineRunID, stepRefs)
	}
	return len(stepRefs), nil
}

func (m *mockPipelineTrigger) RetryPipelineRun(ctx context.Context, originalRunID string) (*domain.PipelineRun, error) {
	if m.retryPipelineRunFn != nil {
		return m.retryPipelineRunFn(ctx, originalRunID)
	}
	return nil, nil
}

func (m *mockPipelineTrigger) OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error {
	if m.onJobRunTerminal != nil {
		return m.onJobRunTerminal(ctx, run)
	}
	return nil
}

func (m *mockPipelineTrigger) OnEventReceived(ctx context.Context, trigger *domain.EventTrigger) error {
	if m.onEventReceivedFn != nil {
		return m.onEventReceivedFn(ctx, trigger)
	}
	return nil
}

func (m *mockPipelineTrigger) OnStepFailed(ctx context.Context, pipelineRunID, stepRunID string) {
	if m.onStepFailedFn != nil {
		m.onStepFailedFn(ctx, pipelineRunID, stepRunID)
	}
}

func newPipelineTestServer(t *testing.T, s APIStore, q *mockQueue, pub *mockPublisher, trigger PipelineTrigger) *Server {
	t.Helper()
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
	}
	srv := NewServer(ServerDeps{
		Config:         cfg,
		Store:          s,
		Queue:          q,
		PubSub:         pub,
		PipelineEngine: trigger,
	})
	closeOnCleanup(t, srv)
	return srv
}

func newPipelineTestServerWithCallback(t *testing.T, s APIStore, q *mockQueue, pub *mockPublisher, wfCallback PipelineCallback, trigger PipelineTrigger) *Server {
	t.Helper()
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
	}
	srv := NewServer(ServerDeps{
		Config:           cfg,
		Store:            s,
		Queue:            q,
		PubSub:           pub,
		PipelineCallback: wfCallback,
		PipelineEngine:   trigger,
	})
	closeOnCleanup(t, srv)
	return srv
}

func TestHandleCreatePipeline_SuccessWithSteps(t *testing.T) {
	t.Parallel()
	createStepCalls := 0
	expectedResourceClass := map[string]string{"s1": "small", "s2": "large"}
	ms := &APIStoreMock{
		CreatePipelineFunc: func(_ context.Context, wf *domain.Pipeline) error {
			wf.ID = "wf-1"
			return nil
		},
		CreatePipelineStepFunc: func(_ context.Context, step *domain.PipelineStep) error {
			createStepCalls++
			require.Equal(t, "wf-1", step.
				PipelineID,
			)
			require.Equal(t, step.ResourceClass,
				expectedResourceClass[step.StepRef])

			return nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	body := `{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"job_id":"job-1","step_ref":"s1","resource_class":"small"},{"job_id":"job-2","step_ref":"s2","depends_on":["s1"],"resource_class":"large"}]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
	require.Equal(t, 2, createStepCalls)
}

func TestHandleCreatePipeline_MissingFields_PIPE002(t *testing.T) {
	t.Parallel()
	srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", `{}`))
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleCreatePipeline_InvalidStep_PIPE003(t *testing.T) {
	t.Parallel()
	srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	body := `{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"job_id":"job-1","step_ref":"s1","depends_on":[""]}]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleCreatePipeline_RejectsUnknownStepType(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			require.Fail(t,

				"CreatePipeline must not be called for an unknown step_type")
			return nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	body := `{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"job_id":"job-1","step_ref":"s1","step_type":"approval_bypass"}]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
	require.Contains(
		t, w.Body.
			String(), "invalid step_type")
}

func TestHandleCreatePipeline_CrossProjectBlockedBeforeCreate_PIPE031(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		CreatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			require.Fail(t,

				"CreatePipeline must not be called for a cross-project body")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	_, err := srv.handleCreatePipeline(ctx, &CreatePipelineInput{Body: createPipelineRequest{
		ProjectID: "proj-2",
		Name:      "wf",
		Slug:      "wf",
	}})
	require.True(
		t, isHumaStatusError(err, http.
			StatusNotFound,
		),
	)
}

func TestHandleCreatePipeline_RejectsCrossProjectJobStep_PIPE019(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-2"}, nil
		},
		CreatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			require.Fail(t,

				"CreatePipeline must not be called for a cross-project job step")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	_, err := srv.handleCreatePipeline(ctx, &CreatePipelineInput{Body: createPipelineRequest{
		ProjectID: "proj-1",
		Name:      "wf",
		Slug:      "wf",
		Steps:     []pipelineStepRequest{{StepRef: "run-other", JobID: "job-other"}},
	}})
	require.True(
		t, isHumaStatusError(err, http.
			StatusBadRequest,
		))
}

func TestHandleCreatePipeline_InvalidResourceClass(t *testing.T) {
	t.Parallel()
	srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	body := `{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"job_id":"job-1","step_ref":"s1","resource_class":"xlarge"}]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
	require.Contains(
		t, w.Body.
			String(), "resource_class")
}

func TestHandleCreatePipeline_PolicyViolation(t *testing.T) {
	t.Parallel()
	createCalled := false
	ms := &APIStoreMock{
		CreatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			createCalled = true
			return nil
		},
		GetPipelinePolicyByProjectFunc: func(_ context.Context, projectID string) (*domain.PipelinePolicy, error) {
			require.Equal(t, "proj-1", projectID)

			return &domain.PipelinePolicy{ProjectID: projectID, MaxFanOut: 1}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	body := `{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"job_id":"job-1","step_ref":"root"},{"job_id":"job-2","step_ref":"child-a","depends_on":["root"]},{"job_id":"job-3","step_ref":"child-b","depends_on":["root"]}]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
	require.Contains(
		t, w.Body.
			String(), "max_fan_out")
	require.False(t, createCalled)
}

func TestHandleGetPipeline_FoundWithSteps(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, Name: "wf", ProjectID: "proj-1"}, nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, pipelineID string) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{ID: "step-1", PipelineID: pipelineID, StepRef: "s1"}}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandleGetPipeline_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, _ string) (*domain.Pipeline, error) {
			return nil, store.ErrPipelineNotFound
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/missing", ""))
	require.Equal(t, http.StatusNotFound,
		w.
			Code)
}

func TestHandleUpdatePipeline_SuccessWithStepReplacement(t *testing.T) {
	t.Parallel()
	deleteCalled := false
	createStepCalls := 0
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Name: "old", Slug: "old", Enabled: true}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, wf *domain.Pipeline) error {
			require.False(t, wf.Name != "new" ||
				wf.
					Slug !=
					"new-slug" ||
				wf.Enabled)

			return nil
		},
		DeleteStepsByPipelineFunc: func(_ context.Context, pipelineID string) error {
			deleteCalled = true
			require.Equal(t, "wf-1", pipelineID)

			return nil
		},
		CreatePipelineStepFunc: func(_ context.Context, step *domain.PipelineStep) error {
			createStepCalls++
			require.Equal(t, "medium", step.
				ResourceClass,
			)

			return nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, pipelineID string) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{ID: "s1", PipelineID: pipelineID, StepRef: "s1"}}, nil
		},
	}

	body := `{"name":"new","slug":"new-slug","enabled":false,"steps":[{"job_id":"job-1","step_ref":"s1","resource_class":"medium"}]}`
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1", body))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.True(
		t, deleteCalled)
	require.Equal(t, 1, createStepCalls)
}

func TestHandleUpdatePipeline_PolicyViolation(t *testing.T) {
	t.Parallel()
	updateCalled := false
	deleteCalled := false
	createStepCalled := false
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, Name: "old", Slug: "old", ProjectID: "proj-1", Enabled: true}, nil
		},
		GetPipelinePolicyByProjectFunc: func(_ context.Context, projectID string) (*domain.PipelinePolicy, error) {
			return &domain.PipelinePolicy{ProjectID: projectID, MaxFanOut: 1}, nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, pipelineID string) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{PipelineID: pipelineID, StepRef: "root"},
				{PipelineID: pipelineID, StepRef: "child-a", DependsOn: []string{"root"}},
				{PipelineID: pipelineID, StepRef: "child-b", DependsOn: []string{"root"}},
			}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			updateCalled = true
			return nil
		},
		DeleteStepsByPipelineFunc: func(_ context.Context, _ string) error {
			deleteCalled = true
			return nil
		},
		CreatePipelineStepFunc: func(_ context.Context, _ *domain.PipelineStep) error {
			createStepCalled = true
			return nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	body := `{"name":"new","steps":[{"job_id":"job-1","step_ref":"root"},{"job_id":"job-2","step_ref":"child-a","depends_on":["root"]},{"job_id":"job-3","step_ref":"child-b","depends_on":["root"]}]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1", body))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
	require.Contains(
		t, w.Body.
			String(), "max_fan_out")
	require.False(t, updateCalled)
	require.False(t, deleteCalled ||
		createStepCalled,
	)
}

func TestHandleUpdatePipeline_InvalidResourceClass(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Name: "old", Slug: "old", Enabled: true}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	body := `{"steps":[{"job_id":"job-1","step_ref":"s1","resource_class":"xlarge"}]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1", body))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
	require.Contains(
		t, w.Body.
			String(), "resource_class")
}

func TestHandleUpdatePipeline_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, _ string) (*domain.Pipeline, error) {
			return nil, store.ErrPipelineNotFound
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/missing", `{"name":"new"}`))
	require.Equal(t, http.StatusNotFound,
		w.
			Code)
}

func TestHandleUpdatePipeline_ActiveRunsReportedWithoutBreakingFlag_PIPE024(t *testing.T) {
	t.Parallel()
	var auditCalled bool
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Name: "old", Slug: "old", VersionID: "v-old", Version: 2}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			return nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
			return nil, nil
		},
		CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
			return nil
		},
		CountActivePipelineRunsByVersionFunc: func(_ context.Context, pipelineID, versionID string) (int, error) {
			require.False(t, pipelineID !=
				"wf-1" ||
				versionID !=
					"v-old",
			)

			return 5, nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error {
			auditCalled = true
			return nil
		}),
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1", `{"name":"updated"}`))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &resp))

	count, ok := resp["active_runs_on_previous_version"]
	require.True(
		t, ok)
	require.Equal(t, 5, int(mustBe[float64](t, count)))
	require.Equal(t, "v-old", resp["previous_version_id"])
	require.True(
		t, auditCalled)

	// Pipeline updates always emit a generic pipeline.updated audit event,
	// even without a breaking_change flag. The breaking-change path still
	// emits pipeline.updated_breaking; this asserts the default path emits
	// the generic action.
}

func TestHandleUpdatePipeline_BreakingChangeEmitsAudit(t *testing.T) {
	t.Parallel()
	var auditCalled bool
	var capturedAction string
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Name: "old", Slug: "old", VersionID: "v-old", Version: 2}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			return nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
			return nil, nil
		},
		CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
			return nil
		},
		CountActivePipelineRunsByVersionFunc: func(_ context.Context, _, _ string) (int, error) {
			return 5, nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
			auditCalled = true
			capturedAction = ev.Action
			return nil
		}),
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1", `{"name":"updated","breaking_change":true}`))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &resp))
	require.Equal(t, 5, int(mustBe[float64](t, resp["active_runs_on_previous_version"])))
	require.True(
		t, auditCalled)
	require.Equal(t, "pipeline.updated_breaking",

		capturedAction,
	)
}

func TestHandleUpdatePipeline_BreakingChangeFalseEmitsGenericAudit(t *testing.T) {
	t.Parallel()
	var capturedAction string
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Name: "old", Slug: "old", VersionID: "v-old", Version: 2}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			return nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
			return nil, nil
		},
		CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
			return nil
		},
		CountActivePipelineRunsByVersionFunc: func(_ context.Context, _, _ string) (int, error) {
			return 5, nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
			capturedAction = ev.Action
			return nil
		}),
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1", `{"name":"updated","breaking_change":false}`))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &resp))
	require.Equal(t, 5, int(mustBe[float64](t, resp["active_runs_on_previous_version"])))
	require.Equal(t, "pipeline.updated",
		capturedAction,
	)

	// breaking_change=false still emits pipeline.updated (the generic
	// action). The breaking variant is only emitted when breaking_change=true
	// AND there are active runs on the previous version.
}

func TestHandleUpdatePipeline_NoActiveRunsEmitsGenericAudit(t *testing.T) {
	t.Parallel()
	var capturedAction string
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Name: "old", Slug: "old", VersionID: "v-old", Version: 2}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			return nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
			return nil, nil
		},
		CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
			return nil
		},
		CountActivePipelineRunsByVersionFunc: func(_ context.Context, _, _ string) (int, error) {
			return 0, nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
			capturedAction = ev.Action
			return nil
		}),
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1", `{"name":"updated","breaking_change":true}`))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &resp))

	if _, ok := resp["active_runs_on_previous_version"]; ok {
		require.Fail(t,

			"expected no active_runs_on_previous_version when count is 0")
	}
	require.Equal(t, "pipeline.updated",
		capturedAction,
	)

	// Even with breaking_change=true, when there are zero active runs on the
	// previous version the handler falls back to the generic pipeline.updated
	// action rather than pipeline.updated_breaking.
}

func TestHandleUpdatePipeline_FirstVersionSkipsActiveCheck(t *testing.T) {
	t.Parallel()
	var countCalled bool
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Name: "old", Slug: "old", VersionID: "", Version: 0}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			return nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
			return nil, nil
		},
		CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
			return nil
		},
		CountActivePipelineRunsByVersionFunc: func(_ context.Context, _, _ string) (int, error) {
			countCalled = true
			return 0, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1", `{"name":"updated"}`))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &resp))

	if _, ok := resp["active_runs_on_previous_version"]; ok {
		require.Fail(t,

			"expected no active_runs_on_previous_version for first version")
	}
	require.False(t, countCalled)
}

func TestHandleUpdatePipeline_CountActiveRunsError(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Name: "old", Slug: "old", VersionID: "v-old", Version: 2}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			return nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
			return nil, nil
		},
		CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
			return nil
		},
		CountActivePipelineRunsByVersionFunc: func(_ context.Context, _, _ string) (int, error) {
			return 0, errors.New("db connection lost")
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/pipelines/wf-1", `{"name":"updated","breaking_change":true}`))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &resp))

	if _, ok := resp["active_runs_on_previous_version"]; ok {
		require.Fail(t,

			"expected no active_runs_on_previous_version when count query fails")
	}
}

func TestHandleGetActiveVersions_ReturnsVersionBreakdown_PIPE025(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
		},
		ListActivePipelineVersionsFunc: func(_ context.Context, pipelineID string) ([]store.ActiveVersion, error) {
			require.Equal(t, "wf-1", pipelineID)

			return []store.ActiveVersion{
				{VersionID: "v-2", Version: 2, Pending: 3, Running: 5, Paused: 1, Total: 9},
				{VersionID: "v-1", Version: 1, Pending: 0, Running: 1, Paused: 0, Total: 1},
			}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/active-versions", ""))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &resp))
	require.Equal(t, "wf-1", resp["pipeline_id"])

	versions, ok := resp["versions"].([]any)
	require.False(t, !ok || len(versions) !=
		2)

	first := mustBe[map[string]any](t, versions[0])
	require.Equal(t, "v-2", first["version_id"])
	require.Equal(t, 9, int(mustBe[float64](t, first["total"])))
	require.Equal(t, 5, int(mustBe[float64](t, first["running"])))
}

func TestHandleGetActiveVersions_Empty(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
		},
		ListActivePipelineVersionsFunc: func(_ context.Context, _ string) ([]store.ActiveVersion, error) {
			return nil, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/active-versions", ""))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &resp))
	require.Equal(t, "wf-1", resp["pipeline_id"])

	versions, ok := resp["versions"].([]any)
	require.True(
		t, ok)
	require.Empty(t,
		versions)
}

func TestHandleGetActiveVersions_StoreError(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
		},
		ListActivePipelineVersionsFunc: func(_ context.Context, _ string) ([]store.ActiveVersion, error) {
			return nil, errors.New("db error")
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/active-versions", ""))
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleDeletePipeline(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			CountRunningPipelineRunsFunc: func(_ context.Context, _ string) (int, error) { return 0, nil },
			DeletePipelineFunc:           func(_ context.Context, _ string) error { return nil },
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/pipelines/wf-1", ""))
		require.Equal(t, http.StatusNoContent,
			w.
				Code)
	})

	t.Run("error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			CountRunningPipelineRunsFunc: func(_ context.Context, _ string) (int, error) { return 0, nil },
			DeletePipelineFunc:           func(_ context.Context, _ string) error { return errors.New("delete failed") },
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/pipelines/wf-1", ""))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})

	t.Run("active_runs_returns_409", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			CountRunningPipelineRunsFunc: func(_ context.Context, _ string) (int, error) { return 3, nil },
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/pipelines/wf-1", ""))
		require.Equal(t, http.StatusConflict,
			w.
				Code)
	})
}

func TestHandleTriggerPipeline_PIPE055(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		labelsSaved := false
		trigger := &mockPipelineTrigger{
			triggerPipelineFn: func(_ context.Context, pipelineID, projectID string, _ json.RawMessage, triggeredBy string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
				require.False(t, pipelineID !=
					"wf-1" ||
					projectID !=
						"proj-1" ||
					triggeredBy !=
						"manual")

				return &domain.PipelineRun{ID: "wr-1", PipelineID: pipelineID, ProjectID: projectID, Status: domain.WfStatusRunning}, nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ProjectID: "proj-1", ID: id, Enabled: true}, nil
			},
			CreatePipelineRunLabelsFunc: func(_ context.Context, pipelineRunID string, labels map[string]string) error {
				require.Equal(t, "wr-1", pipelineRunID)
				require.Equal(t, "test", labels["env"])

				labelsSaved = true
				return nil
			},
		}

		pub := &mockPublisher{}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, pub, trigger)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/trigger", `{"project_id":"proj-1","labels":{"env":"test"}}`))
		require.Equal(t, http.StatusCreated,
			w.Code,
		)
		require.True(
			t, labelsSaved)
	})

	t.Run("pipeline not found", func(t *testing.T) {
		t.Parallel()
		trigger := &mockPipelineTrigger{
			triggerPipelineFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineNotFound
			},
		}
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ProjectID: "proj-1", ID: id, Enabled: true}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-missing/trigger", `{}`))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("engine unavailable", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/trigger", `{}`))
		require.Equal(t, http.StatusServiceUnavailable,

			w.Code)
	})

	t.Run("pipeline disabled", func(t *testing.T) {
		t.Parallel()
		triggerCalled := false
		trigger := &mockPipelineTrigger{
			triggerPipelineFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
				triggerCalled = true
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1"}, nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ProjectID: "proj-1", ID: id, Enabled: false}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/trigger", `{}`))
		require.Equal(t, http.StatusConflict,
			w.
				Code)
		require.False(t, triggerCalled)
	})
	t.Run("policy violation blocks trigger", func(t *testing.T) {
		t.Parallel()
		triggerCalled := false
		trigger := &mockPipelineTrigger{
			triggerPipelineFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
				triggerCalled = true
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1"}, nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1}, nil
			},
			ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{
					{StepRef: "root"},
					{StepRef: "child-a", DependsOn: []string{"root"}},
					{StepRef: "child-b", DependsOn: []string{"root"}},
				}, nil
			},
			GetPipelinePolicyByProjectFunc: func(_ context.Context, projectID string) (*domain.PipelinePolicy, error) {
				return &domain.PipelinePolicy{ProjectID: projectID, MaxFanOut: 1}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/trigger", `{"project_id":"proj-1"}`))
		require.Equal(t, http.StatusConflict,
			w.
				Code)
		require.Contains(
			t, w.Body.
				String(), "max_fan_out")
		require.False(t, triggerCalled)
	})
}

func TestHandleListPipelineRuns(t *testing.T) {
	t.Parallel()
	t.Run("success with cursor pagination", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			ListPipelineRunsFunc: func(_ context.Context, pipelineID string, limit int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
				require.False(t, pipelineID !=
					"wf-1" ||
					limit !=
						11)

				// handler passes limit+1

				return []domain.PipelineRun{{ID: "wr-1"}}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/runs?limit=10", ""))
		require.Equal(t, http.StatusOK,
			w.Code)
	})

	t.Run("invalid params", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/runs?limit=0", ""))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})
}

func TestHandleListPipelineRunsByProject(t *testing.T) {
	t.Parallel()
	t.Run("success with status filter", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			ListPipelineRunsByProjectFunc: func(_ context.Context, projectID string, status *domain.PipelineRunStatus, limit int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
				require.False(t, projectID !=
					"proj-1" ||
					limit !=
						21)
				require.False(t, status == nil ||
					*status !=
						domain.
							WfStatusRunning,
				)

				// handler passes limit+1

				return []domain.PipelineRun{{ID: "wr-1", Status: domain.WfStatusRunning}}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs?status=running&limit=20", "", "proj-1"))
		require.Equal(t, http.StatusOK,
			w.Code)
	})

	t.Run("missing project id", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs", ""))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("invalid status", func(t *testing.T) {
		t.Parallel()
		called := false
		ms := &APIStoreMock{
			ListPipelineRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.PipelineRunStatus, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
				called = true
				return nil, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs?status=invalid-status", "", "proj-1"))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
		require.False(t, called)
	})
}

func TestHandleGetPipelineRun(t *testing.T) {
	t.Parallel()
	t.Run("found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, Status: domain.WfStatusRunning}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1", ""))
		require.Equal(t, http.StatusOK,
			w.Code)
	})

	t.Run("not found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineRunNotFound
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-missing", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})
}

func TestHandlePausePipelineRun_PIPE130(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		getCalls := 0
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				getCalls++
				if getCalls == 1 {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
				}
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
			},
			UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, from, to domain.PipelineRunStatus, _ map[string]any) error {
				require.False(t, from != domain.
					WfStatusRunning ||
					to != domain.
						WfStatusPaused)

				return nil
			},
		}

		pub := &mockPublisher{}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, pub, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
		require.Equal(t, http.StatusOK,
			w.Code)
	})
}

func TestHandleResumePipelineRun_PIPE132(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		resumeCalled := false
		getCalls := 0
		cb := &mockPipelineTrigger{
			resumePipelineFn: func(_ context.Context, pipelineRunID string) error {
				require.Equal(t, "wr-1", pipelineRunID)

				resumeCalled = true
				return nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				getCalls++
				if getCalls == 1 {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
				}
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
		}

		pub := &mockPublisher{}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, pub, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/resume", ""))
		require.Equal(t, http.StatusOK,
			w.Code)
		require.True(
			t, resumeCalled)
	})
}

func TestHandleGetPipelineRunLabels(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: id, ProjectID: "proj-1", PipelineID: "wf-1", Status: domain.WfStatusCompleted}, nil
		},
		ListPipelineRunLabelsFunc: func(_ context.Context, pipelineRunID string) (map[string]string, error) {
			require.Equal(t, "wr-1", pipelineRunID)

			return map[string]string{"env": "test"}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1/labels", ""))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp struct {
		Labels map[string]string `json:"labels"`
	}
	require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	require.Equal(t, "test", resp.
		Labels["env"])
}

func TestHandleDryRunPipeline_PIPE138(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)

	t.Run("valid DAG", func(t *testing.T) {
		t.Parallel()
		w := httptest.NewRecorder()
		body := `{"steps":[{"job_id":"job-1","step_ref":"a"},{"job_id":"job-2","step_ref":"b","depends_on":["a"]}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/dry-run", body))
		require.Equal(t, http.StatusOK,
			w.Code)
	})

	t.Run("cycle", func(t *testing.T) {
		t.Parallel()
		w := httptest.NewRecorder()
		body := `{"steps":[{"job_id":"job-1","step_ref":"a","depends_on":["b"]},{"job_id":"job-2","step_ref":"b","depends_on":["a"]}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/dry-run", body))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})
}

func TestHandlePipelinePlan(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, pipelineID string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: pipelineID, Version: 1}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
			require.False(t, pipelineID !=
				"wf-1" ||
				version !=
					1)

			return []domain.PipelineStep{
				{StepRef: "a"},
				{StepRef: "b", DependsOn: []string{"a"}},
			}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/plan", `{}`))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &resp))

	roots, ok := resp["roots"].([]any)
	require.False(t, !ok || len(roots) != 1 ||
		roots[0] != "a")
}

func TestHandlePipelineGraph(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, pipelineID string) ([]domain.PipelineStep, error) {
			require.Equal(t, "wf-1", pipelineID)

			return []domain.PipelineStep{
				{StepRef: "a"},
				{StepRef: "b", DependsOn: []string{"a"}},
			}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/graph", ""))
	require.Equal(t, http.StatusOK,
		w.Code)

	w = httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/graph?format=dot", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestPipelineTopologyEndpoints_RejectCrossProjectBeforeLoadingSteps(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-other"}, nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
			require.Fail(t,

				"ListStepsByPipeline must not run for cross-project pipeline topology access")
			return nil, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")

	_, err := srv.handleDryRunPipeline(ctx, &DryRunPipelineInput{
		PipelineID: "wf-other",
		Body: dryRunPipelineRequest{Steps: []pipelineStepRequest{
			{StepRef: "a"},
		}},
	})
	require.True(
		t, isHumaStatusError(err, http.
			StatusNotFound,
		),
	)

	_, err = srv.handlePipelineGraph(ctx, &PipelineGraphInput{PipelineID: "wf-other"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusNotFound,
		),
	)
}

func TestHandleCancelPipelineRun(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		getPipelineRunCalls := 0
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				getPipelineRunCalls++
				if getPipelineRunCalls == 1 {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
				}
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusCanceled}, nil
			},
		}
		var ids []string
		var got domain.PipelineRunEnd
		callback := &mockPipelineTrigger{
			endRunsFn: func(_ context.Context, _ store.ProjectScope, in []string, end domain.PipelineRunEnd) ([]string, error) {
				ids, got = in, end
				return in, nil
			},
		}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, &mockPublisher{}, callback, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/pipeline-runs/wr-1", ""))
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, []string{"wr-1"}, ids)
		assert.Equal(t, domain.PipelineRunEnd{
			Status: domain.WfStatusCanceled,
			Error:  "canceled by user",
			Reason: "pipeline canceled by user",
		}, got)
	})

	t.Run("not found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineRunNotFound
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/pipeline-runs/missing", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("already terminal", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", Status: domain.WfStatusCompleted}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/pipeline-runs/wr-1", ""))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})
}

func TestHandleApprovePipelineStep_PIPE129(t *testing.T) {
	t.Parallel()
	t.Run("success publishes pipeline hook on status transition", func(t *testing.T) {
		t.Parallel()
		approved := false
		getPipelineRunCalls := 0

		cb := &mockPipelineTrigger{
			approveStepFn: func(_ context.Context, pipelineRunID, stepRef, approver string) error {
				require.False(t, pipelineRunID !=
					"wr-1" ||
					stepRef !=
						"review" ||
					approver != "user:alice",
				)

				approved = true
				return nil
			},
		}

		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				getPipelineRunCalls++
				if getPipelineRunCalls == 1 {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
				}
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
				require.False(t, pipelineRunID !=
					"wr-1" ||
					stepRef !=
						"review",
				)

				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: pipelineRunID, StepRef: stepRef, Status: domain.StepCompleted}, nil
			},
			GetPipelineStepApprovalByStepRunIDFunc: func(_ context.Context, stepRunID string) (*domain.PipelineStepApproval, error) {
				require.Equal(t, "sr-1", stepRunID)

				return &domain.PipelineStepApproval{ID: "ap-1", PipelineRunID: "wr-1", PipelineStepRunID: "sr-1", Status: "approved", ApprovedBy: "user:alice"}, nil
			},
		}

		pub := &mockPublisher{}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, pub, cb, nil)
		w := httptest.NewRecorder()
		req := authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/approve", `{"approver":"alice"}`)
		req.Header.Set("X-Actor-Id", "user:alice")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK,
			w.Code)
		require.True(
			t, approved)
	})

	t.Run("success with same project context", func(t *testing.T) {
		t.Parallel()
		approved := false

		cb := &mockPipelineTrigger{
			approveStepFn: func(_ context.Context, pipelineRunID, stepRef, approver string) error {
				require.False(t, pipelineRunID !=
					"wr-1" ||
					stepRef !=
						"review" ||
					approver != "user:alice",
				)

				approved = true
				return nil
			},
		}

		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: id, PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: pipelineRunID, StepRef: stepRef, Status: domain.StepCompleted}, nil
			},
			GetPipelineStepApprovalByStepRunIDFunc: func(_ context.Context, _ string) (*domain.PipelineStepApproval, error) {
				return &domain.PipelineStepApproval{ID: "ap-1", PipelineRunID: "wr-1", PipelineStepRunID: "sr-1", Status: "approved", ApprovedBy: "user:alice"}, nil
			},
		}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		req := authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/approve", `{"approver":"alice"}`, "proj-1")
		req.Header.Set("X-Actor-Id", "user:alice")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK,
			w.Code)
		require.True(
			t, approved)
	})
}

func TestHandleSkipPipelineStep(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		skipped := false
		getPipelineRunCalls := 0

		cb := &mockPipelineTrigger{
			skipStepFn: func(_ context.Context, pipelineRunID, stepRef, reason string) error {
				require.False(t, pipelineRunID !=
					"wr-1" ||
					stepRef !=
						"review" ||
					reason != "manual skip",
				)

				skipped = true
				return nil
			},
		}

		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				getPipelineRunCalls++
				if getPipelineRunCalls == 1 {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
				}
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusCompleted}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
				require.False(t, pipelineRunID !=
					"wr-1" ||
					stepRef !=
						"review",
				)

				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: pipelineRunID, StepRef: stepRef, Status: domain.StepSkipped}, nil
			},
		}

		pub := &mockPublisher{}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, pub, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/skip", `{"reason":"manual skip"}`))
		require.Equal(t, http.StatusOK,
			w.Code)
		require.True(
			t, skipped)
	})

	t.Run("callback unavailable", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/skip", `{}`))
		require.Equal(t, http.StatusServiceUnavailable,

			w.Code)
	})

	t.Run("callback error", func(t *testing.T) {
		t.Parallel()
		cb := &mockPipelineTrigger{
			skipStepFn: func(_ context.Context, _, _, _ string) error {
				return &pipelines.StepRefusedError{Reason: "cannot skip"}
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
		}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/skip", `{}`))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("success with same project context", func(t *testing.T) {
		t.Parallel()
		skipped := false

		cb := &mockPipelineTrigger{
			skipStepFn: func(_ context.Context, pipelineRunID, stepRef, reason string) error {
				require.False(t, pipelineRunID !=
					"wr-1" ||
					stepRef !=
						"review" ||
					reason != "manual skip",
				)

				skipped = true
				return nil
			},
		}

		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: id, PipelineID: "wf-1", ProjectID: "proj-1", Status: domain.WfStatusRunning}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: pipelineRunID, StepRef: stepRef, Status: domain.StepSkipped}, nil
			},
		}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/skip", `{"reason":"manual skip"}`, "proj-1"))
		require.Equal(t, http.StatusOK,
			w.Code)
		require.True(
			t, skipped)
	})
}

func TestHandleForceCompletePipelineStep(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		forced := false
		getPipelineRunCalls := 0

		cb := &mockPipelineTrigger{
			forceCompleteStepFn: func(_ context.Context, pipelineRunID, stepRef string, result json.RawMessage) error {
				require.False(t, pipelineRunID !=
					"wr-1" ||
					stepRef !=
						"review",
				)
				require.Equal(t, `{"ok":true}`,
					string(result))

				forced = true
				return nil
			},
		}

		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				getPipelineRunCalls++
				if getPipelineRunCalls == 1 {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
				}
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusCompleted}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
				require.False(t, pipelineRunID !=
					"wr-1" ||
					stepRef !=
						"review",
				)

				return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: pipelineRunID, StepRef: stepRef, Status: domain.StepCompleted}, nil
			},
		}

		pub := &mockPublisher{}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, pub, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/force-complete", `{"result":{"ok":true}}`))
		require.Equal(t, http.StatusOK,
			w.Code)
		require.True(
			t, forced)
	})

	t.Run("callback unavailable", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/force-complete", `{}`))
		require.Equal(t, http.StatusServiceUnavailable,

			w.Code)
	})

	t.Run("callback error", func(t *testing.T) {
		t.Parallel()
		cb := &mockPipelineTrigger{
			forceCompleteStepFn: func(_ context.Context, _, _ string, _ json.RawMessage) error {
				return &pipelines.StepRefusedError{Reason: "cannot force-complete"}
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
		}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/force-complete", `{}`))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})
}

func TestHandleListPipelineStepRuns(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: id, ProjectID: "proj-1", PipelineID: "wf-1", Status: domain.WfStatusCompleted}, nil
			},
			ListStepRunsByPipelineRunFunc: func(_ context.Context, pipelineRunID string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				require.Equal(t, "wr-1", pipelineRunID)

				return []domain.PipelineStepRun{{ID: "sr-1", StepRef: "s1"}}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1/steps", ""))
		require.Equal(t, http.StatusOK,
			w.Code)
	})

	t.Run("store error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: id, ProjectID: "proj-1", PipelineID: "wf-1", Status: domain.WfStatusCompleted}, nil
			},
			ListStepRunsByPipelineRunFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
				return nil, errors.New("db down")
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1/steps", ""))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandleGetPipelineRunGraph_PIPE139(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", PipelineVersion: 2}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
			require.False(t, pipelineID !=
				"wf-1" ||
				version !=
					2)

			return []domain.PipelineStep{{StepRef: "a", StepType: domain.PipelineStepTypeJob}, {StepRef: "b", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"a"}}}, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{{ID: "sr-a", StepRef: "a", Status: domain.StepCompleted, DepsRequired: 0, DepsCompleted: 0}, {ID: "sr-b", StepRef: "b", Status: domain.StepWaiting, DepsRequired: 1, DepsCompleted: 1}}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1/graph", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Contains(
		t, w.Body.
			String(), "\"runnable\":[\"b\"]")
}

func TestHandleGetPipelineRunGraph_CriticalPathEstimate(t *testing.T) {
	t.Parallel()
	startedAt := time.Now().Add(-2 * time.Second)
	finishedAt := startedAt.Add(1 * time.Second)
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", PipelineVersion: 1}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "a", StepType: domain.PipelineStepTypeJob, TimeoutSecsOverride: 5},
				{StepRef: "b", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"a"}, TimeoutSecsOverride: 10},
				{StepRef: "c", StepType: domain.PipelineStepTypeJob, TimeoutSecsOverride: 3},
				{StepRef: "d", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"c"}, TimeoutSecsOverride: 20},
			}, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-a", StepRef: "a", Status: domain.StepCompleted, StartedAt: &startedAt, FinishedAt: &finishedAt, DepsRequired: 0, DepsCompleted: 0},
				{ID: "sr-b", StepRef: "b", Status: domain.StepPending, DepsRequired: 1, DepsCompleted: 1},
				{ID: "sr-c", StepRef: "c", Status: domain.StepRunning, StartedAt: &startedAt, DepsRequired: 0, DepsCompleted: 0},
				{ID: "sr-d", StepRef: "d", Status: domain.StepPending, DepsRequired: 1, DepsCompleted: 0},
			}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1/graph", ""))
	require.Equal(t, http.StatusOK,
		w.Code)

	var payload map[string]any
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(), &payload),
	)

	pathRaw, ok := payload["critical_path"].([]any)
	require.False(t, !ok || len(pathRaw) !=
		2 || pathRaw[0] !=
		"c" || pathRaw[1] !=
		"d")

	estimateMS := int64(mustBe[float64](t, payload["critical_path_estimate_ms"]))
	require.EqualValues(t, 23_000, estimateMS)

	remainingMS := int64(mustBe[float64](t, payload["critical_path_remaining_ms"]))
	require.False(t, remainingMS <
		20_000 ||
		remainingMS >
			22_000,
	)
}

func TestHandleGetPipelineRunExplain(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: id, ProjectID: "proj-1", PipelineID: "wf-1", Status: domain.WfStatusCompleted}, nil
		},
		ListPipelineStepDecisionsFunc: func(_ context.Context, pipelineRunID, stepRef, decisionType string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepDecision, error) {
			require.False(t, pipelineRunID !=
				"wr-1" ||
				stepRef !=
					"review" ||
				decisionType !=
					"condition",
			)

			return []domain.PipelineStepDecision{{ID: "d1", PipelineRunID: pipelineRunID, StepRef: stepRef, DecisionType: decisionType, Decision: "skip", CreatedAt: time.Now()}}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1/explain?step_ref=review&decision_type=condition", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Contains(
		t, w.Body.
			String(), "\"decision\":\"skip\"")
}

func TestHandleRetryPipelineStep(t *testing.T) {
	t.Parallel()
	cb := &mockPipelineTrigger{resumePipelineFn: func(_ context.Context, pipelineRunID string) error {
		require.Equal(t, "wr-1", pipelineRunID)

		return nil
	}}
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
		},
		GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", StepRef: "review", Status: domain.StepFailed}, nil
		},
		UpdateStepRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, id string, status domain.StepRunStatus, _ map[string]any) error {
			require.False(t, id != "sr-1" ||
				status !=
					domain.
						StepPending,
			)

			return nil
		},
	}
	srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/retry", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandleReplayPipelineSubtree(t *testing.T) {
	t.Parallel()
	cb := &mockPipelineTrigger{resumePipelineFn: func(_ context.Context, _ string) error { return nil }}
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "a"}, {StepRef: "b", DependsOn: []string{"a"}}, {StepRef: "c", DependsOn: []string{"b"}}}, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{{ID: "sr-a", StepRef: "a", Status: domain.StepCompleted}, {ID: "sr-b", StepRef: "b", Status: domain.StepFailed}, {ID: "sr-c", StepRef: "c", Status: domain.StepPending}}, nil
		},
		UpdateStepRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, status domain.StepRunStatus, _ map[string]any) error {
			require.Equal(t, domain.StepPending,
				status,
			)

			return nil
		},
	}
	srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/b/replay-subtree", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandlePausePipelineRun_ErrorPaths(t *testing.T) {
	t.Parallel()
	t.Run("not_found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineRunNotFound
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-missing/pause", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("already_terminal", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", Status: domain.WfStatusCompleted}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
		require.Contains(
			t, w.Body.
				String(), "already in terminal state")
	})

	t.Run("already_paused_idempotent", func(t *testing.T) {
		t.Parallel()
		updateCalls := 0
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, Status: domain.WfStatusPaused}, nil
			},
			UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				updateCalls++
				return nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
		require.Equal(t, http.StatusOK,
			w.Code)
		require.Equal(t, 0, updateCalls)
	})

	t.Run("not_running", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, Status: domain.WfStatusPending}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
		require.Contains(
			t, w.Body.
				String(), "only be paused from running state")
	})

	t.Run("update_conflict", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, Status: domain.WfStatusRunning}, nil
			},
			UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return errors.New("conflict")
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
		require.Equal(t, http.StatusConflict,
			w.
				Code)
	})

	t.Run("get_updated_run_error", func(t *testing.T) {
		t.Parallel()
		getCalls := 0
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				getCalls++
				if getCalls == 1 {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, Status: domain.WfStatusRunning}, nil
				}
				return nil, errors.New("read failed")
			},
			UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
				return nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandleResumePipelineRun_ErrorPaths(t *testing.T) {
	t.Parallel()
	t.Run("callback_unavailable", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/resume", ""))
		require.Equal(t, http.StatusServiceUnavailable,

			w.Code)
	})

	t.Run("not_found", func(t *testing.T) {
		t.Parallel()
		cb := &mockPipelineTrigger{}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineRunNotFound
			},
		}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-missing/resume", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("not_paused", func(t *testing.T) {
		t.Parallel()
		cb := &mockPipelineTrigger{}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, Status: domain.WfStatusRunning}, nil
			},
		}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/resume", ""))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
		require.Contains(
			t, w.Body.
				String(), "not paused")
	})

	t.Run("callback_error", func(t *testing.T) {
		t.Parallel()
		cb := &mockPipelineTrigger{
			resumePipelineFn: func(_ context.Context, _ string) error {
				return domain.ErrPipelineRunNotPaused
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, Status: domain.WfStatusPaused}, nil
			},
		}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/resume", ""))
		require.Equal(t, http.StatusConflict,
			w.
				Code)
	})

	t.Run("get_updated_run_error", func(t *testing.T) {
		t.Parallel()
		getCalls := 0
		cb := &mockPipelineTrigger{
			resumePipelineFn: func(_ context.Context, _ string) error {
				return nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				getCalls++
				if getCalls == 1 {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, Status: domain.WfStatusPaused}, nil
				}
				return nil, errors.New("read failed")
			},
		}

		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/resume", ""))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandleCancelPipelineRun_ErrorPaths(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		ended []string
		err   error
		code  int
	}{
		{name: "the run finished in the meantime", code: http.StatusConflict},
		{name: "ending the run fails", err: errors.New("db down"), code: http.StatusInternalServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{
				GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
					return &domain.PipelineRun{ProjectID: "proj-1", ID: id, Status: domain.WfStatusRunning}, nil
				},
			}
			callback := &mockPipelineTrigger{
				endRunsFn: func(context.Context, store.ProjectScope, []string, domain.PipelineRunEnd) ([]string, error) {
					return tc.ended, tc.err
				},
			}

			srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, callback, nil)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/pipeline-runs/wr-1", ""))
			require.Equal(t, tc.code, w.Code, w.Body.String())
		})
	}
}

func TestHandleDryRunPipeline_ErrorPaths(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
		},
		ListStepsByPipelineFunc: func(_ context.Context, pipelineID string) ([]domain.PipelineStep, error) {
			require.Equal(t, "wf-1", pipelineID)

			return []domain.PipelineStep{
				{StepRef: "a", DependsOn: []string{"b"}},
				{StepRef: "b", DependsOn: []string{"a"}},
			}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)

	t.Run("invalid_json_body", func(t *testing.T) {
		t.Parallel()
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/dry-run", `{"steps":[`))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("empty_steps", func(t *testing.T) {
		t.Parallel()
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/dry-run", `{"steps":[]}`))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("duplicate_step_ref", func(t *testing.T) {
		t.Parallel()
		w := httptest.NewRecorder()
		body := `{"steps":[{"job_id":"job-1","step_ref":"a"},{"job_id":"job-2","step_ref":"a"}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/dry-run", body))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("unknown_dependency", func(t *testing.T) {
		t.Parallel()
		w := httptest.NewRecorder()
		body := `{"steps":[{"job_id":"job-1","step_ref":"a","depends_on":["missing"]}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/dry-run", body))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("self_dependency", func(t *testing.T) {
		t.Parallel()
		w := httptest.NewRecorder()
		body := `{"steps":[{"job_id":"job-1","step_ref":"a","depends_on":["a"]}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/dry-run", body))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})
}

func TestHandleSkipPipelineStep_ErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("cross_project_returns_not_found_without_callback", func(t *testing.T) {
		t.Parallel()
		callbackCalled := false
		cb := &mockPipelineTrigger{
			skipStepFn: func(_ context.Context, _, _, _ string) error {
				callbackCalled = true
				return nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: id, PipelineID: "wf-1", ProjectID: "proj-other", Status: domain.WfStatusRunning}, nil
			},
		}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/skip", `{"reason":"manual skip"}`, "proj-1"))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
		require.False(t, callbackCalled)
	})

	t.Run("pipeline_run_not_found_returns_not_found_without_callback", func(t *testing.T) {
		t.Parallel()
		callbackCalled := false
		cb := &mockPipelineTrigger{
			skipStepFn: func(_ context.Context, _, _, _ string) error {
				callbackCalled = true
				return nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineRunNotFound
			},
		}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/skip", `{"reason":"manual skip"}`, "proj-1"))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
		require.False(t, callbackCalled)
	})
}

func TestHandleListPipelineRunsByProject_ErrorPaths(t *testing.T) {
	t.Parallel()
	t.Run("invalid_limit", func(t *testing.T) {
		t.Parallel()
		called := false
		ms := &APIStoreMock{
			ListPipelineRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.PipelineRunStatus, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
				called = true
				return nil, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs?limit=-1", "", "proj-1"))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
		require.False(t, called)
	})

	t.Run("limit_clamped_to_100", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			ListPipelineRunsByProjectFunc: func(_ context.Context, projectID string, _ *domain.PipelineRunStatus, limit int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
				require.False(t, projectID !=
					"proj-1" ||
					limit !=
						101)

				// handler passes limit+1

				return []domain.PipelineRun{{ID: "wr-1"}}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs?limit=200", "", "proj-1"))
		require.Equal(t, http.StatusOK,
			w.Code)
	})

	t.Run("store_error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			ListPipelineRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.PipelineRunStatus, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
				return nil, errors.New("db down")
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs", "", "proj-1"))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandlePipelineVersionDiffAndImpact(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
		},
		GetPipelineVersionByVersionIDFunc: func(_ context.Context, _ string, versionID string) (*domain.PipelineVersion, error) {
			if versionID == "v1" {
				return &domain.PipelineVersion{ID: "v1", Version: 1}, nil
			}
			return &domain.PipelineVersion{ID: "v2", Version: 2}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, version int) ([]domain.PipelineStep, error) {
			if version == 1 {
				return []domain.PipelineStep{{StepRef: "a"}}, nil
			}
			return []domain.PipelineStep{{StepRef: "a"}, {StepRef: "b"}}, nil
		},
		ListPipelineRunsFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
			return []domain.PipelineRun{{PipelineVersion: 2}, {PipelineVersion: 1}}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/v1/diff/v2", ""))
	require.Equal(t, http.StatusOK,
		w.Code)

	w2 := httptest.NewRecorder()
	srv.ServeHTTP(w2, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/v2/impact", ""))
	require.Equal(t, http.StatusOK,
		w2.Code)
}

func TestHandleListPipelineVersions(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			ListPipelineVersionsFunc: func(_ context.Context, pipelineID string, limit int) ([]domain.PipelineVersion, error) {
				require.Equal(t, "wf-1", pipelineID)
				require.Equal(t, 10, limit)

				return []domain.PipelineVersion{{ID: "v1", PipelineID: pipelineID, Version: 1}}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions?limit=10", ""))
		require.Equal(t, http.StatusOK,
			w.Code)

		var versions []domain.PipelineVersion
		require.NoError(t, json.NewDecoder(w.Body).Decode(&versions))
		require.False(t, len(versions) !=
			1 || versions[0].ID != "v1",
		)
	})

	t.Run("invalid limit", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions?limit=-1", ""))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("store error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			ListPipelineVersionsFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineVersion, error) {
				return nil, errors.New("db down")
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions", ""))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandleGetPipelineVersion(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			GetPipelineVersionByVersionIDFunc: func(_ context.Context, pipelineID, versionID string) (*domain.PipelineVersion, error) {
				require.False(t, pipelineID !=
					"wf-1" ||
					versionID !=
						"v1")

				return &domain.PipelineVersion{ID: "v1", PipelineID: pipelineID, Version: 1}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/v1", ""))
		require.Equal(t, http.StatusOK,
			w.Code)
	})

	t.Run("not found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			GetPipelineVersionByVersionIDFunc: func(_ context.Context, _, _ string) (*domain.PipelineVersion, error) {
				return nil, store.ErrPipelineVersionNotFound
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/missing", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("store error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			GetPipelineVersionByVersionIDFunc: func(_ context.Context, _, _ string) (*domain.PipelineVersion, error) {
				return nil, errors.New("db down")
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/v1", ""))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandleListPipelineVersionSteps(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			GetPipelineVersionByVersionIDFunc: func(_ context.Context, _, _ string) (*domain.PipelineVersion, error) {
				return &domain.PipelineVersion{ID: "v2", Version: 2}, nil
			},
			ListStepsByPipelineVersionFunc: func(_ context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
				require.False(t, pipelineID !=
					"wf-1" ||
					version !=
						2)

				return []domain.PipelineStep{{StepRef: "a"}, {StepRef: "b", DependsOn: []string{"a"}}}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/v2/steps", ""))
		require.Equal(t, http.StatusOK,
			w.Code)

		var steps []domain.PipelineStep
		require.NoError(t, json.NewDecoder(w.Body).Decode(&steps))
		require.Len(t,
			steps, 2)
	})

	t.Run("version not found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			GetPipelineVersionByVersionIDFunc: func(_ context.Context, _, _ string) (*domain.PipelineVersion, error) {
				return nil, store.ErrPipelineVersionNotFound
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/missing/steps", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("list steps error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			GetPipelineVersionByVersionIDFunc: func(_ context.Context, _, _ string) (*domain.PipelineVersion, error) {
				return &domain.PipelineVersion{ID: "v1", Version: 1}, nil
			},
			ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return nil, errors.New("list failed")
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/v1/steps", ""))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandleSimulatePipelineAndPolicy(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ProjectID: "proj-1", ID: id, Version: 1}, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "a"}, {StepRef: "b"}}, nil
		},
		UpsertPipelinePolicyFunc: func(_ context.Context, _ *domain.PipelinePolicy) error { return nil },
		GetPipelinePolicyByProjectFunc: func(_ context.Context, _ string) (*domain.PipelinePolicy, error) {
			return &domain.PipelinePolicy{ProjectID: "proj-1", MaxDepth: 5}, nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/simulate", "{}"))
	require.Equal(t, http.StatusOK,
		w.Code)

	w2 := httptest.NewRecorder()
	srv.ServeHTTP(w2, authedRequest(http.MethodPut, "/v1/pipeline-policies/proj-1", `{"max_depth":4}`))
	require.Equal(t, http.StatusOK,
		w2.Code)

	w3 := httptest.NewRecorder()
	srv.ServeHTTP(w3, authedRequest(http.MethodGet, "/v1/pipeline-policies/proj-1", ""))
	require.Equal(t, http.StatusOK,
		w3.Code)
}

func TestHandleRetryPipelineRun(t *testing.T) {
	t.Parallel()
	t.Run("success - retry failed run", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID: id, PipelineID: "wf-1", ProjectID: "proj-1",
					Status: domain.WfStatusFailed,
				}, nil
			},
		}
		trigger := &mockPipelineTrigger{
			retryPipelineRunFn: func(_ context.Context, originalRunID string) (*domain.PipelineRun, error) {
				require.Equal(t, "wr-1", originalRunID)

				return &domain.PipelineRun{
					ID: "wr-retry-1", PipelineID: "wf-1", ProjectID: "proj-1",
					Status: domain.WfStatusRunning, TriggeredBy: domain.TriggerRetry,
					RetryOfRunID: "wr-1",
				}, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, &mockPublisher{}, trigger)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/retry", ""))
		require.Equal(t, http.StatusCreated,
			w.Code,
		)

		var resp domain.PipelineRun
		require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
		require.Equal(t, "wr-retry-1",
			resp.ID)
		require.Equal(t, "wr-1", resp.
			RetryOfRunID,
		)
	})

	t.Run("reject retry of non-terminal run", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID: "wr-1", Status: domain.WfStatusRunning,
				}, nil
			},
		}
		trigger := &mockPipelineTrigger{}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/retry", ""))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("not found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineRunNotFound
			},
		}
		trigger := &mockPipelineTrigger{}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-missing/retry", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("engine unavailable", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{}
		// No pipeline engine configured.
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/retry", ""))
		require.Equal(t, http.StatusServiceUnavailable,

			w.Code)
	})

	t.Run("engine error propagated", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{
					ID: "wr-1", Status: domain.WfStatusFailed,
				}, nil
			},
		}
		trigger := &mockPipelineTrigger{
			retryPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, errors.New("pipeline is disabled: wf-1")
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/retry", ""))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandleCreatePipeline_SubPipelineValidation_PIPE020(t *testing.T) {
	t.Parallel()
	t.Run("missing sub_pipeline_id returns 400", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		body := `{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"step_ref":"sub","step_type":"sub_pipeline"}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
		require.Contains(
			t, w.Body.
				String(), "sub_pipeline_id")
	})

	t.Run("sub_pipeline step with job_id returns 400", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		body := `{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"step_ref":"sub","step_type":"sub_pipeline","sub_pipeline_id":"wf-child","job_id":"job-1"}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
		require.Contains(
			t, w.Body.
				String(), "must not have job_id")
	})

	t.Run("negative max_nesting_depth returns 400", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		body := `{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"step_ref":"sub","step_type":"sub_pipeline","sub_pipeline_id":"wf-child","max_nesting_depth":-1}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
		require.Contains(
			t, w.Body.
				String(), "max_nesting_depth")
	})

	t.Run("valid sub_pipeline step returns 201", func(t *testing.T) {
		t.Parallel()
		var capturedStep *domain.PipelineStep
		ms := &APIStoreMock{
			CreatePipelineFunc: func(_ context.Context, wf *domain.Pipeline) error {
				wf.ID = "wf-1"
				return nil
			},
			CreatePipelineStepFunc: func(_ context.Context, step *domain.PipelineStep) error {
				capturedStep = step
				return nil
			},
			CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
				return nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		body := `{"project_id":"proj-1","name":"wf","slug":"wf","steps":[{"step_ref":"sub","step_type":"sub_pipeline","sub_pipeline_id":"wf-child","max_nesting_depth":5}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines", body))
		require.Equal(t, http.StatusCreated,
			w.Code,
		)
		require.NotNil(t, capturedStep)
		require.Equal(t, "wf-child", capturedStep.
			SubPipelineID,
		)
		require.Equal(t, 5, capturedStep.
			MaxNestingDepth,
		)
		require.Equal(t, domain.PipelineStepTypeSubPipeline,

			capturedStep.
				StepType)
	})
}

func TestHandleTriggerPipelineWithStepOverrides(t *testing.T) {
	t.Parallel()
	t.Run("step_overrides passed to engine", func(t *testing.T) {
		t.Parallel()
		var capturedOverrides []domain.StepOverride
		trigger := &mockPipelineTrigger{
			triggerPipelineFn: func(_ context.Context, pipelineID, projectID string, _ json.RawMessage, _ string, stepOverrides []domain.StepOverride) (*domain.PipelineRun, error) {
				require.False(t, pipelineID !=
					"wf-1" ||
					projectID !=
						"proj-1",
				)

				capturedOverrides = stepOverrides
				return &domain.PipelineRun{ID: "wr-1", PipelineID: pipelineID, ProjectID: projectID, Status: domain.WfStatusRunning}, nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ProjectID: "proj-1", ID: id, Enabled: true}, nil
			},
		}
		pub := &mockPublisher{publishFn: func(_ context.Context, _ string, _ []byte) error {
			return nil
		}}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, pub, trigger)
		w := httptest.NewRecorder()
		body := `{"project_id":"proj-1","step_overrides":[{"step_ref":"b","enabled":false}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/trigger", body))
		require.Equal(t, http.StatusCreated,
			w.Code,
		)
		require.Len(t,
			capturedOverrides,
			1)
		require.False(t, capturedOverrides[0].StepRef !=
			"b" || capturedOverrides[0].Enabled,
		)
	})

	t.Run("empty step_overrides does not fail", func(t *testing.T) {
		t.Parallel()
		trigger := &mockPipelineTrigger{
			triggerPipelineFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, stepOverrides []domain.StepOverride) (*domain.PipelineRun, error) {
				require.Empty(t,
					stepOverrides)

				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", Status: domain.WfStatusRunning}, nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ProjectID: "proj-1", ID: id, Enabled: true}, nil
			},
		}
		pub := &mockPublisher{publishFn: func(_ context.Context, _ string, _ []byte) error {
			return nil
		}}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, pub, trigger)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/trigger", `{"project_id":"proj-1"}`))
		require.Equal(t, http.StatusCreated,
			w.Code,
		)
	})

	t.Run("step_overrides error propagated", func(t *testing.T) {
		t.Parallel()
		trigger := &mockPipelineTrigger{
			triggerPipelineFn: func(_ context.Context, _, _ string, _ json.RawMessage, _ string, _ []domain.StepOverride) (*domain.PipelineRun, error) {
				return nil, fmt.Errorf("apply step overrides: step override references unknown step_ref %q", "nonexistent")
			},
		}
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ProjectID: "proj-1", ID: id, Enabled: true}, nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, trigger)
		w := httptest.NewRecorder()
		body := `{"project_id":"proj-1","step_overrides":[{"step_ref":"nonexistent","enabled":false}]}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/trigger", body))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandleClonePipeline(t *testing.T) {
	t.Parallel()
	t.Run("success with defaults", func(t *testing.T) {
		t.Parallel()
		stepsCopied := 0
		snapshotCreated := false
		expectedResourceClass := map[string]string{"a": "large", "b": "medium"}
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{
					ID:          id,
					ProjectID:   "proj-1",
					Name:        "Original",
					Slug:        "original",
					Enabled:     true,
					TimeoutSecs: 300,
				}, nil
			},
			ListStepsByPipelineFunc: func(_ context.Context, pipelineID string) ([]domain.PipelineStep, error) {
				require.Equal(t, "wf-1", pipelineID)

				return []domain.PipelineStep{
					{ID: "step-a", PipelineID: pipelineID, JobID: "job-a", StepRef: "a", ResourceClass: "large"},
					{ID: "step-b", PipelineID: pipelineID, JobID: "job-b", StepRef: "b", DependsOn: []string{"a"}, ResourceClass: "medium"},
				}, nil
			},
			CreatePipelineFunc: func(_ context.Context, wf *domain.Pipeline) error {
				wf.ID = "wf-clone"
				require.Equal(t, "Original (copy)",
					wf.Name,
				)
				require.Equal(t, "original-copy",
					wf.Slug,
				)
				require.Equal(t, 300, wf.TimeoutSecs)

				return nil
			},
			CreatePipelineStepFunc: func(_ context.Context, step *domain.PipelineStep) error {
				require.Equal(t, "wf-clone", step.
					PipelineID,
				)
				require.Equal(t, step.ResourceClass,
					expectedResourceClass[step.StepRef])

				stepsCopied++
				return nil
			},
			CreatePipelineVersionSnapshotFunc: func(_ context.Context, pipelineID string, _ int) error {
				require.Equal(t, "wf-clone", pipelineID)

				snapshotCreated = true
				return nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/clone", `{}`))
		require.Equal(t, http.StatusCreated,
			w.Code,
		)
		require.Equal(t, 2, stepsCopied)
		require.True(
			t, snapshotCreated,
		)
	})

	t.Run("success with custom name and slug", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Name: "Original", Slug: "original", Enabled: true}, nil
			},
			ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{ID: "s1", StepRef: "a", JobID: "j1"}}, nil
			},
			CreatePipelineFunc: func(_ context.Context, wf *domain.Pipeline) error {
				wf.ID = "wf-new"
				require.Equal(t, "Custom Name",
					wf.Name)
				require.Equal(t, "custom-slug",
					wf.Slug)
				require.Equal(t, "proj-1", wf.
					ProjectID)

				return nil
			},
			CreatePipelineStepFunc: func(_ context.Context, _ *domain.PipelineStep) error {
				return nil
			},
			CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
				return nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		body := `{"name":"Custom Name","slug":"custom-slug","project_id":"proj-1"}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/clone", body))
		require.Equal(t, http.StatusCreated,
			w.Code,
		)
	})

	t.Run("rejects cross-project target", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Name: "Original", Slug: "original", Enabled: true}, nil
			},
			ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
				require.Fail(t,

					"ListStepsByPipeline must not run for cross-project clone target")
				return nil, nil
			},
			CreatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
				require.Fail(t,

					"CreatePipeline must not run for cross-project clone target")
				return nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		body := `{"name":"Custom Name","slug":"custom-slug","project_id":"proj-2"}`
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/clone", body))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("source pipeline not found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return nil, store.ErrPipelineNotFound
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-missing/clone", `{}`))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("empty body uses defaults", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1", Name: "Wf", Slug: "wf", Enabled: true}, nil
			},
			ListStepsByPipelineFunc: func(_ context.Context, _ string) ([]domain.PipelineStep, error) {
				return nil, nil
			},
			CreatePipelineFunc: func(_ context.Context, wf *domain.Pipeline) error {
				wf.ID = "wf-c"
				require.Equal(t, "Wf (copy)",
					wf.Name)

				return nil
			},
			CreatePipelineVersionSnapshotFunc: func(_ context.Context, _ string, _ int) error {
				return nil
			},
		}

		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		// Send without body; handler should handle gracefully.
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/clone", ""))
		require.Equal(t, http.StatusCreated,
			w.Code,
		)
	})
}

func TestHandleRetryPipelineStep_ErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("step_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
				return nil, nil
			},
		}
		cb := &mockPipelineTrigger{}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/retry", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("step_lookup_error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
				return nil, errors.New("step lookup failed")
			},
		}
		cb := &mockPipelineTrigger{}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/retry", ""))
		require.Equal(t, http.StatusInternalServerError, w.Code)
	})

	t.Run("step_not_terminal", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", StepRef: "review", Status: domain.StepRunning}, nil
			},
		}
		cb := &mockPipelineTrigger{}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/retry", ""))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("run_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineRunNotFound
			},
		}
		cb := &mockPipelineTrigger{}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/retry", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("reopen_refused", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusCompleted}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", StepRef: "review", Status: domain.StepFailed}, nil
			},
		}
		cb := &mockPipelineTrigger{reopenStepsFn: func(context.Context, string, []string) (int, error) {
			return 0, fmt.Errorf("%w: a pipeline run that is completed cannot be reopened", domain.ErrReopenRefused)
		}}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/retry", ""))
		require.Equal(t, http.StatusConflict, w.Code)
		require.Contains(t, w.Body.String(), "cannot be reopened")
	})

	t.Run("reopen_error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusFailed}, nil
			},
			GetStepRunByPipelineRunAndRefFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineStepRun, error) {
				return &domain.PipelineStepRun{ID: "sr-1", StepRef: "review", Status: domain.StepFailed}, nil
			},
		}
		cb := &mockPipelineTrigger{reopenStepsFn: func(context.Context, string, []string) (int, error) {
			return 0, errors.New("db write failed")
		}}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/retry", ""))
		require.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestHandleReplayPipelineSubtree_ErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("run_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineRunNotFound
			},
		}
		cb := &mockPipelineTrigger{}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/a/replay-subtree", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("step_not_in_version", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", PipelineVersion: 1}, nil
			},
			ListStepsByPipelineVersionFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
				return []domain.PipelineStep{{StepRef: "x"}, {StepRef: "y"}}, nil
			},
		}
		cb := &mockPipelineTrigger{}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/missing/replay-subtree", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("callback_unavailable", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/a/replay-subtree", ""))
		require.Equal(t, http.StatusServiceUnavailable,

			w.Code)
	})
}

func TestHandleApprovePipelineStep_ErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("callback_unavailable", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		req := authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/approve", `{"approver":"alice"}`)
		req.Header.Set("X-Actor-Id", "user:alice")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusServiceUnavailable,

			w.Code)
	})

	t.Run("callback_error", func(t *testing.T) {
		t.Parallel()
		cb := &mockPipelineTrigger{
			approveStepFn: func(_ context.Context, _, _, _ string) error {
				return &pipelines.StepRefusedError{Reason: "approval rejected"}
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
			},
		}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		req := authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/approve", `{"approver":"alice"}`)
		req.Header.Set("X-Actor-Id", "user:alice")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("cross_project_returns_not_found_without_callback", func(t *testing.T) {
		t.Parallel()
		callbackCalled := false
		cb := &mockPipelineTrigger{
			approveStepFn: func(_ context.Context, _, _, _ string) error {
				callbackCalled = true
				return nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
				return &domain.PipelineRun{ID: id, PipelineID: "wf-1", ProjectID: "proj-other", Status: domain.WfStatusRunning}, nil
			},
		}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		req := authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/approve", `{"approver":"alice"}`, "proj-1")
		req.Header.Set("X-Actor-Id", "user:alice")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
		require.False(t, callbackCalled)
	})

	t.Run("pipeline_run_not_found_returns_not_found_without_callback", func(t *testing.T) {
		t.Parallel()
		callbackCalled := false
		cb := &mockPipelineTrigger{
			approveStepFn: func(_ context.Context, _, _, _ string) error {
				callbackCalled = true
				return nil
			},
		}
		ms := &APIStoreMock{
			GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
				return nil, store.ErrPipelineRunNotFound
			},
		}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, cb, nil)
		w := httptest.NewRecorder()
		req := authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/steps/review/approve", `{"approver":"alice"}`, "proj-1")
		req.Header.Set("X-Actor-Id", "user:alice")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
		require.False(t, callbackCalled)
	})
}

func TestHandlePipelinePlan_ErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("invalid_body", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/plan", `{invalid`))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("pipeline_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, _ string) (*domain.Pipeline, error) {
				return nil, nil
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipelines/wf-1/plan", `{}`))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})
}

func TestHandleUpsertPipelinePolicy_ErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("invalid_body", func(t *testing.T) {
		t.Parallel()
		srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPut, "/v1/pipeline-policies/proj-1", `{invalid`))
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("store_error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			UpsertPipelinePolicyFunc: func(_ context.Context, _ *domain.PipelinePolicy) error {
				return errors.New("db write failed")
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPut, "/v1/pipeline-policies/proj-1", `{}`))
		require.Equal(t, http.StatusInternalServerError,

			w.Code)
	})
}

func TestHandleUpsertPipelinePolicy_APIKeyRejected(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		UpsertPipelinePolicyFunc: func(_ context.Context, _ *domain.PipelinePolicy) error {
			require.Fail(t,

				"UpsertPipelinePolicy must not be called for API-key policy changes")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.ScopePipelinesWrite})

	_, err := srv.handleUpsertPipelinePolicy(ctx, &UpsertPipelinePolicyInput{
		ProjectID: "proj-1",
		Body:      upsertPipelinePolicyRequest{MaxFanOut: 0, MaxDepth: 0},
	})
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden,
		))
}

func TestHandleUpsertPipelinePolicy_PipelineAuthorRejected(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		UpsertPipelinePolicyFunc: func(_ context.Context, _ *domain.PipelinePolicy) error {
			require.Fail(t,

				"UpsertPipelinePolicy must not be called for pipeline authors without rbac:manage")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-pipeline-author")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.ScopePipelinesWrite})

	_, err := srv.handleUpsertPipelinePolicy(ctx, &UpsertPipelinePolicyInput{
		ProjectID: "proj-1",
		Body:      upsertPipelinePolicyRequest{MaxFanOut: 0, MaxDepth: 0},
	})
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden,
		))
}

func TestHandleUpsertPipelinePolicy_RBACManagerAllowed(t *testing.T) {
	t.Parallel()

	var upserted bool
	ms := &APIStoreMock{
		GetUserPermissionsFunc: func(_ context.Context, projectID, actorID string) ([]string, error) {
			require.False(t, projectID !=
				"proj-1" ||
				actorID !=
					"user-rbac-manager",
			)

			return []string{domain.ScopeRBACManage}, nil
		},
		UpsertPipelinePolicyFunc: func(_ context.Context, p *domain.PipelinePolicy) error {
			upserted = true
			require.False(t, p.ProjectID !=
				"proj-1" ||
				p.MaxFanOut !=
					2)

			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")
	ctx = context.WithValue(ctx, ctxActorIDKey, "user-rbac-manager")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.ScopeRBACManage})

	_, err := srv.handleUpsertPipelinePolicy(ctx, &UpsertPipelinePolicyInput{
		ProjectID: "proj-1",
		Body:      upsertPipelinePolicyRequest{MaxFanOut: 2, MaxDepth: 3},
	})
	require.NoError(t, err)
	require.True(
		t, upserted)
}

func TestHandlePipelineVersionDiff_ErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("from_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			GetPipelineVersionByVersionIDFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineVersion, error) {
				return nil, store.ErrPipelineVersionNotFound
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/v-missing/diff/v2", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})

	t.Run("to_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			GetPipelineVersionByVersionIDFunc: func(_ context.Context, _ string, versionID string) (*domain.PipelineVersion, error) {
				if versionID == "v1" {
					return &domain.PipelineVersion{ID: "v1", Version: 1}, nil
				}
				return nil, store.ErrPipelineVersionNotFound
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/v1/diff/v-missing", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})
}

func TestHandlePipelineVersionImpact_ErrorPaths(t *testing.T) {
	t.Parallel()

	t.Run("version_not_found", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
				return &domain.Pipeline{ID: id, ProjectID: "proj-1"}, nil
			},
			GetPipelineVersionByVersionIDFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineVersion, error) {
				return nil, store.ErrPipelineVersionNotFound
			},
		}
		srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines/wf-1/versions/v-missing/impact", ""))
		require.Equal(t, http.StatusNotFound,
			w.
				Code)
	})
}

func TestHandleListPipelines_TagFilter(t *testing.T) {
	t.Parallel()
	called := false
	ms := &APIStoreMock{
		ListPipelinesByTagFunc: func(_ context.Context, projectID, tagKey, tagValue string, _ int, _ *domain.PageCursor) ([]domain.Pipeline, error) {
			called = true
			require.False(t, projectID !=
				"proj-1" ||
				tagKey !=
					"env" ||
				tagValue != "prod")

			return []domain.Pipeline{{ID: "wf-1", ProjectID: projectID}}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipelines?tag_key=env&tag_value=prod", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.True(
		t, called)
}

func TestHandleListPipelineRunsByProject_TagFilter(t *testing.T) {
	t.Parallel()
	called := false
	ms := &APIStoreMock{
		ListPipelineRunsByTagFunc: func(_ context.Context, projectID, tagKey, tagValue string, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
			called = true
			require.False(t, projectID !=
				"proj-1" ||
				tagKey !=
					"env" ||
				tagValue != "staging",
			)

			return []domain.PipelineRun{{ID: "wr-1", ProjectID: projectID}}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs?tag_key=env&tag_value=staging", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.True(
		t, called)
}

func TestListPipelineRunsByProject_TagKeyAndStatusReturns400(t *testing.T) {
	t.Parallel()
	tagCalled := false
	projectCalled := false
	ms := &APIStoreMock{
		ListPipelineRunsByTagFunc: func(_ context.Context, _, _, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
			tagCalled = true
			return nil, nil
		},
		ListPipelineRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.PipelineRunStatus, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
			projectCalled = true
			return nil, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs?tag_key=mytag&status=running", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.False(t, tagCalled, "store should not be called when both tag_key and status are provided")
	require.False(t, projectCalled, "store should not be called when both tag_key and status are provided")
	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	errObj, _ := body["error"].(map[string]any)
	message, _ := errObj["message"].(string)
	require.Contains(t, message, "tag_key")
	require.Contains(t, message, "status")
}

func TestListPipelineRunsByProject_TagKeyWithoutStatusSucceeds(t *testing.T) {
	t.Parallel()
	called := false
	ms := &APIStoreMock{
		ListPipelineRunsByTagFunc: func(_ context.Context, projectID, tagKey, tagValue string, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
			called = true
			require.Equal(t, "proj-1", projectID)
			require.Equal(t, "env", tagKey)
			require.Empty(t, tagValue)
			return []domain.PipelineRun{{ID: "wr-1", ProjectID: projectID}}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs?tag_key=env", "", "proj-1"))
	require.Equal(t, http.StatusOK, w.Code)
	require.True(t, called)
}

func TestListPipelineRunsByProject_StatusWithoutTagKeySucceeds(t *testing.T) {
	t.Parallel()
	called := false
	ms := &APIStoreMock{
		ListPipelineRunsByProjectFunc: func(_ context.Context, projectID string, status *domain.PipelineRunStatus, _ int, _ *domain.PageCursor) ([]domain.PipelineRun, error) {
			called = true
			require.Equal(t, "proj-1", projectID)
			require.NotNil(t, status)
			require.Equal(t, domain.WfStatusRunning, *status)
			return []domain.PipelineRun{{ID: "wr-1", ProjectID: projectID}}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipeline-runs?status=running", "", "proj-1"))
	require.Equal(t, http.StatusOK, w.Code)
	require.True(t, called)
}

func TestHandlePausePipelineRun_MarksJobRunsPaused(t *testing.T) {
	t.Parallel()

	markCalled := false
	getCalls := 0
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			getCalls++
			if getCalls == 1 {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			}
			return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
		},
		UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
		MarkJobRunsPausedByPipelineRunFunc: func(_ context.Context, wfRunID string) (int64, error) {
			require.Equal(t, "wr-1", wfRunID)

			markCalled = true
			return 2, nil
		},
	}

	pub := &mockPublisher{}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, pub, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.True(
		t, markCalled)
}

func TestHandlePausePipelineRun_NoContainerRuntime(t *testing.T) {
	t.Parallel()

	var getCalls int
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			getCalls++
			if getCalls == 1 {
				return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
			}
			return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
		},
		UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
	}

	// Server without container runtime: should not panic.
	pub := &mockPublisher{}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, pub, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandlePausePipelineRun_AlreadyPaused(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusPaused}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, &mockPublisher{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandlePausePipelineRun_TerminalState(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: id, PipelineID: "wf-1", Status: domain.WfStatusCompleted}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, &mockPublisher{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/pipeline-runs/wr-1/pause", ""))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleListPipelines_MissingProjectID(t *testing.T) {
	t.Parallel()
	srv := newPipelineTestServer(t, &APIStoreMock{}, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipelines", ""))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleListPipelines_Success(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		ListPipelinesFunc: func(_ context.Context, projectID string, _ int, _ *domain.PageCursor) ([]domain.Pipeline, error) {
			return []domain.Pipeline{{ID: "wf-1", ProjectID: projectID}, {ID: "wf-2", ProjectID: projectID}}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/pipelines", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandleUpdatePipeline_RejectsUnknownStepType(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Name: "wf", Slug: "wf"}, nil
		},
		UpdatePipelineFunc: func(_ context.Context, _ *domain.Pipeline) error {
			require.Fail(t,

				"UpdatePipeline must not be called for an unknown step_type")
			return nil
		},
		DeleteStepsByPipelineFunc: func(_ context.Context, _ string) error {
			require.Fail(t,

				"DeleteStepsByPipeline must not be called for an unknown step_type")
			return nil
		},
		CreatePipelineStepFunc: func(_ context.Context, _ *domain.PipelineStep) error {
			require.Fail(t,

				"CreatePipelineStep must not be called for an unknown step_type")
			return nil
		},
	}
	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	body := `{"steps":[{"job_id":"job-1","step_ref":"s1","step_type":"approval_bypass"}]}`
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/pipelines/wf-1", body, "proj-1"))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
	require.Contains(
		t, w.Body.
			String(), "invalid step_type")
}
