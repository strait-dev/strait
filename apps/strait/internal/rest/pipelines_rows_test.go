package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestPipelinePolicyRows(t *testing.T) {
	t.Parallel()

	policyServer := func(t *testing.T, policy *domain.PipelinePolicy) *Server {
		t.Helper()
		ms := &APIStoreMock{
			GetPipelinePolicyByProjectFunc: func(context.Context, string) (*domain.PipelinePolicy, error) { return policy, nil },
		}
		return newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	}

	t.Run("PIPE-021 a pipeline exactly at the project limits is accepted and one past is rejected", func(t *testing.T) {
		t.Parallel()

		// root has two children (fan-out 2) and the longest chain is root -> a -> leaf (depth 3).
		steps := []domain.PipelineStep{
			{StepRef: "root"},
			{StepRef: "a", DependsOn: []string{"root"}},
			{StepRef: "b", DependsOn: []string{"root"}},
			{StepRef: "leaf", DependsOn: []string{"a"}},
		}

		atLimit := policyServer(t, &domain.PipelinePolicy{ProjectID: "p", MaxFanOut: 2, MaxDepth: 3})
		require.NoError(t, atLimit.validatePipelinePolicy(context.Background(), "p", steps), "the limit itself is allowed")

		fanOut := policyServer(t, &domain.PipelinePolicy{ProjectID: "p", MaxFanOut: 1})
		require.ErrorContains(t, fanOut.validatePipelinePolicy(context.Background(), "p", steps), "max_fan_out")

		depth := policyServer(t, &domain.PipelinePolicy{ProjectID: "p", MaxDepth: 2})
		require.ErrorContains(t, depth.validatePipelinePolicy(context.Background(), "p", steps), "max_depth")

		forbidden := policyServer(t, &domain.PipelinePolicy{ProjectID: "p", ForbiddenStepTypes: []string{"approval"}})
		approvalStep := append([]domain.PipelineStep(nil), steps...)
		approvalStep[3].StepType = domain.PipelineStepTypeApproval
		require.ErrorContains(t, forbidden.validatePipelinePolicy(context.Background(), "p", approvalStep), "forbidden step_type")
		require.NoError(t, forbidden.validatePipelinePolicy(context.Background(), "p", steps), "the same policy allows other step types")
	})

	t.Run("PIPE-030 a project that requires approval for deploy rejects a deploy-like pipeline with no approval step", func(t *testing.T) {
		t.Parallel()

		srv := policyServer(t, &domain.PipelinePolicy{ProjectID: "p", RequireApprovalForDeploy: true})
		deploy := []domain.PipelineStep{{StepRef: "build"}, {StepRef: "deploy-prod", DependsOn: []string{"build"}}}

		err := srv.validatePipelinePolicy(context.Background(), "p", deploy)
		require.ErrorContains(t, err, "approval step is required")

		withGate := []domain.PipelineStep{
			{StepRef: "build"},
			{StepRef: "gate", StepType: domain.PipelineStepTypeApproval, DependsOn: []string{"build"}},
			{StepRef: "deploy-prod", DependsOn: []string{"gate"}},
		}
		assert.NoError(t, srv.validatePipelinePolicy(context.Background(), "p", withGate))

		plain := []domain.PipelineStep{{StepRef: "build"}, {StepRef: "test", DependsOn: []string{"build"}}}
		assert.NoError(t, srv.validatePipelinePolicy(context.Background(), "p", plain), "a pipeline with no deploy-like step is not gated")
	})
}

func TestPipelineNoChangeSave(t *testing.T) {
	t.Parallel()

	existing := func() *domain.Pipeline {
		return &domain.Pipeline{
			ID: "wf-1", ProjectID: "proj-1", Name: "Build", Slug: "build", Description: "d",
			Enabled: true, Version: 4, VersionID: "v4", Tags: map[string]string{"team": "core"},
		}
	}
	steps := []domain.PipelineStep{
		{ID: "s1", PipelineID: "wf-1", JobID: "job-1", StepRef: "a", OnFailure: domain.FailPipeline, Payload: []byte(`{"x": 1}`)},
		{ID: "s2", PipelineID: "wf-1", JobID: "job-2", StepRef: "b", DependsOn: []string{"a"}, OnFailure: domain.FailPipeline},
	}
	serverFor := func(t *testing.T, updates *int) *Server {
		t.Helper()
		ms := &APIStoreMock{
			GetPipelineFunc: func(context.Context, string) (*domain.Pipeline, error) { return existing(), nil },
			ListStepsByPipelineFunc: func(context.Context, string) ([]domain.PipelineStep, error) {
				return steps, nil
			},
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1"}, nil
			},
			UpdatePipelineFunc: func(context.Context, *domain.Pipeline) error {
				*updates++
				return nil
			},
			PublishPipelineFunc: func(context.Context, *domain.Pipeline, []domain.PipelineStep) error {
				*updates++
				return nil
			},
		}
		return newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	}

	t.Run("PIPE-023 an edit that sets the same values writes no new version", func(t *testing.T) {
		t.Parallel()
		updates := 0
		srv := serverFor(t, &updates)

		body := `{"name":"Build","description":"d","enabled":true,"tags":{"team":"core"},` +
			`"steps":[{"job_id":"job-2","step_ref":"b","depends_on":["a"]},{"job_id":"job-1","step_ref":"a","payload":{"x":1}}]}`
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v2/pipelines/wf-1", body))

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Zero(t, updates, "no write, so no new version")
		assert.Contains(t, w.Body.String(), `"version":4`, "the existing version is returned")
	})

	t.Run("PIPE-023 an edit that changes a field or a step still writes a new version", func(t *testing.T) {
		t.Parallel()
		for name, body := range map[string]string{
			"field": `{"description":"changed"}`,
			"step":  `{"steps":[{"job_id":"job-1","step_ref":"a"},{"job_id":"job-2","step_ref":"b","depends_on":["a"]}]}`,
		} {
			updates := 0
			srv := serverFor(t, &updates)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v2/pipelines/wf-1", body))
			require.Equal(t, http.StatusOK, w.Code, name+": "+w.Body.String())
			assert.Equal(t, 1, updates, name)
		}
	})
}
