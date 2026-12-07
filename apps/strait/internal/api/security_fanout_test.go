package api

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecurityFanOutLimits shows the caps that stop a workflow from growing
// without bound at definition time.
func TestSecurityFanOutLimits(t *testing.T) {
	steps := func(n int) []workflowStepRequest {
		out := make([]workflowStepRequest, n)
		for i := range out {
			out[i] = workflowStepRequest{StepRef: fmt.Sprintf("s%d", i), JobID: "job-1"}
		}
		return out
	}

	t.Run("SEC-080 a workflow at the step cap is accepted and one step over is refused", func(t *testing.T) {
		require.NoError(t, validateWorkflowSteps(steps(maxWorkflowSteps)))

		err := validateWorkflowSteps(steps(maxWorkflowSteps + 1))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "more than")
	})

	t.Run("SEC-080 a hundred thousand steps are refused before any is inspected", func(t *testing.T) {
		huge := make([]workflowStepRequest, 100_000)
		err := validateWorkflowSteps(huge)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "more than")
	})

	t.Run("SEC-080 a step that fans out past the project policy is refused", func(t *testing.T) {
		const maxFanOut = 5
		policy := &domain.WorkflowPolicy{MaxFanOut: maxFanOut}

		build := func(children int) []domain.WorkflowStep {
			out := make([]domain.WorkflowStep, 1, 1+children)
			out[0] = domain.WorkflowStep{StepRef: "root"}
			for i := range children {
				out = append(out, domain.WorkflowStep{StepRef: fmt.Sprintf("c%d", i), DependsOn: []string{"root"}})
			}
			return out
		}
		require.NoError(t, validateWorkflowPolicyFanOut(policy, build(maxFanOut)))
		err := validateWorkflowPolicyFanOut(policy, build(maxFanOut+1))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "max_fan_out")
	})

	t.Run("SEC-080 a chain deeper than the project policy is refused", func(t *testing.T) {
		const maxDepth = 4
		policy := &domain.WorkflowPolicy{MaxDepth: maxDepth}

		chain := func(n int) []domain.WorkflowStep {
			out := make([]domain.WorkflowStep, n)
			for i := range out {
				out[i] = domain.WorkflowStep{StepRef: fmt.Sprintf("s%d", i)}
				if i > 0 {
					out[i].DependsOn = []string{fmt.Sprintf("s%d", i-1)}
				}
			}
			return out
		}
		require.NoError(t, validateWorkflowPolicyDepth(policy, chain(maxDepth)))
		assert.Error(t, validateWorkflowPolicyDepth(policy, chain(maxDepth+1)))
	})

	t.Run("SEC-080 a cycle is refused so a step cannot spawn itself", func(t *testing.T) {
		cyclic := []workflowStepRequest{
			{StepRef: "a", JobID: "job-1", DependsOn: []string{"b"}},
			{StepRef: "b", JobID: "job-1", DependsOn: []string{"a"}},
		}
		require.Error(t, validateWorkflowSteps(cyclic))

		self := []workflowStepRequest{{StepRef: "a", JobID: "job-1", DependsOn: []string{"a"}}}
		assert.Error(t, validateWorkflowSteps(self))
	})
}

// TestSecurityRunLineageLimits shows a run cannot continue itself without
// bound.
func TestSecurityRunLineageLimits(t *testing.T) {
	t.Run("SEC-080 a run at the lineage depth cap cannot continue", func(t *testing.T) {
		const capDepth = 10
		var enqueued int
		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, LineageDepth: capDepth}, nil
			},
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true}, nil
			},
		}
		mq := &mockQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error { enqueued++; return nil }}
		srv := newTestServer(t, ms, mq, nil)

		_, err := srv.handleSDKContinue(context.Background(), &SDKContinueInput{RunID: "run-at-cap"})
		var statusErr huma.StatusError
		require.ErrorAs(t, err, &statusErr)
		assert.Equal(t, http.StatusBadRequest, statusErr.GetStatus())
		assert.Zero(t, enqueued, "a refused continuation enqueues nothing")
	})
}
