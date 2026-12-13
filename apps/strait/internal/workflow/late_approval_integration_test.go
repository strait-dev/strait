//go:build integration

package workflow_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/workflow"
)

func TestApprovalAfterTheRunEnded(t *testing.T) {
	ctx := context.Background()

	t.Run("APPR-089 an approval that arrives after the pipeline run ended is refused and not stored", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t,
			domain.WorkflowStep{StepRef: "ok", StepType: domain.WorkflowStepTypeApproval, ApprovalApprovers: []string{"user:reviewer"}},
			domain.WorkflowStep{StepRef: "next", StepType: domain.WorkflowStepTypeJob, DependsOn: []string{"ok"}},
		)
		pending := s.approvalRow(t, run.ID)
		_, err := s.cancelRuns(ctx, run.ID)
		require.NoError(t, err)
		step := s.step(t, run.ID, "ok")

		err = s.callback.ApproveStep(ctx, run.ID, "ok", "user:reviewer")

		var refused *workflow.StepRefusedError
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, pending, s.approvalRow(t, run.ID), "the answer is not stored")
		assert.Equal(t, step, s.step(t, run.ID, "ok"))
		assert.Equal(t, domain.WfStatusCanceled, s.status(t, run.ID))
		assert.Zero(t, s.jobRuns(t, s.step(t, run.ID, "next").ID), "the dependent never starts")
	})
}
