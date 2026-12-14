//go:build integration

package pipelines_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
)

func TestApprovalAfterTheRunEnded(t *testing.T) {
	ctx := context.Background()

	t.Run("APPR-089 an approval that arrives after the pipeline run ended is refused and not stored", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t,
			domain.PipelineStep{StepRef: "ok", StepType: domain.PipelineStepTypeApproval, ApprovalApprovers: []string{"user:reviewer"}},
			domain.PipelineStep{StepRef: "next", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"ok"}},
		)
		pending := s.approvalRow(t, run.ID)
		_, err := s.cancelRuns(ctx, run.ID)
		require.NoError(t, err)
		step := s.step(t, run.ID, "ok")

		err = s.callback.ApproveStep(ctx, run.ID, "ok", "user:reviewer")

		var refused *pipelines.StepRefusedError
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, pending, s.approvalRow(t, run.ID), "the answer is not stored")
		assert.Equal(t, step, s.step(t, run.ID, "ok"))
		assert.Equal(t, domain.WfStatusCanceled, s.status(t, run.ID))
		assert.Zero(t, s.jobRuns(t, s.step(t, run.ID, "next").ID), "the dependent never starts")
	})
}
