//go:build integration

package pipelines_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// The reaper's repair of a step that lost its wait keeps the step waiting, a move of the step
// table, and the run asks for the wait again.
func TestConform_RepairedWaitAsksAgain(t *testing.T) {
	t.Run("DUR-031 an approval step that lost its approval asks again and the pipeline proceeds", func(t *testing.T) {
		ctx := context.Background()
		s := newApprovalStack(t)
		run := s.run(t, approvalStep(600), jobStep("next", "ok"))
		lost := s.step(t, run.ID, "ok")
		require.Equal(t, domain.StepWaiting, lost.Status)

		_, err := s.db.Pool.Exec(ctx, `DELETE FROM approvals WHERE project_id = $1 AND run_id = $2`, s.project, run.ID)
		require.NoError(t, err)
		_, err = s.db.Pool.Exec(ctx, `UPDATE pipeline_step_runs SET started_at = NOW() - interval '5 minutes' WHERE id = $1`, lost.ID)
		require.NoError(t, err)

		found, err := s.queries.ListWaitingStepRunsWithoutWait(ctx, 30*time.Second, 10)
		require.NoError(t, err)
		require.Len(t, found, 1)
		reopened, err := s.queries.ReopenWaitingStepRun(ctx, lost.ID)
		require.NoError(t, err)
		require.True(t, reopened)
		require.NoError(t, s.callback.ReconcilePipelineRun(ctx, run.ID))

		asked := s.step(t, run.ID, "ok")
		assert.Equal(t, domain.StepWaiting, asked.Status)
		assert.NotNil(t, asked.StartedAt, "the step started again")
		assert.Equal(t, asked.ID, s.approval(t, run.ID).StepRunID, "the approval is asked for again")

		require.NoError(t, s.approve(t, run.ID))
		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "ok").Status)
		assert.Equal(t, 1, s.jobRuns(t, s.step(t, run.ID, "next").ID))
	})
}
