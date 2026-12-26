//go:build integration

package pipelines_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func (s *timerStack) runState(t *testing.T, runID string) domain.RunStateName {
	t.Helper()
	run, err := s.queries.GetRun(context.Background(), runID)
	require.NoError(t, err)
	return run.Status
}

func TestConform_ResumePipelineRunIsAtomic(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-215 a resume that fails leaves the run and its job runs paused", func(t *testing.T) {
		s := newTimerStack(t)
		other := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project}).ID
		next := jobStep("next", "first")
		next.JobID = other
		run := s.run(t, jobStep("first"), jobStep("busy"), next)

		busy := s.step(t, run.ID, "busy").JobRunID
		require.NoError(t, s.queries.UpdateRunStatus(ctx, busy, domain.RunStateQueued, domain.RunStateRunning, nil))
		require.NoError(t, s.queries.UpdatePipelineRunStatus(ctx, run.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil))
		paused, err := s.queries.MarkJobRunsPausedByPipelineRun(ctx, run.ID)
		require.NoError(t, err)
		require.EqualValues(t, 2, paused, "the running step and the one still queued")
		// A step that ends while the run is paused leaves its dependent to the resume.
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateCompleted, nil))

		allow := s.refuseRunsOf(t, other)
		require.Error(t, s.callback.ResumePipelineRun(ctx, run.ID))

		assert.Equal(t, domain.WfStatusPaused, s.status(t, run.ID))
		assert.Equal(t, domain.RunStatePaused, s.runState(t, busy))
		assert.Empty(t, s.step(t, run.ID, "next").JobRunID)

		allow()
		require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		assert.Equal(t, domain.RunStateQueued, s.runState(t, busy))
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "next").Status)
		assert.ErrorIs(t, s.callback.ResumePipelineRun(ctx, run.ID), domain.ErrPipelineRunNotPaused)
	})
}
