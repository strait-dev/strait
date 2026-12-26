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

// pause pauses the pipeline run with the two writes of POST /v1/pipeline-runs/{id}/pause.
func (s *timerStack) pause(t *testing.T, pipelineRunID string) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, s.queries.UpdatePipelineRunStatusScoped(ctx, s.scope(t), pipelineRunID, domain.WfStatusRunning, domain.WfStatusPaused, nil))
	_, err := s.queries.MarkJobRunsPausedByPipelineRun(ctx, pipelineRunID)
	require.NoError(t, err)
}

// claimUntil claims runs as an engine does until it got the run named want, and returns every run it got.
func (s *timerStack) claimUntil(t *testing.T, want string) (claimed []string) {
	t.Helper()
	require.Eventually(t, func() bool {
		runs, err := s.queue.DequeueN(context.Background(), 10)
		require.NoError(t, err)
		for i := range runs {
			claimed = append(claimed, runs[i].ID)
		}
		return len(claimed) > 0 && claimed[len(claimed)-1] == want
	}, 15*time.Second, 50*time.Millisecond, "the run was not claimed")
	return claimed
}

// PIPE-280: the job run of a step that is still queued when its pipeline run is paused is not claimed until the resume.
// The run of another pipeline, queued after it, shows that the queue did deliver.
func TestConform_PIPE280_APauseHoldsTheQueuedStepsOfTheRun(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	run := s.run(t, jobStep("work"))
	work := s.step(t, run.ID, "work").JobRunID
	require.Equal(t, domain.RunStateQueued, s.runState(t, work))
	s.pause(t, run.ID)

	after := s.run(t, jobStep("work"))
	claimed := s.claimUntil(t, s.step(t, after.ID, "work").JobRunID)

	assert.NotContains(t, claimed, work, "a step of a paused run was claimed")
	assert.NotEqual(t, domain.RunStateRunning, s.runState(t, work))
	assert.Equal(t, domain.WfStatusPaused, s.status(t, run.ID))

	require.NoError(t, s.callback.ResumePipelineRun(ctx, run.ID))
	if s.runState(t, work) == domain.RunStateQueued {
		s.claimUntil(t, work)
	}
	assert.Equal(t, domain.RunStateRunning, s.runState(t, work), "the resume lets the step start")
}
