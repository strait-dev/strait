//go:build integration

package pipelines_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The statement that ends a job run of a pipeline step also gives the step a step_advance
// timer. A process killed between that commit and the step transition leaves the timer, so the
// next timer leader moves the step within the timer's grace instead of waiting for the repair
// sweep to find it.
func TestConform_JobRunEndSchedulesStepAdvance(t *testing.T) {
	ctx := context.Background()

	startedStep := func(t *testing.T, s *timerStack) (*domain.PipelineStepRun, *domain.PipelineRun) {
		t.Helper()
		run := s.run(t, domain.PipelineStep{StepRef: "work", StepType: domain.PipelineStepTypeJob})
		step := s.step(t, run.ID, "work")
		require.NotEmpty(t, step.JobRunID)
		_, err := s.db.Pool.Exec(ctx, `UPDATE runs SET state = 'running' WHERE id = $1`, step.JobRunID)
		require.NoError(t, err)
		return step, run
	}
	advanceTimers := func(t *testing.T, s *timerStack) int {
		t.Helper()
		var n int
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM timers WHERE kind = 'step_advance' AND project_id = $1`, s.project).Scan(&n))
		return n
	}

	t.Run("a run that ends without its callback leaves a timer that moves the step", func(t *testing.T) {
		s := newTimerStack(t)
		step, run := startedStep(t, s)
		assert.Zero(t, advanceTimers(t, s), "a step that runs has no timer")

		require.NoError(t, s.queries.UpdateRunStatus(ctx, step.JobRunID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": "now"}))

		due := s.timers(t)[store.TimerStepAdvance]
		require.Len(t, due, 1, "the completion statement gives the step a timer")
		assert.Greater(t, due[0], 0.0, "the timer is not due before the callback had its turn")
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "work").Status, "no callback ran")

		require.Equal(t, 1, s.fire(t, store.TimerStepAdvance))

		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "work").Status)
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
		assert.Zero(t, advanceTimers(t, s))
	})

	t.Run("the transition that moves the step takes the timer away", func(t *testing.T) {
		s := newTimerStack(t)
		step, run := startedStep(t, s)
		require.NoError(t, s.queries.UpdateRunStatus(ctx, step.JobRunID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": "now"}))
		require.Equal(t, 1, advanceTimers(t, s))

		finished, err := s.queries.GetRun(ctx, step.JobRunID)
		require.NoError(t, err)
		require.NoError(t, s.callback.OnJobRunTerminal(ctx, finished))

		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "work").Status)
		assert.Zero(t, advanceTimers(t, s), "a step that moved needs no timer")
	})

	t.Run("a run outside a pipeline gets no timer", func(t *testing.T) {
		s := newTimerStack(t)
		job := s.jobID
		var runID string
		require.NoError(t, s.db.Pool.QueryRow(ctx, `
			INSERT INTO runs (id, project_id, definition_id, state, attempt, max_attempts, queue_name, dispatch_mode, triggered_by)
			SELECT gen_random_uuid(), project_id, id, 'running', 1, 1, 'default', 'http', 'manual' FROM jobs WHERE id = $1
			RETURNING id`, job).Scan(&runID))

		require.NoError(t, s.queries.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": "now"}))

		assert.Zero(t, advanceTimers(t, s))
	})
}
