//go:build integration

package pipelines_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// completeRun ends the job run of a step in the database a minute ago, which is
// what the worker commits before it reports the end to the pipeline.
func (s *timerStack) completeRun(t *testing.T, jobRunID string) {
	t.Helper()
	tag, err := s.db.Pool.Exec(context.Background(),
		`UPDATE runs SET state = 'completed', finished_at = now() - interval '1 minute' WHERE id = $1`, jobRunID)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected())
}

// stuckPipeline is a pipeline whose first step cannot be finished, because the
// run of the step after it cannot be created until allow is called.
func (s *timerStack) stuckPipeline(t *testing.T) (run *domain.PipelineRun, first *domain.PipelineStepRun, allow func()) {
	t.Helper()
	blocked := testutil.MustCreateJob(t, context.Background(), s.queries, &testutil.JobOpts{ProjectID: &s.project}).ID
	run = s.run(t, jobStep("first"),
		domain.PipelineStep{StepRef: "next", StepType: domain.PipelineStepTypeJob, JobID: blocked, DependsOn: []string{"first"}})
	first = s.step(t, run.ID, "first")
	allow = s.refuseRunsOf(t, blocked)
	return run, first, allow
}

func (s *timerStack) deadLetters(t *testing.T) []domain.PipelineDeadLetter {
	t.Helper()
	letters, err := s.queries.ListPipelineDeadLetters(context.Background(), projectScope(t, s.project), 100, nil)
	require.NoError(t, err)
	return letters
}

func projectScope(t *testing.T, projectID string) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	return scope
}

func (s *timerStack) attempts(t *testing.T, kind store.TimerKind, subjectID string) int {
	t.Helper()
	var attempts int
	require.NoError(t, s.db.Pool.QueryRow(context.Background(),
		`SELECT attempts FROM timers WHERE kind = $1 AND subject_id = $2`, kind, subjectID).Scan(&attempts))
	return attempts
}

func TestConform_PipelineDeadLetter(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-194 a report that cannot be applied is retried by a step_advance timer", func(t *testing.T) {
		s := newTimerStack(t)
		run, first, allow := s.stuckPipeline(t)
		s.completeRun(t, first.JobRunID)

		require.Error(t, s.endStep(ctx, first, domain.RunStateCompleted, nil))

		due := s.timers(t)[store.TimerStepAdvance]
		require.Len(t, due, 1)
		assert.InDelta(t, 1, due[0], 0.9)
		assert.Equal(t, 1, s.attempts(t, store.TimerStepAdvance, first.ID))

		allow()
		require.Equal(t, 1, s.fire(t, store.TimerStepAdvance))

		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "first").Status)
		next := s.step(t, run.ID, "next")
		assert.Equal(t, domain.StepRunning, next.Status)
		assert.Equal(t, 1, s.jobRuns(t, next.ID))
		assert.Empty(t, s.timers(t)[store.TimerStepAdvance])
		assert.Empty(t, s.deadLetters(t))
	})

	t.Run("PIPE-194 after ten retries the event is a dead letter and other pipelines go on", func(t *testing.T) {
		s := newTimerStack(t)
		run, first, allow := s.stuckPipeline(t)
		s.completeRun(t, first.JobRunID)
		require.Error(t, s.endStep(ctx, first, domain.RunStateCompleted, nil))

		delays := make([]float64, 0, 9)
		for range 9 {
			require.Equal(t, 1, s.fire(t, store.TimerStepAdvance))
			delays = append(delays, s.timers(t)[store.TimerStepAdvance]...)
		}
		require.Empty(t, s.deadLetters(t), "nine retries are not the tenth")
		require.Len(t, delays, 9)
		for i, want := range []float64{2, 4, 8, 16, 32, 64, 128, 256, 300} {
			assert.InDelta(t, want, delays[i], 1, "delay before retry %d", i+2)
		}

		healthy := s.run(t, jobStep("only"))
		only := s.step(t, healthy.ID, "only")
		s.completeRun(t, only.JobRunID)
		require.NoError(t, s.endStep(ctx, only, domain.RunStateCompleted, nil))
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, healthy.ID))

		require.Equal(t, 1, s.fire(t, store.TimerStepAdvance))

		letters := s.deadLetters(t)
		require.Len(t, letters, 1)
		assert.Equal(t, string(store.TimerStepAdvance), letters[0].Kind)
		assert.Equal(t, first.ID, letters[0].SubjectID)
		assert.Equal(t, run.ID, letters[0].PipelineRunID)
		assert.Equal(t, s.project, letters[0].ProjectID)
		assert.Equal(t, 11, letters[0].Attempts, "the first try and ten retries")
		assert.Contains(t, letters[0].LastError, "run refused")
		assert.Empty(t, s.timers(t)[store.TimerStepAdvance])

		// Neither a repeated report nor the repair sweep brings it back.
		require.Error(t, s.endStep(ctx, first, domain.RunStateCompleted, nil))
		scheduled, err := s.queries.ScheduleStepRepairs(ctx, 0, 100)
		require.NoError(t, err)
		assert.Zero(t, scheduled)
		assert.Empty(t, s.timers(t)[store.TimerStepAdvance])
		orphans, err := s.queries.ListOrphanedStepRuns(ctx)
		require.NoError(t, err)
		assert.Empty(t, orphans)

		_, err = s.queries.ReplayPipelineDeadLetter(ctx, projectScope(t, testutil.ID("other")), letters[0].ID)
		require.ErrorIs(t, err, store.ErrPipelineDeadLetterNotFound, "another project cannot replay it")
		require.Len(t, s.deadLetters(t), 1)

		allow()
		replayed, err := s.queries.ReplayPipelineDeadLetter(ctx, projectScope(t, s.project), letters[0].ID)
		require.NoError(t, err)
		assert.Equal(t, letters[0].ID, replayed.ID)
		assert.Empty(t, s.deadLetters(t))
		assert.Zero(t, s.attempts(t, store.TimerStepAdvance, first.ID), "a replay starts a fresh count")

		_, err = s.queries.ReplayPipelineDeadLetter(ctx, projectScope(t, s.project), letters[0].ID)
		require.ErrorIs(t, err, store.ErrPipelineDeadLetterNotFound)

		require.Equal(t, 1, s.fire(t, store.TimerStepAdvance))
		next := s.step(t, run.ID, "next")
		assert.Equal(t, domain.StepRunning, next.Status)
		assert.Equal(t, 1, s.jobRuns(t, next.ID))
	})

	t.Run("PIPE-194 a sleep that keeps failing is a dead letter of its pipeline run", func(t *testing.T) {
		s := newTimerStack(t)
		blocked := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project}).ID
		run := s.run(t,
			domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600},
			domain.PipelineStep{StepRef: "next", StepType: domain.PipelineStepTypeJob, JobID: blocked, DependsOn: []string{"nap"}},
		)
		s.refuseRunsOf(t, blocked)
		_, err := s.db.Pool.Exec(ctx, `UPDATE timers SET attempts = 10 WHERE kind = 'sleep'`)
		require.NoError(t, err)

		require.Equal(t, 1, s.fire(t, store.TimerSleep))

		letters := s.deadLetters(t)
		require.Len(t, letters, 1)
		assert.Equal(t, string(store.TimerSleep), letters[0].Kind)
		assert.Equal(t, run.ID, letters[0].PipelineRunID)
		assert.Empty(t, s.timers(t)[store.TimerSleep])
		assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "nap").Status)
	})

	t.Run("DUR-005 an unreported step is found until its retry is scheduled", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("next", "first"))
		first := s.step(t, run.ID, "first")
		s.completeRun(t, first.JobRunID)

		orphans, err := s.queries.ListOrphanedStepRuns(ctx)
		require.NoError(t, err)
		require.Len(t, orphans, 1)
		require.NoError(t, s.queries.RetryStepAdvances(ctx, []string{first.ID}, 1, "boom", time.Minute))

		orphans, err = s.queries.ListOrphanedStepRuns(ctx)
		require.NoError(t, err)
		assert.Empty(t, orphans, "the timer owns the retry and its count")
		require.Equal(t, 1, s.fire(t, store.TimerStepAdvance))

		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "first").Status)
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "next").Status)
	})

	t.Run("DUR-005 the sweep repairs an ended step nobody counted and a ready step nobody started", func(t *testing.T) {
		s := newTimerStack(t)
		uncounted := s.run(t, jobStep("first"), jobStep("next", "first"))
		_, err := s.db.Pool.Exec(ctx,
			`UPDATE pipeline_step_runs SET status = 'completed', finished_at = now() WHERE id = $1`,
			s.step(t, uncounted.ID, "first").ID)
		require.NoError(t, err)
		unstarted := s.run(t, jobStep("first"), jobStep("next", "first"))
		_, err = s.db.Pool.Exec(ctx, `
			UPDATE pipeline_step_runs
			SET status = 'completed', finished_at = now(), advanced = true WHERE id = $1`,
			s.step(t, unstarted.ID, "first").ID)
		require.NoError(t, err)
		_, err = s.db.Pool.Exec(ctx, `UPDATE pipeline_step_runs SET deps_completed = deps_required WHERE id = $1`,
			s.step(t, unstarted.ID, "next").ID)
		require.NoError(t, err)

		scheduled, err := s.queries.ScheduleStepRepairs(ctx, 0, 100)
		require.NoError(t, err)
		require.EqualValues(t, 2, scheduled)
		require.Equal(t, 2, s.fire(t, store.TimerStepAdvance))

		assert.Equal(t, domain.StepRunning, s.step(t, uncounted.ID, "next").Status)
		assert.Equal(t, domain.StepRunning, s.step(t, unstarted.ID, "next").Status)
	})
}
