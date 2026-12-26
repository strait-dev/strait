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
	"strait/internal/testutil/tasks"
)

// spawned is a run in state that the run parent started by itself.
func (s *timerStack) spawned(t *testing.T, job *domain.Job, parent string, state domain.RunStateName) string {
	t.Helper()
	run := testutil.MustCreateRun(t, context.Background(), s.queries, job, &testutil.RunOpts{Status: &state})
	_, err := s.db.Pool.Exec(context.Background(), `UPDATE runs SET parent_run_id = $2 WHERE id = $1`, run.ID, parent)
	require.NoError(t, err)
	return run.ID
}

// spawnedBelow gives the job run of a step a child that has finished, with an unfinished one below it, and a
// child in another project.
func (s *timerStack) spawnedBelow(t *testing.T, runID, ref string) (done, below, foreign string) {
	t.Helper()
	ctx := context.Background()
	job := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
	elsewhere := testutil.ID("spawned-elsewhere")
	_, err := s.db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'elsewhere') ON CONFLICT DO NOTHING`, elsewhere)
	require.NoError(t, err)
	other := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &elsewhere})

	jobRun := s.step(t, runID, ref).JobRunID
	require.NotEmpty(t, jobRun)
	done = s.spawned(t, job, jobRun, domain.RunStateRunning)
	below = s.spawned(t, job, done, domain.RunStateQueued)
	foreign = s.spawned(t, other, jobRun, domain.RunStateQueued)
	require.NoError(t, s.queries.UpdateRunStatus(ctx, done, domain.RunStateRunning, domain.RunStateCompleted, nil))
	return done, below, foreign
}

// PIPE-313: the end of a pipeline run by a cancel, a failure or a timeout cancels the runs its steps started by
// themselves, also below a step that had finished. A run that completes leaves them.
func TestConform_PIPE313_TheEndOfAPipelineRunCancelsWhatItsStepsStarted(t *testing.T) {
	ctx := context.Background()
	steps := func() []domain.PipelineStep {
		return []domain.PipelineStep{jobStep("first"), jobStep("second", "first"), jobStep("beside")}
	}
	for _, end := range []struct {
		name string
		do   func(t *testing.T, s *timerStack, runID string)
		want domain.PipelineRunStatus
	}{
		{name: "a cancel", want: domain.WfStatusCanceled, do: func(t *testing.T, s *timerStack, runID string) {
			_, err := s.cancelRuns(ctx, runID)
			require.NoError(t, err)
		}},
		{name: "a failed step", want: domain.WfStatusFailed, do: func(t *testing.T, s *timerStack, runID string) {
			s.finish(t, runID, "second", domain.RunStateFailed, "")
		}},
		{name: "its timeout", want: domain.WfStatusTimedOut, do: func(t *testing.T, s *timerStack, runID string) {
			_, err := s.db.Pool.Exec(ctx, `INSERT INTO timers (kind, subject_id, project_id, fire_at)
				VALUES ('pipeline_timeout', $1, $2, now() - interval '1 second')`, runID, s.project)
			require.NoError(t, err)
			s.fire(t, store.TimerPipelineTimeout)
		}},
	} {
		t.Run("PIPE-313 "+end.name, func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, steps()...)
			_, belowDone, foreign := s.spawnedBelow(t, run.ID, "first")
			_, belowOpen, _ := s.spawnedBelow(t, run.ID, "beside")
			s.completeAndReport(t, run.ID, "first")

			end.do(t, s, run.ID)

			require.Equal(t, end.want, s.status(t, run.ID))
			assert.Equal(t, domain.RunStateCanceled, s.runState(t, belowDone), "below a step that had completed")
			assert.Equal(t, domain.RunStateCanceled, s.runState(t, belowOpen), "below a step that was open")
			assert.Equal(t, domain.RunStateQueued, s.runState(t, foreign), "a run of another project goes on")
		})
	}

	t.Run("PIPE-313 a failure under skip_dependents that ends the run with its last branch", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, withPolicy("bad", domain.SkipDependents), jobStep("next", "bad"), jobStep("other"))
		_, below, _ := s.spawnedBelow(t, run.ID, "other")
		s.finish(t, run.ID, "bad", domain.RunStateFailed, "")
		require.Equal(t, domain.RunStateQueued, s.runState(t, below), "the run goes on")

		s.completeAndReport(t, run.ID, "other")

		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		assert.Equal(t, domain.RunStateCanceled, s.runState(t, below))
	})

	t.Run("PIPE-313 a child pipeline run ends with what its steps started", func(t *testing.T) {
		s := newTimerStack(t)
		parent, child := s.parentAndChild(t)
		_, below, _ := s.spawnedBelow(t, child.ID, "work")
		_, err := s.cancelRuns(ctx, parent.ID)
		require.NoError(t, err)
		require.Equal(t, domain.WfStatusCanceled, s.status(t, child.ID))
		assert.Equal(t, domain.RunStateCanceled, s.runState(t, below))
	})

	t.Run("PIPE-313 a run that completes leaves them", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("only"))
		_, below, _ := s.spawnedBelow(t, run.ID, "only")
		s.completeAndReport(t, run.ID, "only")
		require.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
		assert.Equal(t, domain.RunStateQueued, s.runState(t, below))
	})
}

// PIPE-313: the cancel of a pipeline run and the end of a run below its step take the same rows. Neither waits for
// the other for good, and nothing unfinished is left.
func TestConform_PIPE313_ACancelBesideTheEndOfASpawnedRun(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	job := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
	for range 15 {
		run := s.run(t, jobStep("work"))
		child := s.spawned(t, job, s.step(t, run.ID, "work").JobRunID, domain.RunStateRunning)
		wg := tasks.New(t)
		wg.Go(func() {
			err := s.queries.UpdateRunStatus(ctx, child, domain.RunStateRunning, domain.RunStateCompleted,
				map[string]any{"finished_at": time.Now()})
			if err != nil {
				assert.ErrorIs(t, err, store.ErrRunConflict)
			}
		})
		wg.Go(func() {
			_, err := s.cancelRuns(ctx, run.ID)
			assert.NoError(t, err)
		})
		wg.Wait()
		assert.Equal(t, domain.WfStatusCanceled, s.status(t, run.ID))
		assert.Contains(t, []domain.RunStateName{domain.RunStateCompleted, domain.RunStateCanceled}, s.runState(t, child))
	}
}

// PIPE-314: a step whose child pipeline cannot start because the project is suspended waits, however long the
// suspension lasts, and starts once the project is active again.
func TestConform_PIPE314_AChildWaitsForASuspendedProject(t *testing.T) {
	s := newTimerStack(t)
	child := s.define(t, jobStep("c"))
	run := s.run(t, jobStep("first"), childStep("call", child, "first"))
	s.suspend(t, true)
	s.completeAndReport(t, run.ID, "first")

	assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "first").Status, "the result of the first step")
	waiting := s.step(t, run.ID, "call")
	require.Equal(t, domain.StepWaiting, waiting.Status)
	assert.Nil(t, waiting.StartedAt)
	assert.Empty(t, s.deadLetters(t), "after more tries than a failed event gets")

	s.suspend(t, false)
	s.settle(t)
	require.Equal(t, domain.StepRunning, s.step(t, run.ID, "call").Status, "the project is active again")
	s.completeAndReport(t, s.childOf(t, run.ID).ID, "c")
	assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
}
