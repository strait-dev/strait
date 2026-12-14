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

func TestReleaseDependentsDecidesEachRun(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-228 a finished job releases exactly the runs whose dependencies are met", func(t *testing.T) {
		s := newTimerStack(t)
		newJob := func() *domain.Job {
			return testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
		}
		upstream, silent := newJob(), newJob()
		create := func(job *domain.Job, state domain.RunStateName, key, dependencyKey string, finishedAgo time.Duration) *domain.JobRun {
			run := testutil.BuildRun(job, &testutil.RunOpts{Status: &state})
			run.IdempotencyKey = key
			if dependencyKey != "" {
				run.Metadata = map[string]string{"dependency_key": dependencyKey}
			}
			if state.IsFinal() {
				finished := time.Now().Add(-finishedAgo)
				run.FinishedAt = &finished
			}
			require.NoError(t, s.queries.CreateRun(ctx, run))
			return run
		}
		waiting := func(condition, key, dependencyKey string, alsoOn ...*domain.Job) *domain.JobRun {
			job := newJob()
			for _, dependsOn := range append(alsoOn, upstream) {
				require.NoError(t, s.queries.CreateJobDependency(ctx,
					&domain.JobDependency{JobID: job.ID, DependsOnJobID: dependsOn.ID, Condition: condition}))
			}
			return create(job, domain.RunStateWaiting, key, dependencyKey, 0)
		}

		// The runs of upstream that a key picks failed before the last one completed.
		create(upstream, domain.RunStateFailed, "keyed", "", time.Hour)
		create(upstream, domain.RunStateCompleted, "", "batch", 2*time.Hour)
		create(upstream, domain.RunStateCanceled, "", "dropped", 3*time.Hour)
		done := create(upstream, domain.RunStateCompleted, "", "", 0)

		released := map[string]*domain.JobRun{
			"completed":           waiting("completed", "", ""),
			"any":                 waiting("any", "", ""),
			"failed with its key": waiting("failed", "keyed", ""),
			"dependency key":      waiting("completed", "", "batch"),
			"key over dependency": waiting("failed", "keyed", "batch"),
			"any with a cancel":   waiting("any", "", "dropped"),
		}
		held := map[string]*domain.JobRun{
			"failed":                      waiting("failed", "", ""),
			"completed with its key":      waiting("completed", "keyed", ""),
			"a key no run has":            waiting("any", "unknown", ""),
			"a dependency key no run has": waiting("any", "", "unknown"),
			"failed on a cancel":          waiting("failed", "", "dropped"),
			"a second job not ended":      waiting("completed", "", "", silent),
		}

		require.NoError(t, s.callback.OnJobRunTerminal(ctx, done))

		for name, run := range released {
			assert.Equal(t, domain.RunStateQueued, s.runState(t, run.ID), name)
		}
		for name, run := range held {
			assert.Equal(t, domain.RunStateWaiting, s.runState(t, run.ID), name)
		}
	})
}

// waitingOn creates a waiting run of a new job that depends on jobID under condition.
func (s *timerStack) waitingOn(t *testing.T, jobID, condition string) *domain.JobRun {
	t.Helper()
	ctx := context.Background()
	job := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
	require.NoError(t, s.queries.CreateJobDependency(ctx,
		&domain.JobDependency{JobID: job.ID, DependsOnJobID: jobID, Condition: condition}))
	state := domain.RunStateWaiting
	run := testutil.BuildRun(job, &testutil.RunOpts{Status: &state})
	require.NoError(t, s.queries.CreateRun(ctx, run))
	return run
}

func TestEndRunsReleasesJobDependents(t *testing.T) {
	ctx := context.Background()

	for _, end := range []struct {
		name string
		end  func(t *testing.T, s *timerStack, pipelineRunID string)
	}{
		{name: "a cancel", end: func(t *testing.T, s *timerStack, pipelineRunID string) {
			_, err := s.cancelRuns(ctx, pipelineRunID)
			require.NoError(t, err)
		}},
		{name: "a run timeout", end: func(t *testing.T, s *timerStack, _ string) {
			require.Equal(t, 1, s.fire(t, store.TimerPipelineTimeout))
		}},
	} {
		t.Run("PIPE-238 a job run canceled by "+end.name+" of its pipeline releases what waits for any end of it", func(t *testing.T) {
			s := newTimerStack(t)
			wf := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
			testutil.MustCreatePipelineStep(t, ctx, s.queries, wf.ID, &testutil.PipelineStepOpts{JobID: &s.jobID})
			_, err := s.db.Pool.Exec(ctx, `UPDATE pipelines SET timeout_secs = 900 WHERE id = $1`, wf.ID)
			require.NoError(t, err)
			require.NoError(t, s.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
			run, err := s.engine.TriggerPipeline(ctx, wf.ID, s.project, nil, domain.TriggerManual, nil, nil)
			require.NoError(t, err)
			released, held := s.waitingOn(t, s.jobID, "any"), s.waitingOn(t, s.jobID, "completed")

			end.end(t, s, run.ID)

			assert.Equal(t, domain.RunStateQueued, s.runState(t, released.ID))
			assert.Equal(t, domain.RunStateWaiting, s.runState(t, held.ID))
		})
	}
}
