//go:build integration

package workflow_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
