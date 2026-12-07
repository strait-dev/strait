//go:build integration

package store_test

import (
	"context"
	"strconv"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJobCanaryRoutesNewRuns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	// A job with version 1 (three attempts, worker queue "old") and a current
	// version 2 (five attempts, queue "new").
	twoVersions := func(t *testing.T) (*domain.Job, store.ProjectScope) {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-job-canary"))
		_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET max_attempts = 3, queue_name = 'old', execution_mode = 'worker' WHERE id = $1`, job.ID)
		require.NoError(t, err)
		job.MaxAttempts = 5
		job.Queue = "new"
		require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
		require.Equal(t, 2, job.Version)
		scope, err := store.NewProjectScope(job.ProjectID)
		require.NoError(t, err)
		return job, scope
	}
	start := func(t *testing.T, job *domain.Job, key string) *domain.JobRun {
		t.Helper()
		run := baseRun(job, newID())
		run.JobVersion = job.Version
		run.QueueName = job.Queue
		run.IdempotencyKey = key
		if key == "" {
			require.NoError(t, q.CreateRun(ctx, run))
		} else {
			mustCreateKeyedRun(t, ctx, q, run)
		}
		return run
	}
	split := func(t *testing.T, job *domain.Job, scope store.ProjectScope, pct int) {
		t.Helper()
		require.NoError(t, q.CreateJobCanary(ctx, scope, &domain.CanaryDeployment{
			JobID: job.ID, SourceVersion: 1, TargetVersion: 2, TrafficPct: pct,
		}))
	}

	for _, pct := range []int{0, 10, 50, 100} {
		t.Run("RUNS-221 a "+strconv.Itoa(pct)+" percent split routes by the key", func(t *testing.T) {
			job, scope := twoVersions(t)
			split(t, job, scope, pct)

			for i := range 20 {
				key := "order-" + strconv.Itoa(i)
				run := start(t, job, key)

				want, attempts, queueName := 1, 3, "old"
				if domain.CanaryBucket(key) < pct {
					want, attempts, queueName = 2, 5, "new"
				}
				assert.Equal(t, want, run.JobVersion, key)
				assert.Equal(t, attempts, run.MaxAttempts, key)
				assert.Equal(t, queueName, run.QueueName, key)
			}
		})
	}

	t.Run("RUNS-221 an idempotent hit keeps the existing run whatever the split", func(t *testing.T) {
		job, scope := twoVersions(t)
		split(t, job, scope, 0)
		first := start(t, job, "order-1")
		_, err := q.SetJobCanaryTraffic(ctx, scope, job.ID, 99)
		require.NoError(t, err)

		duplicate := baseRun(job, newID())
		duplicate.IdempotencyKey = "order-1"
		require.ErrorIs(t, q.CreateRun(ctx, duplicate), domain.ErrIdempotencyConflict)

		existing, err := q.GetRunByIdempotencyKey(ctx, job.ID, "order-1")
		require.NoError(t, err)
		assert.Equal(t, first.ID, existing.ID)
		assert.Equal(t, 1, existing.JobVersion)
	})

	t.Run("a run that names its version is not rerouted", func(t *testing.T) {
		job, scope := twoVersions(t)
		split(t, job, scope, 0)
		run := baseRun(job, newID())
		run.JobVersion = 2
		run.VersionNamed = true

		require.NoError(t, q.CreateRun(ctx, run))

		assert.Equal(t, 2, run.JobVersion)
	})

	t.Run("a rollback keeps new runs on the source version until the job is edited", func(t *testing.T) {
		job, scope := twoVersions(t)
		split(t, job, scope, 100)
		before := start(t, job, "")
		require.Equal(t, 2, before.JobVersion)

		canary, err := q.RollBackJobCanary(ctx, scope, job.ID)
		require.NoError(t, err)
		assert.Equal(t, "rolled_back", canary.Status)
		assert.Equal(t, 1, start(t, job, "").JobVersion)

		kept, err := q.GetRun(ctx, before.ID)
		require.NoError(t, err)
		assert.Equal(t, 2, kept.JobVersion, "a run already started keeps its version")

		require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
		assert.Equal(t, 3, start(t, job, "").JobVersion)
	})

	t.Run("a completed canary leaves new runs on the current version", func(t *testing.T) {
		job, scope := twoVersions(t)
		split(t, job, scope, 0)

		canary, err := q.SetJobCanaryTraffic(ctx, scope, job.ID, 100)
		require.NoError(t, err)

		assert.Equal(t, "completed", canary.Status)
		assert.Equal(t, 2, start(t, job, "").JobVersion)
		_, err = q.SetJobCanaryTraffic(ctx, scope, job.ID, 10)
		require.ErrorIs(t, err, store.ErrCanaryNotFound)
	})

	t.Run("one running canary per job, of versions the job has, in its project", func(t *testing.T) {
		job, scope := twoVersions(t)
		other, err := store.NewProjectScope(testutil.ID("project-job-canary-other"))
		require.NoError(t, err)

		require.ErrorIs(t, q.CreateJobCanary(ctx, other, &domain.CanaryDeployment{
			JobID: job.ID, SourceVersion: 1, TargetVersion: 2,
		}), store.ErrJobVersionNotFound)
		require.ErrorIs(t, q.CreateJobCanary(ctx, scope, &domain.CanaryDeployment{
			JobID: job.ID, SourceVersion: 9, TargetVersion: 2,
		}), store.ErrJobVersionNotFound)
		split(t, job, scope, 10)
		require.ErrorIs(t, q.CreateJobCanary(ctx, scope, &domain.CanaryDeployment{
			JobID: job.ID, SourceVersion: 1, TargetVersion: 2,
		}), store.ErrCanaryAlreadyActive)

		_, err = q.GetLatestJobCanary(ctx, other, job.ID)
		require.ErrorIs(t, err, store.ErrCanaryNotFound)
		_, err = q.RollBackJobCanary(ctx, other, job.ID)
		require.ErrorIs(t, err, store.ErrCanaryNotFound)
	})
}
