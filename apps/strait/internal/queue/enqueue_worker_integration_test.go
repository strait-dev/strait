//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The insert decides the route of a worker run. The queue expects one from the job its caller read and sends the
// event with the insert when the two agree, so these tests are about what happens when they do not.
func TestEnqueueWorkerRun_Integration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	environment := func(t *testing.T, projectID, name string) string {
		t.Helper()
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)
		env := &domain.Environment{Name: name, Slug: name}
		require.NoError(t, mustStore(t).CreateEnvironment(ctx, scope, env))
		return env.ID
	}
	// setup returns a worker job of an environment whose route the queue has set up.
	setup := func(t *testing.T) (countedQueue, *domain.Job) {
		t.Helper()
		mustClean(t, ctx)
		projectID := testutil.ID("enqueue-worker-" + newID())
		job := mustCreateJob(t, ctx, mustStore(t), projectID)
		job.ExecutionMode, job.Queue, job.EnvironmentID = domain.ExecutionModeWorker, "gpu", environment(t, projectID, "first")
		_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET dispatch_mode = 'worker', queue_name = 'gpu', environment_id = $2::uuid
			WHERE id = $1::uuid`, job.ID, job.EnvironmentID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE job_versions SET dispatch_mode = 'worker', queue_name = 'gpu' WHERE job_id = $1::uuid`, job.ID)
		require.NoError(t, err)
		q := newCountedQueue(t, ctx, "", false)
		require.NoError(t, q.Enqueue(ctx, runs.NewRun(job, runs.Spec{})))
		return q, job
	}
	inTx := func(t *testing.T, q countedQueue, run *domain.JobRun) {
		t.Helper()
		tx, err := q.pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		require.NoError(t, q.EnqueueInTx(ctx, tx, run))
		require.NoError(t, tx.Commit(ctx))
	}
	// sentOnce checks that the run has one event and that it is on the route of a queue and an environment.
	sentOnce := func(t *testing.T, q countedQueue, run *domain.JobRun, queueName, environmentID string) {
		t.Helper()
		assert.EqualValues(t, 1, readyEvents(t, ctx, run.ID))
		ref := domain.WorkerQueueRef{ProjectID: run.ProjectID, QueueName: queueName, EnvironmentID: environmentID}
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			claimed, err := q.DequeueNForWorkerQueues(ctx, 1, []domain.WorkerQueueRef{ref})
			require.NoError(c, err)
			require.Len(c, claimed, 1)
			assert.Equal(c, run.ID, claimed[0].ID)
		}, 10*time.Second, 20*time.Millisecond)
	}

	t.Run("RUNS-523 a worker run and its ready event are one round trip", func(t *testing.T) {
		q, job := setup(t)
		run := runs.NewRun(job, runs.Spec{})
		trips := q.roundTrips(ctx, func(ctx context.Context) { require.NoError(t, q.Enqueue(ctx, run)) })
		assert.EqualValues(t, 1, trips)
		assert.EqualValues(t, 1, readyEvents(t, ctx, run.ID))
		assert.EqualValues(t, 2, runUsage(t, ctx, job.ProjectID))

		tx, err := q.pool.Begin(ctx)
		require.NoError(t, err)
		held := runs.NewRun(job, runs.Spec{})
		trips = q.roundTrips(ctx, func(ctx context.Context) { require.NoError(t, q.EnqueueInTx(ctx, tx, held)) })
		require.NoError(t, tx.Commit(ctx))
		assert.EqualValues(t, 1, trips, "in the transaction of a caller")
		assert.EqualValues(t, 1, readyEvents(t, ctx, held.ID))
	})

	t.Run("RUNS-523 a worker gets the run of the queue and environment it serves", func(t *testing.T) {
		q, job := setup(t)
		drain(t, ctx, q, domain.WorkerQueueRef{ProjectID: job.ProjectID, QueueName: "gpu", EnvironmentID: job.EnvironmentID})
		run := runs.NewRun(job, runs.Spec{})
		require.NoError(t, q.Enqueue(ctx, run))
		sentOnce(t, q, run, "gpu", job.EnvironmentID)
	})

	t.Run("RUNS-523 a run its canary sends to another worker queue has its one event there", func(t *testing.T) {
		q, job := setup(t)
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO job_versions (project_id, job_id, version, name, slug, endpoint_url, max_attempts, timeout_secs, dispatch_mode, queue_name, version_id)
			SELECT project_id, job_id, 2, name, slug, endpoint_url, max_attempts, timeout_secs, 'worker', 'big', gen_random_uuid()
			FROM job_versions WHERE job_id = $1::uuid AND version = 1`, job.ID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `
			INSERT INTO canary_deployments (job_id, project_id, source_version, target_version, traffic_pct, status)
			VALUES ($1::uuid, $2::uuid, 1, 2, 100, 'active')`, job.ID, job.ProjectID)
		require.NoError(t, err)

		alone := runs.NewRun(job, runs.Spec{})
		require.NoError(t, q.Enqueue(ctx, alone))
		assert.Equal(t, "big", alone.QueueName)
		sentOnce(t, q, alone, "big", job.EnvironmentID)

		held := runs.NewRun(job, runs.Spec{})
		inTx(t, q, held)
		sentOnce(t, q, held, "big", job.EnvironmentID)
		assert.EqualValues(t, 3, runUsage(t, ctx, job.ProjectID), "a statement that stored nothing counted nothing")
	})

	t.Run("RUNS-523 a job that moved to another environment since it was read has its event there", func(t *testing.T) {
		q, job := setup(t)
		moved := environment(t, job.ProjectID, "second")
		_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET environment_id = $2::uuid WHERE id = $1::uuid`, job.ID, moved)
		require.NoError(t, err)

		alone := runs.NewRun(job, runs.Spec{})
		require.NoError(t, q.Enqueue(ctx, alone))
		sentOnce(t, q, alone, "gpu", moved)
		held := runs.NewRun(job, runs.Spec{})
		inTx(t, q, held)
		sentOnce(t, q, held, "gpu", moved)
	})

	t.Run("RUNS-523 a run whose maker did not say its environment has its event on the right route", func(t *testing.T) {
		q, job := setup(t)
		drain(t, ctx, q, domain.WorkerQueueRef{ProjectID: job.ProjectID, QueueName: "gpu", EnvironmentID: job.EnvironmentID})
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, ExecutionMode: domain.ExecutionModeWorker}
		require.NoError(t, q.Enqueue(ctx, run))
		sentOnce(t, q, run, "gpu", job.EnvironmentID)
	})
}

// drain claims the one run that setup left on a route.
func drain(t *testing.T, ctx context.Context, q countedQueue, ref domain.WorkerQueueRef) {
	t.Helper()
	require.Eventually(t, func() bool {
		claimed, err := q.DequeueNForWorkerQueues(ctx, 1, []domain.WorkerQueueRef{ref})
		require.NoError(t, err)
		return len(claimed) == 1
	}, 10*time.Second, 20*time.Millisecond)
}
