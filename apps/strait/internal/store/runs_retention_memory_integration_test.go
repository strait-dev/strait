//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// endedRun stores a run created createdAgo in the past that ended finishedAgo in the past.
func endedRun(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job, createdAgo, finishedAgo time.Duration) *domain.JobRun {
	t.Helper()
	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	require.NoError(t, q.CreateRun(ctx, run))
	_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET created_at = $2 WHERE id = $1`, run.ID, time.Now().Add(-createdAgo))
	require.NoError(t, err)
	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
		map[string]any{"finished_at": time.Now().Add(-finishedAgo)}))
	return run
}

func runExists(t *testing.T, ctx context.Context, id string) bool {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE id = $1`, id).Scan(&n))
	return n > 0
}

// retainFor deletes up to one batch of a project's runs that finished more than
// age ago, whatever their state.
func retainFor(ctx context.Context, q *store.Queries, projectID string, age time.Duration) (int64, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return 0, err
	}
	cutoff := time.Now().Add(-age)
	return q.DeleteRetainedRuns(ctx, scope, store.RunRetentionCutoffs{Finished: cutoff, DeadLetter: cutoff}, 500)
}

func TestRunsRetentionAndMemory(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	const day = 24 * time.Hour

	t.Run("RUNS-256 a run that waited longer than the retention is kept for the full retention from its finish time", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-256"))

		waitedThenFinishedNow := endedRun(t, ctx, q, job, 100*day, 0)
		finishedLongAgo := endedRun(t, ctx, q, job, 100*day, 40*day)

		deleted, err := retainFor(ctx, q, job.ProjectID, 30*day)
		require.NoError(t, err)

		assert.EqualValues(t, 1, deleted)
		assert.True(t, runExists(t, ctx, waitedThenFinishedNow.ID), "retention counts from finished_at, not created_at")
		assert.False(t, runExists(t, ctx, finishedLongAgo.ID))
	})

	t.Run("RUNS-261 a repeated or interrupted retention pass leaves no orphan rows and the next pass finishes", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-261"))
		old := make([]*domain.JobRun, 0, 5)
		for range 5 {
			old = append(old, endedRun(t, ctx, q, job, 100*day, 40*day))
		}
		kept := endedRun(t, ctx, q, job, 100*day, 0)

		interrupted, cancel := context.WithCancel(ctx)
		cancel()
		_, err := retainFor(interrupted, q, job.ProjectID, 30*day)
		require.Error(t, err, "a pass that is cut off reports it")
		for _, run := range old {
			assert.True(t, runExists(t, ctx, run.ID), "a cut-off pass deletes nothing")
		}

		deleted, err := retainFor(ctx, q, job.ProjectID, 30*day)
		require.NoError(t, err)
		assert.EqualValues(t, len(old), deleted, "the next pass finishes the work")

		again, err := retainFor(ctx, q, job.ProjectID, 30*day)
		require.NoError(t, err)
		assert.Zero(t, again, "a repeated pass deletes nothing twice")

		for _, table := range []string{"run_attempts", "run_slots", "run_events"} {
			var orphans int
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT count(*) FROM `+table+` c WHERE NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = c.run_id)`).Scan(&orphans))
			assert.Zero(t, orphans, "%s has no row for a deleted run", table)
		}
		assert.True(t, runExists(t, ctx, kept.ID))
	})

	t.Run("RUNS-248 the sweep deletes expired memory and keeps keys without a TTL", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-248"))
		insert := func(key string, expires *time.Time) {
			_, err := testDB.Pool.Exec(ctx, `
				INSERT INTO job_memory (job_id, project_id, memory_key, value, size_bytes, ttl_expires_at)
				VALUES ($1, $2, $3, '"v"', 3, $4)`, job.ID, job.ProjectID, key, expires)
			require.NoError(t, err)
		}
		past, future := time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
		farFuture := time.Now().Add(100 * 365 * day)
		insert("expired", &past)
		insert("fresh", &future)
		insert("max-ttl", &farFuture)
		insert("no-ttl", nil)

		deleted, err := q.DeleteExpiredJobMemory(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)

		left, err := q.ListJobMemory(ctx, scopedProject(job.ProjectID), job.ID)
		require.NoError(t, err)
		keys := make([]string, 0, len(left))
		for _, mem := range left {
			keys = append(keys, mem.MemoryKey)
		}
		assert.ElementsMatch(t, []string{"fresh", "max-ttl", "no-ttl"}, keys)
	})

	t.Run("RUNS-251 memory is deleted with its job and another job's memory stays", func(t *testing.T) {
		mustClean(t, ctx)
		doomed := mustCreateJob(t, ctx, q, testutil.ID("project-runs-251"))
		other := mustCreateJob(t, ctx, q, testutil.ID("project-runs-251"))
		for _, job := range []*domain.Job{doomed, other} {
			require.NoError(t, q.UpsertJobMemory(ctx, scopedProject(job.ProjectID), &domain.JobMemory{
				JobID: job.ID, ProjectID: job.ProjectID, MemoryKey: "k", Value: []byte(`"v"`), SizeBytes: 3,
			}))
		}

		require.NoError(t, q.DeleteJob(ctx, scopedProject(doomed.ProjectID), doomed.ID))

		gone, err := q.ListJobMemory(ctx, scopedProject(doomed.ProjectID), doomed.ID)
		require.NoError(t, err)
		assert.Empty(t, gone)
		kept, err := q.ListJobMemory(ctx, scopedProject(other.ProjectID), other.ID)
		require.NoError(t, err)
		assert.Len(t, kept, 1)
	})
}
