//go:build integration

package store_test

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

func TestJobRunStatsOnPostgres(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	system := store.NewSystemScope("job-run-stats-test")

	sample := func(job *domain.Job, createdAt time.Time, state domain.RunStateName, secs float64) store.JobRunSample {
		duration := time.Duration(secs * float64(time.Second))
		return store.JobRunSample{
			ProjectID: job.ProjectID, JobID: job.ID, CreatedAt: createdAt, State: state, Duration: &duration,
		}
	}
	rowCount := func(t *testing.T, jobID string) (n int) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM run_stats WHERE job_id = $1`, jobID).Scan(&n))
		return n
	}

	t.Run("INS-052 two folds add up", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("job-run-stats-add"))
		now := time.Now()

		require.NoError(t, q.FoldJobRunStats(ctx, system, []store.JobRunSample{
			sample(job, now, domain.RunStateCompleted, 10),
		}))
		require.NoError(t, q.FoldJobRunStats(ctx, system, []store.JobRunSample{
			sample(job, now, domain.RunStateCompleted, 10),
			sample(job, now, domain.RunStateFailed, 40),
		}))

		stats, err := q.GetJobHealthStats(ctx, job.ID, now.Add(-time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 3, stats.TotalRuns)
		assert.Equal(t, 2, stats.CompletedRuns)
		assert.Equal(t, 1, stats.FailedRuns)
		assert.InDelta(t, 20, stats.AvgDurationSecs, 1e-9)
		assert.InDelta(t, 37, stats.P95DurationSecs, 1e-9)
		assert.InDelta(t, 39.4, stats.P99DurationSecs, 1e-9)
	})

	t.Run("INS-052 the sweep removes the rows past the retention of their width", func(t *testing.T) {
		mustClean(t, ctx)
		kept := mustCreateJob(t, ctx, q, testutil.ID("job-run-stats-kept"))
		gone := mustCreateJob(t, ctx, q, testutil.ID("job-run-stats-gone"))
		now := time.Now()
		require.NoError(t, q.FoldJobRunStats(ctx, system, []store.JobRunSample{
			sample(kept, now, domain.RunStateCompleted, 1),
			sample(kept, now.Add(-47*time.Hour), domain.RunStateCompleted, 1),
			sample(kept, now.Add(-30*24*time.Hour), domain.RunStateCompleted, 1),
			sample(gone, now, domain.RunStateCompleted, 1),
			sample(gone, now, domain.RunStateFailed, 1),
		}))
		require.Equal(t, 5, rowCount(t, kept.ID))
		_, err := testDB.Pool.Exec(ctx, `
			UPDATE run_stats SET bucket = bucket - CASE span_secs
				WHEN 300 THEN interval '51 hours' ELSE interval '32 days' END
			WHERE job_id = $1`, gone.ID)
		require.NoError(t, err)

		var deleted []int64
		for range 3 {
			n, err := q.SweepJobRunStats(ctx, system, 3)
			require.NoError(t, err)
			deleted = append(deleted, n)
		}

		assert.Equal(t, []int64{3, 1, 0}, deleted)
		assert.Equal(t, 5, rowCount(t, kept.ID))
		assert.Zero(t, rowCount(t, gone.ID))
	})

	t.Run("INS-052 the sweep needs a system scope", func(t *testing.T) {
		_, err := q.SweepJobRunStats(ctx, store.SystemScope{}, 1)
		require.Error(t, err)
	})

	t.Run("INS-052 many windows are answered in the order asked", func(t *testing.T) {
		mustClean(t, ctx)
		busy := mustCreateJob(t, ctx, q, testutil.ID("job-run-stats-windows"))
		idle := mustCreateJob(t, ctx, q, testutil.ID("job-run-stats-windows"))
		now := time.Now()
		require.NoError(t, q.FoldJobRunStats(ctx, system, []store.JobRunSample{
			sample(busy, now.Add(-30*time.Minute), domain.RunStateCompleted, 1),
			sample(busy, now.Add(-5*time.Hour), domain.RunStateCompleted, 1),
			sample(busy, now.Add(-20*24*time.Hour), domain.RunStateCompleted, 1),
		}))

		stats, err := q.GetJobHealthStatsForWindows(ctx, []store.JobStatsWindow{
			{JobID: busy.ID, Since: now.Add(-time.Hour)},
			{JobID: idle.ID, Since: now.Add(-time.Hour)},
			{JobID: busy.ID, Since: now.Add(-24 * time.Hour)},
			{JobID: newID(), Since: now.Add(-24 * time.Hour)},
			{JobID: busy.ID, Since: now.Add(-30 * 24 * time.Hour)},
		})

		require.NoError(t, err)
		totals := make([]int, len(stats))
		for i, s := range stats {
			totals[i] = s.TotalRuns
		}
		assert.Equal(t, []int{1, 0, 2, 0, 3}, totals)
		assert.InDelta(t, -1, stats[1].HealthScore, 1e-9)
	})

	t.Run("INS-052 health is read without touching runs", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("job-run-stats-no-runs"))
		locked, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = locked.Rollback(ctx) }()
		_, err = locked.Exec(ctx, `LOCK TABLE runs IN ACCESS EXCLUSIVE MODE`)
		require.NoError(t, err)

		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err = q.GetJobHealthStats(readCtx, job.ID, time.Now().Add(-24*time.Hour))
		require.NoError(t, err)
		_, err = q.GetJobHealthStats(readCtx, job.ID, time.Now().Add(-30*24*time.Hour))
		require.NoError(t, err)
	})

	t.Run("INS-052 one project cannot read the rollup of another", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("job-run-stats-owner"))
		other := testutil.ID("job-run-stats-other")
		require.NoError(t, q.FoldJobRunStats(ctx, system, []store.JobRunSample{
			sample(job, time.Now(), domain.RunStateCompleted, 1),
		}))
		since := time.Now().Add(-time.Hour)

		for project, want := range map[string]int{job.ProjectID: 1, other: 0} {
			runAsProject(t, ctx, project, false, func(scoped *store.Queries) {
				stats, err := scoped.GetJobHealthStats(ctx, job.ID, since)
				require.NoError(t, err)
				assert.Equal(t, want, stats.TotalRuns, "project %s", project)
			})
		}
		runAsProject(t, ctx, other, false, func(scoped *store.Queries) {
			err := scoped.FoldJobRunStats(ctx, system, []store.JobRunSample{
				sample(job, time.Now(), domain.RunStateCompleted, 1),
			})
			assert.Error(t, err)
		})
	})
}
