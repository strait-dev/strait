//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// BenchmarkJobRunStats is what one relay pass spends on the rollup, 166 finished runs of 50 jobs, each with a
// month of history, and what a sweep of that history costs when nothing in it is due.
func BenchmarkJobRunStats(b *testing.B) {
	ctx := context.Background()
	require.NoError(b, testDB.CleanTables(ctx))
	q := store.New(testDB.Pool)
	system := store.NewSystemScope("fold-bench")
	now := time.Now()
	took := time.Second

	jobs := make([]*domain.Job, 50)
	for i := range jobs {
		jobs[i] = mustCreateJob(b, ctx, q, testutil.ID("fold-bench"))
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO run_stats (project_id, job_id, span_secs, bucket, outcome, latency_bin, runs,
				duration_secs_sum, duration_secs_min, duration_secs_max)
			SELECT $1, $2, w.span, w.newest - make_interval(secs => w.span * n), 'completed', bin, 1, 1, 1, 1
			FROM (VALUES (300, date_bin('5 minutes', now(), '2000-01-01'), 580), (3600, date_trunc('hour', now()), 740))
				AS w(span, newest, buckets)
			CROSS JOIN LATERAL generate_series(1, w.buckets) n CROSS JOIN generate_series(1, 4) bin`,
			jobs[i].ProjectID, jobs[i].ID)
		require.NoError(b, err)
	}
	_, err := testDB.Pool.Exec(ctx, `ANALYZE run_stats`)
	require.NoError(b, err)

	samples := make([]store.JobRunSample, 166)
	for i := range samples {
		job := jobs[i%len(jobs)]
		samples[i] = store.JobRunSample{
			ProjectID: job.ProjectID, JobID: job.ID, CreatedAt: now, State: domain.RunStateCompleted, Duration: &took,
		}
	}
	b.Run("fold", func(b *testing.B) {
		for b.Loop() {
			require.NoError(b, q.FoldJobRunStats(ctx, system, samples))
		}
	})
	b.Run("sweep-none-due", func(b *testing.B) {
		for b.Loop() {
			deleted, err := q.SweepJobRunStats(ctx, system, 5000)
			require.NoError(b, err)
			require.Zero(b, deleted)
		}
	})
}
