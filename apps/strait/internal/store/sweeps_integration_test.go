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

// finishedKeyedRun stores a completed run with an idempotency key.
func finishedKeyedRun(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job, key string, finishedAgo time.Duration) *domain.JobRun {
	t.Helper()
	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	run.IdempotencyKey = key
	require.NoError(t, q.CreateRun(ctx, run))
	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
		map[string]any{"finished_at": time.Now().Add(-finishedAgo)}))
	return run
}

func sweepExec(t *testing.T, ctx context.Context, query string, args ...any) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, query, args...)
	require.NoError(t, err)
}

func sweepCount(t *testing.T, ctx context.Context, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(ctx, query, args...).Scan(&n))
	return n
}

func TestSweepWindows(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	system := store.NewSystemScope("sweep_test")

	t.Run("DB-078 a run inside its key window is kept whatever the retention says", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-db-078"))
		inside := finishedKeyedRun(t, ctx, q, job, "inside", store.SweepKeyWindow-time.Minute)
		past := finishedKeyedRun(t, ctx, q, job, "past", store.SweepKeyWindow+time.Minute)

		deleted, err := retainFor(ctx, q, job.ProjectID, 0)

		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
		assert.True(t, runExists(t, ctx, inside.ID))
		assert.False(t, runExists(t, ctx, past.ID))
		first, err := q.GetRunByIdempotencyKey(ctx, job.ID, "inside")
		require.NoError(t, err)
		require.NotNil(t, first)
		assert.Equal(t, inside.ID, first.ID, "a key inside its window answers with the first run")
	})

	t.Run("RUNS-262 a run its job still deduplicates or rate limits against is kept", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-runs-262-windows")
		dedup, limited := mustCreateJob(t, ctx, q, project), mustCreateJob(t, ctx, q, project)
		plain := mustCreateJob(t, ctx, q, project)
		sweepExec(t, ctx, `UPDATE jobs SET dedup_window_secs = 20 * 86400 WHERE id = $1`, dedup.ID)
		sweepExec(t, ctx, `UPDATE jobs SET rate_limit_max = 5, rate_limit_window_secs = 20 * 86400 WHERE id = $1`, limited.ID)
		kept := make([]string, 0, 2)
		for _, job := range []*domain.Job{dedup, limited} {
			run := finishedKeyedRun(t, ctx, q, job, newID(), 10*24*time.Hour)
			sweepExec(t, ctx, `UPDATE runs SET created_at = now() - interval '10 days' WHERE id = $1`, run.ID)
			kept = append(kept, run.ID)
		}
		gone := finishedKeyedRun(t, ctx, q, plain, newID(), 10*24*time.Hour)

		deleted, err := retainFor(ctx, q, dedup.ProjectID, 7*24*time.Hour)

		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
		assert.False(t, runExists(t, ctx, gone.ID))
		for _, id := range kept {
			assert.True(t, runExists(t, ctx, id))
		}
	})

	t.Run("DB-078 expired keys and entries are swept and live ones stay", func(t *testing.T) {
		mustClean(t, ctx)
		project, job := testutil.ID("project-db-078-keys"), newID()
		sweepExec(t, ctx, `DELETE FROM idempotency_keys`)
		sweepExec(t, ctx, `DELETE FROM job_run_idempotency`)
		for key, offset := range map[string]time.Duration{"expired": -time.Minute, "live": time.Minute} {
			sweepExec(t, ctx, `INSERT INTO idempotency_keys (project_id, key, expires_at) VALUES ($1, $2, $3)`,
				project, key, time.Now().Add(offset))
			sweepExec(t, ctx, `INSERT INTO job_run_idempotency (job_id, idempotency_key, run_id, expires_at) VALUES ($1, $2, $3, $4)`,
				job, key, newID(), time.Now().Add(offset))
		}
		sweepExec(t, ctx, `INSERT INTO job_run_idempotency (job_id, idempotency_key, run_id, expires_at) VALUES ($1, 'no-expiry', $2, NULL)`,
			job, newID())

		_, err := q.SweepExpiredKeys(ctx, system)

		require.NoError(t, err)
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM idempotency_keys`))
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM idempotency_keys WHERE key = 'live'`))
		assert.Equal(t, 2, sweepCount(t, ctx, `SELECT count(*) FROM job_run_idempotency`))
		assert.Zero(t, sweepCount(t, ctx, `SELECT count(*) FROM job_run_idempotency WHERE idempotency_key = 'expired'`))
	})

	t.Run("DB-078 ready-event rows of an unfinished run are never swept", func(t *testing.T) {
		mustClean(t, ctx)
		sweepExec(t, ctx, `DELETE FROM strait_pgque_ready_events`)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-db-078-engine"))
		queued := baseRun(job, newID())
		queued.Status = domain.RunStateQueued
		require.NoError(t, q.CreateRun(ctx, queued))
		inside := finishedKeyedRun(t, ctx, q, job, "a", store.SweepEngineWindow-time.Hour)
		past := finishedKeyedRun(t, ctx, q, job, "b", store.SweepEngineWindow+time.Minute)
		gone := newID()
		sweepExec(t, ctx, `DELETE FROM strait_pgque_ready_events`)
		for _, id := range []string{queued.ID, inside.ID, past.ID, gone} {
			sweepExec(t, ctx, `INSERT INTO strait_pgque_ready_events (run_id, ready_generation, emitted_at)
				VALUES ($1, 1, now() - interval '30 days')`, id)
		}

		deleted, err := q.SweepReadyEvents(ctx, system, 100)

		require.NoError(t, err)
		assert.EqualValues(t, 2, deleted)
		for id, want := range map[string]int{queued.ID: 1, inside.ID: 1, past.ID: 0, gone: 0} {
			assert.Equal(t, want, sweepCount(t, ctx, `SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = $1`, id))
		}
	})

	t.Run("a run of an unfinished pipeline run is kept", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-sweep-pipeline"))
		run := finishedKeyedRun(t, ctx, q, job, "step", 40*24*time.Hour)
		workflow, step, pipelineRun, stepRun := newID(), newID(), newID(), newID()
		sweepExec(t, ctx, `INSERT INTO workflows (id, project_id, name, slug) VALUES ($1, $2, 'flow', $3)`, workflow, job.ProjectID, workflow)
		sweepExec(t, ctx, `INSERT INTO workflow_steps (id, workflow_id, step_ref) VALUES ($1, $2, 'a')`, step, workflow)
		sweepExec(t, ctx, `INSERT INTO workflow_runs (id, workflow_id, project_id, status) VALUES ($1, $2, $3, 'running')`,
			pipelineRun, workflow, job.ProjectID)
		sweepExec(t, ctx, `INSERT INTO workflow_step_runs (id, workflow_run_id, workflow_step_id, step_ref) VALUES ($1, $2, $3, 'a')`,
			stepRun, pipelineRun, step)
		sweepExec(t, ctx, `UPDATE runs SET workflow_step_run_id = $2 WHERE id = $1`, run.ID, stepRun)

		deleted, err := retainFor(ctx, q, job.ProjectID, 30*24*time.Hour)
		require.NoError(t, err)
		assert.Zero(t, deleted)

		sweepExec(t, ctx, `UPDATE workflow_runs SET status = 'completed' WHERE id = $1`, pipelineRun)
		deleted, err = retainFor(ctx, q, job.ProjectID, 30*24*time.Hour)
		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
	})

	t.Run("run retention waits for an event the export has not taken", func(t *testing.T) {
		mustClean(t, ctx)
		sweepExec(t, ctx, `DELETE FROM event_outbox`)
		project := testutil.ID("project-sweep-lag")
		sweepExec(t, ctx, `INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload, created_at, published_at)
			VALUES ($1, 'run.completed', 'run', 'r', '{}', now() - interval '7 hours', now())`, project)
		before := time.Now().Add(-6 * time.Hour)

		lagging, err := q.AnalyticsExportLagging(ctx, system, before)
		require.NoError(t, err)
		assert.True(t, lagging)

		sweepExec(t, ctx, `UPDATE event_outbox SET exported_at = now()`)
		lagging, err = q.AnalyticsExportLagging(ctx, system, before)
		require.NoError(t, err)
		assert.False(t, lagging)
	})

	t.Run("RUNS-258 the dead-letter setting is stored, read back and cleared", func(t *testing.T) {
		mustClean(t, ctx)
		scope, err := store.NewProjectScope(testutil.ID("project-runs-258-setting"))
		require.NoError(t, err)
		days := func() int {
			settings, err := q.GetProjectSettings(ctx, scope)
			require.NoError(t, err)
			return settings.RetentionDeadLetterDays
		}
		assert.Zero(t, days())

		require.NoError(t, q.UpdateProjectSettings(ctx, scope, domain.ProjectSettingsPatch{RetentionDeadLetterDays: new(90)}))
		assert.Equal(t, 90, days())
		require.NoError(t, q.UpdateProjectSettings(ctx, scope, domain.ProjectSettingsPatch{RetentionRunsDays: new(7)}))
		assert.Equal(t, 90, days(), "a patch that does not name it keeps it")
		require.NoError(t, q.UpdateProjectSettings(ctx, scope, domain.ProjectSettingsPatch{RetentionDeadLetterDays: new(0)}))
		assert.Zero(t, days())
	})

	t.Run("RUNS-258 age-out does not hide a dead letter inside the project's own window", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-258-mask"))
		sweepExec(t, ctx, `INSERT INTO project_settings (project_id, retention_dead_letter_days) VALUES ($1, 90)`, job.ProjectID)
		insert := func(ago string) string {
			id := newID()
			sweepExec(t, ctx, `INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, finished_at, failure_reason)
				VALUES ($1, $2, $3, 'dead_letter', 1, 'manual', now() - $4::interval, 'job_error')`, id, job.ID, job.ProjectID, ago)
			return id
		}
		inside, past := insert("60 days"), insert("91 days")

		_, err := q.MaskOldDLQRows(ctx, 30*24*time.Hour, 100)

		require.NoError(t, err)
		masked := func(id string) int {
			return sweepCount(t, ctx, `SELECT count(*) FROM runs WHERE id = $1 AND visible_until IS NOT NULL`, id)
		}
		assert.Zero(t, masked(inside))
		assert.Equal(t, 1, masked(past))
	})

	t.Run("a sweep needs a system scope", func(t *testing.T) {
		_, err := q.SweepReadyEvents(ctx, store.SystemScope{}, 1)
		assert.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.ListRetentionProjects(ctx, store.SystemScope{})
		assert.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.ListPurgeableProjects(ctx, store.SystemScope{}, time.Now())
		assert.ErrorIs(t, err, store.ErrMissingScope)
	})
}
