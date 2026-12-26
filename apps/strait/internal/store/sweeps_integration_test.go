//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// finishedKeyedRun stores a completed run with an idempotency key.
func finishedKeyedRun(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job, key string, finishedAgo time.Duration) *domain.JobRun {
	t.Helper()
	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	run.IdempotencyKey = key
	mustCreateKeyedRun(t, ctx, q, run)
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
		job := mustCreateJob(t, ctx, q, testutil.ID("project-db-078-keys"))
		project := job.ProjectID
		sweepExec(t, ctx, `DELETE FROM idempotency_keys`)
		sweepExec(t, ctx, `DELETE FROM trigger_keys`)
		addKey := func(key, runID string, expiresAt time.Time) {
			sweepExec(t, ctx, `INSERT INTO trigger_keys (project_id, scope_kind, scope_id, key, run_id, expires_at)
				VALUES ($1, 'job', $2, $3, $4, $5)`, project, job.ID, key, runID, expiresAt)
		}
		for key, offset := range map[string]time.Duration{"expired": -time.Minute, "live": time.Minute} {
			sweepExec(t, ctx, `INSERT INTO idempotency_keys (project_id, key, expires_at) VALUES ($1, $2, $3)`,
				project, key, time.Now().Add(offset))
			addKey(key, newID(), time.Now().Add(offset))
		}
		unfinished := baseRun(job, newID())
		unfinished.Status = domain.RunStateQueued
		require.NoError(t, q.CreateRun(ctx, unfinished))
		addKey("unfinished", unfinished.ID, time.Now().Add(-time.Minute))

		_, err := q.SweepExpiredKeys(ctx, system)

		require.NoError(t, err)
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM idempotency_keys`))
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM idempotency_keys WHERE key = 'live'`))
		assert.Equal(t, 2, sweepCount(t, ctx, `SELECT count(*) FROM trigger_keys`), "the live key and the unfinished run's")
		assert.Zero(t, sweepCount(t, ctx, `SELECT count(*) FROM trigger_keys WHERE key = 'expired'`))
	})

	t.Run("RUNS-034 the key sweep deletes expired keys a batch at a time and keeps the rest", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-034"))
		sweepExec(t, ctx, `DELETE FROM trigger_keys`)
		// One pass takes 10,000 keys, the ones that expired first.
		sweepExec(t, ctx, `INSERT INTO trigger_keys (project_id, scope_kind, scope_id, key, run_id, expires_at)
			SELECT $1, 'job', $2, 'expired-' || n, uuidv7(), now() - make_interval(secs => n)
			FROM generate_series(1, 10001) AS n`, job.ProjectID, job.ID)
		sweepExec(t, ctx, `INSERT INTO trigger_keys (project_id, scope_kind, scope_id, key, run_id, expires_at)
			VALUES ($1, 'job', $2, 'live', uuidv7(), now() + interval '1 hour')`, job.ProjectID, job.ID)
		sweepExec(t, ctx, `INSERT INTO job_memory (job_id, project_id, memory_key, value, ttl_expires_at)
			VALUES ($1, $2, 'forever', '1', NULL), ($1, $2, 'expired', '1', now() - interval '1 minute')`,
			job.ID, job.ProjectID)
		keys := func() []string {
			rows, err := testDB.Pool.Query(ctx, `SELECT key FROM trigger_keys ORDER BY expires_at DESC`)
			require.NoError(t, err)
			held, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			return held
		}

		_, err := q.SweepExpiredKeys(ctx, system)
		require.NoError(t, err)
		assert.Equal(t, []string{"live", "expired-1"}, keys())

		_, err = q.SweepExpiredKeys(ctx, system)
		require.NoError(t, err)
		assert.Equal(t, []string{"live"}, keys())
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM job_memory WHERE job_id = $1`, job.ID))
		assert.Equal(t, 1, sweepCount(t, ctx,
			`SELECT count(*) FROM job_memory WHERE job_id = $1 AND memory_key = 'forever'`, job.ID),
			"an entry with no expiry stays")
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

	t.Run("RUNS-262 a parked row is deleted once its run is no longer queued at that generation", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-sweep-parked"))
		queued := baseRun(job, newID())
		queued.Status = domain.RunStateQueued
		require.NoError(t, q.CreateRun(ctx, queued))
		requeued := baseRun(job, newID())
		requeued.Status = domain.RunStateQueued
		require.NoError(t, q.CreateRun(ctx, requeued))
		sweepExec(t, ctx, `UPDATE runs SET ready_generation = 2 WHERE id = $1`, requeued.ID)
		finished := finishedKeyedRun(t, ctx, q, job, "done", time.Minute)
		gone := newID()
		for _, id := range []string{queued.ID, requeued.ID, finished.ID, gone} {
			sweepExec(t, ctx, `INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key,
				ready_generation, priority, run_created_at, queue_name, payload)
				VALUES ($1, $2, $3, '', 1, 0, now(), 'q', '{}')`, id, job.ProjectID, job.ID)
		}

		deleted, err := q.SweepParkedRuns(ctx, system, 100)

		require.NoError(t, err)
		assert.EqualValues(t, 3, deleted)
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM run_parked WHERE run_id = $1`, queued.ID))
	})

	t.Run("dead letter events past the engine window are deleted", func(t *testing.T) {
		name := "sweep-dlq-" + newID()
		sweepExec(t, ctx, `SELECT pgque.create_queue($1)`, name)
		t.Cleanup(func() { sweepExec(t, ctx, `SELECT pgque.drop_queue($1, true)`, name) })
		sweepExec(t, ctx, `SELECT pgque.register_consumer($1, 'sweep')`, name)
		sweepExec(t, ctx, `DELETE FROM pgque.dead_letter`)
		for ev, age := range []time.Duration{
			store.SweepEngineWindow + time.Hour, store.SweepEngineWindow + time.Minute, store.SweepEngineWindow - time.Hour,
		} {
			sweepExec(t, ctx, `INSERT INTO pgque.dead_letter (dl_queue_id, dl_consumer_id, dl_time, ev_id, ev_time)
				SELECT q.queue_id, s.sub_consumer, now() - $2::interval, $3, now()
				FROM pgque.queue q JOIN pgque.subscription s ON s.sub_queue = q.queue_id
				WHERE q.queue_name = $1`, name, age, ev)
		}

		deleted, err := q.SweepDeadLetterEvents(ctx, system, 1)
		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted, "one batch at a time")
		deleted, err = q.SweepDeadLetterEvents(ctx, system, 100)
		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM pgque.dead_letter`))
	})

	t.Run("a run of an unfinished pipeline run is kept", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-sweep-pipeline"))
		run := finishedKeyedRun(t, ctx, q, job, "step", 40*24*time.Hour)
		pipeline, step, pipelineRun, stepRun := newID(), newID(), newID(), newID()
		sweepExec(t, ctx, `INSERT INTO pipelines (id, project_id, name, slug) VALUES ($1, $2, 'flow', $3)`, pipeline, job.ProjectID, pipeline)
		sweepExec(t, ctx, `INSERT INTO runs (kind, max_parallel_steps, id, definition_id, project_id, state) VALUES ('pipeline', 0, $1, $2, $3, 'running')`,
			pipelineRun, pipeline, job.ProjectID)
		sweepExec(t, ctx, `INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref) VALUES ($1, $2, $3, 'a')`,
			stepRun, pipelineRun, step)
		sweepExec(t, ctx, `UPDATE runs SET pipeline_step_run_id = $2 WHERE id = $1`, run.ID, stepRun)

		deleted, err := retainFor(ctx, q, job.ProjectID, 30*24*time.Hour)
		require.NoError(t, err)
		assert.Zero(t, deleted)

		sweepExec(t, ctx, `UPDATE runs SET state = 'completed' WHERE id = $1`, pipelineRun)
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
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.SweepParkedRuns(ctx, store.SystemScope{}, 1)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.SweepDeadLetterEvents(ctx, store.SystemScope{}, 1)
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.ListRetentionProjects(ctx, store.SystemScope{})
		require.ErrorIs(t, err, store.ErrMissingScope)
		_, err = q.ListPurgeableProjects(ctx, store.SystemScope{}, time.Now())
		assert.ErrorIs(t, err, store.ErrMissingScope)
	})
}

func TestSweepBuffers(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	system := store.NewSystemScope("sweep_test")
	pending := func(job *domain.Job, key, payload string) *domain.DebouncePending {
		return &domain.DebouncePending{
			JobID: job.ID, ProjectID: job.ProjectID, DebounceKey: key, Payload: json.RawMessage(payload),
			TriggeredBy: domain.TriggerDebounce, FireAt: time.Now().Add(time.Hour),
		}
	}

	t.Run("RUNS-204 a debounce row is dropped a day after its fire time and not before, and recorded", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-buffers-debounce"))
		late, due := pending(job, "late", `{}`), pending(job, "due", `{}`)
		require.NoError(t, q.UpsertDebouncePending(ctx, late))
		require.NoError(t, q.UpsertDebouncePending(ctx, due))
		sweepExec(t, ctx, `UPDATE debounce_pending SET fire_at = now() - interval '25 hours' WHERE id = $1`, late.ID)
		sweepExec(t, ctx, `UPDATE debounce_pending SET fire_at = now() - interval '23 hours' WHERE id = $1`, due.ID)

		deleted, err := q.SweepStaleBuffers(ctx, system, 100)

		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM debounce_pending WHERE id = $1`, due.ID))
		assert.Equal(t, 1, sweepCount(t, ctx, `
			SELECT count(*) FROM event_outbox
			WHERE topic = 'trigger.rejected' AND project_id = $1
			  AND aggregate_type = 'debounce_trigger' AND aggregate_id = $2
			  AND payload = jsonb_build_object(
			      'target_type', 'job', 'target_id', $3::text, 'reason', 'expired', 'pending_id', $2::text)`,
			job.ProjectID, late.ID, job.ID))
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM event_outbox WHERE topic = 'trigger.rejected'`))
	})

	t.Run("a batch item is dropped a day after its job's window ends", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-buffers-batch")
		hourly, off := mustCreateJob(t, ctx, q, project), mustCreateJob(t, ctx, q, project)
		sweepExec(t, ctx, `UPDATE jobs SET batch_window_secs = 3600 WHERE id = $1`, hourly.ID)
		item := func(job *domain.Job, ago string) string {
			id := newID()
			sweepExec(t, ctx, `INSERT INTO batch_buffer (id, job_id, project_id, payload, created_at)
				VALUES ($1, $2, $3, '{}', now() - $4::interval)`, id, job.ID, job.ProjectID, ago)
			return id
		}
		kept := item(hourly, "24 hours 30 minutes")
		item(hourly, "26 hours")
		// A job whose batching was turned off leaves items due when they arrived.
		item(off, "25 hours")

		deleted, err := q.SweepStaleBuffers(ctx, system, 100)

		require.NoError(t, err)
		assert.EqualValues(t, 2, deleted)
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM batch_buffer WHERE id = $1`, kept))
	})

	t.Run("a trigger whose pending row is deleted while it is written is not lost", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-buffers-race"))
		first := pending(job, "key", `{"n":1}`)
		require.NoError(t, q.UpsertDebouncePending(ctx, first))
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		// The lock lets the upsert find the row and then holds it there, so the
		// delete lands between its conflict and its write.
		_, err = tx.Exec(ctx, `SELECT 1 FROM debounce_pending WHERE id = $1 FOR UPDATE`, first.ID)
		require.NoError(t, err)

		written := make(chan error, 1)
		go func() { written <- q.UpsertDebouncePending(ctx, pending(job, "key", `{"n":2}`)) }()
		require.Eventually(t, func() bool {
			var waiting bool
			err := testDB.Pool.QueryRow(ctx, `SELECT EXISTS (
				SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%INSERT INTO debounce_pending%')`).Scan(&waiting)
			return err == nil && waiting
		}, 5*time.Second, 10*time.Millisecond, "the upsert never waited on the pending row")
		_, err = tx.Exec(ctx, `DELETE FROM debounce_pending WHERE id = $1`, first.ID)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))
		require.NoError(t, <-written)

		assert.Equal(t, 1, sweepCount(t, ctx,
			`SELECT count(*) FROM debounce_pending WHERE job_id = $1 AND payload->>'n' = '2'`, job.ID))
	})
}

// runRowTables are the tables that hold rows of one run.
var runRowTables = []string{
	"run_attempts", "run_slots", "run_events", "run_checkpoints", "run_iterations", "run_outputs",
	"run_resource_snapshots", "run_state", "run_child_waits", "run_timeline_counts", "worker_tasks", "cost_reservations", "cost_holds",
}

// finishedRunWithRows stores a dead-letter run with one row in each of
// runRowTables and a ready event announced before the engine window.
func finishedRunWithRows(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job) *domain.JobRun {
	t.Helper()
	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	require.NoError(t, q.CreateRun(ctx, run))
	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateDeadLetter,
		map[string]any{
			"failure_reason": domain.FailureReasonJobError,
			"finished_at":    time.Now().Add(-store.SweepEngineWindow - time.Hour),
		}))

	worker := "worker-" + run.ID
	sweepExec(t, ctx, `INSERT INTO workers (id, project_id) VALUES ($1, $2)`, worker, job.ProjectID)
	sweepExec(t, ctx, `INSERT INTO worker_tasks (worker_id, run_id, project_id) VALUES ($1, $2, $3)`,
		worker, run.ID, job.ProjectID)
	sweepExec(t, ctx, `INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation)
		SELECT id, project_id, attempt, ready_generation FROM runs WHERE id = $1 ON CONFLICT DO NOTHING`, run.ID)
	sweepExec(t, ctx, `INSERT INTO run_slots (run_id, project_id, definition_id, queue_name)
		SELECT id, project_id, definition_id, 'default' FROM runs WHERE id = $1 ON CONFLICT DO NOTHING`, run.ID)
	sweepExec(t, ctx, `INSERT INTO run_events (run_id, type) VALUES ($1, 'log')`, run.ID)
	sweepExec(t, ctx, `INSERT INTO run_timeline_counts (run_id, events) VALUES ($1, 1)`, run.ID)
	sweepExec(t, ctx, `INSERT INTO run_checkpoints (run_id, sequence, state) VALUES ($1, 1, '{}')`, run.ID)
	sweepExec(t, ctx, `INSERT INTO run_child_waits (run_id) VALUES ($1)`, run.ID)
	sweepExec(t, ctx, `INSERT INTO run_iterations (run_id, iteration) VALUES ($1, 1)`, run.ID)
	sweepExec(t, ctx, `INSERT INTO run_outputs (run_id, output_key, value) VALUES ($1, 'k', '1')`, run.ID)
	sweepExec(t, ctx, `INSERT INTO run_resource_snapshots (run_id) VALUES ($1)`, run.ID)
	sweepExec(t, ctx, `INSERT INTO run_state (run_id, state_key, value) VALUES ($1, 'k', '1')`, run.ID)
	sweepExec(t, ctx, `INSERT INTO cost_reservations (run_id, project_id, job_id, claim_generation, amount_microusd)
		VALUES ($1, $2, $3, 1, 1)`, run.ID, job.ProjectID, job.ID)
	sweepExec(t, ctx, `INSERT INTO cost_holds (run_id, project_id, job_id, budget_ids, reason)
		VALUES ($1, $2, $3, '{}', 'test')`, run.ID, job.ProjectID, job.ID)
	sweepExec(t, ctx, `INSERT INTO strait_pgque_ready_events (run_id, ready_generation, emitted_at)
		VALUES ($1, 99, now() - interval '30 days')`, run.ID)
	for _, table := range runRowTables {
		require.NotZero(t, sweepCount(t, ctx, "SELECT count(*) FROM "+table+" WHERE run_id = $1", run.ID), table)
	}
	return run
}

// Every way a run is deleted takes the rows that hang off it, and the engine
// sweep takes its ready events.
func TestRunDeletesLeaveNoRows(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	for _, tc := range []struct {
		name   string
		delete func(t *testing.T, job *domain.Job, run *domain.JobRun)
	}{
		{name: "run retention", delete: func(t *testing.T, job *domain.Job, _ *domain.JobRun) {
			t.Helper()
			deleted, err := retainFor(ctx, q, job.ProjectID, 0)
			require.NoError(t, err)
			require.EqualValues(t, 1, deleted)
		}},
		{name: "a dead-letter purge", delete: func(t *testing.T, _ *domain.Job, run *domain.JobRun) {
			t.Helper()
			require.NoError(t, q.PurgeDLQRun(ctx, scopedProject(run.ProjectID), run.ID))
		}},
		{name: "a job delete", delete: func(t *testing.T, job *domain.Job, _ *domain.JobRun) {
			t.Helper()
			require.NoError(t, q.DeleteJob(ctx, scopedProject(job.ProjectID), job.ID))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mustClean(t, ctx)
			job := mustCreateJob(t, ctx, q, testutil.ID("project-run-rows"))
			run := finishedRunWithRows(t, ctx, q, job)

			tc.delete(t, job, run)

			require.False(t, runExists(t, ctx, run.ID))
			for _, table := range runRowTables {
				assert.Zero(t, sweepCount(t, ctx, "SELECT count(*) FROM "+table+" WHERE run_id = $1", run.ID), table)
			}
			_, err := q.SweepReadyEvents(ctx, store.NewSystemScope("sweep_test"), 100)
			require.NoError(t, err)
			assert.Zero(t, sweepCount(t, ctx,
				`SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = $1`, run.ID), "ready events")
		})
	}
}

func TestSweepInboundEvents(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	system := store.NewSystemScope("sweep_test")

	addEvent := func(t *testing.T, project string, ago time.Duration) string {
		t.Helper()
		id := newID()
		sweepExec(t, ctx, `INSERT INTO events (id, project_id, source_id, received_at) VALUES ($1, $2, $3, $4)`,
			id, project, newID(), time.Now().Add(-ago))
		return id
	}
	exists := func(t *testing.T, id string) bool {
		t.Helper()
		return sweepCount(t, ctx, `SELECT count(*) FROM events WHERE id = $1`, id) == 1
	}

	t.Run("DB-078 an inbound event is kept for its project's event retention", func(t *testing.T) {
		mustClean(t, ctx)
		sweepExec(t, ctx, `DELETE FROM events`)
		byDefault := mustCreateJob(t, ctx, q, testutil.ID("project-events-default")).ProjectID
		week := mustCreateJob(t, ctx, q, testutil.ID("project-events-week")).ProjectID
		scope, err := store.NewProjectScope(week)
		require.NoError(t, err)
		days := 7
		require.NoError(t, q.UpdateProjectSettings(ctx, scope, domain.ProjectSettingsPatch{RetentionEventsDays: &days}))
		day := 24 * time.Hour
		kept := []string{addEvent(t, byDefault, 29*day), addEvent(t, week, 6*day)}
		gone := []string{addEvent(t, byDefault, 31*day), addEvent(t, week, 8*day)}

		deleted, err := q.SweepRetainedEvents(ctx, system, time.Now(), 100)

		require.NoError(t, err)
		assert.EqualValues(t, len(gone), deleted)
		for _, id := range kept {
			assert.True(t, exists(t, id))
		}
		for _, id := range gone {
			assert.False(t, exists(t, id))
		}
	})

	t.Run("EVT-069 the age is counted at the time of the pass and not of the delete", func(t *testing.T) {
		mustClean(t, ctx)
		sweepExec(t, ctx, `DELETE FROM events`)
		project := mustCreateJob(t, ctx, q, testutil.ID("project-events-as-of")).ProjectID
		event := addEvent(t, project, 30*24*time.Hour+time.Minute)

		deleted, err := q.SweepRetainedEvents(ctx, system, time.Now().Add(-time.Hour), 100)
		require.NoError(t, err)
		assert.Zero(t, deleted, "it was too young an hour ago, when the pass asked for the export lag")
		assert.True(t, exists(t, event))

		deleted, err = q.SweepRetainedEvents(ctx, system, time.Now(), 100)
		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
	})

	t.Run("DB-078 one sweep deletes no more than its limit", func(t *testing.T) {
		mustClean(t, ctx)
		sweepExec(t, ctx, `DELETE FROM events`)
		project := mustCreateJob(t, ctx, q, testutil.ID("project-events-limit")).ProjectID
		for range 3 {
			addEvent(t, project, 40*24*time.Hour)
		}

		deleted, err := q.SweepRetainedEvents(ctx, system, time.Now(), 2)

		require.NoError(t, err)
		assert.EqualValues(t, 2, deleted)
		assert.Equal(t, 1, sweepCount(t, ctx, `SELECT count(*) FROM events`))
	})
}
