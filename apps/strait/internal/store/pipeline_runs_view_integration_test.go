//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// viewProject is a project with one pipeline that has an undo setting, and a job run beside its
// pipeline runs.
type viewProject struct {
	id       string
	scope    store.ProjectScope
	pipeline *domain.Pipeline
	jobRun   *domain.JobRun
}

func newViewProject(t *testing.T, ctx context.Context, q *store.Queries) viewProject {
	t.Helper()
	project := newID()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-" + project, Name: "view"}))
	pipeline := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &project})
	_, err := testDB.Pool.Exec(ctx, `UPDATE pipelines SET undo_on_failure = true WHERE id = $1`, pipeline.ID)
	require.NoError(t, err)
	require.NoError(t, q.CreatePipelineVersionSnapshot(ctx, pipeline.ID, pipeline.Version))
	job := mustCreateJob(t, ctx, q, project)
	completed := domain.RunStateCompleted
	run := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &completed})
	return viewProject{id: project, scope: scopedProject(project), pipeline: pipeline, jobRun: run}
}

func (p viewProject) run(t *testing.T, ctx context.Context, q *store.Queries, status domain.PipelineRunStatus) *domain.PipelineRun {
	t.Helper()
	return testutil.MustCreatePipelineRun(t, ctx, q, p.pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &p.id, Status: &status})
}

func sqlState(err error) string {
	var refused *pgconn.PgError
	if errors.As(err, &refused) {
		return refused.Code
	}
	return ""
}

// DB-023: the view is read with the rights and the project of the caller. A session of one project
// cannot read, add, change, remove or lock a pipeline run of another through it.
func TestPipelineRunsViewIsolatesProjectsForTheApplicationRole(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	mine, theirs := newViewProject(t, ctx, q), newViewProject(t, ctx, q)
	myRun, theirRun := mine.run(t, ctx, q, domain.WfStatusFailed), theirs.run(t, ctx, q, domain.WfStatusFailed)
	for _, p := range []struct {
		project viewProject
		run     *domain.PipelineRun
	}{{mine, myRun}, {theirs, theirRun}} {
		retry := testutil.BuildPipelineRun(p.project.pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &p.project.id})
		retry.RetryOfRunID, retry.WaitsForUndoOf = p.run.ID, p.run.ID
		require.NoError(t, q.CreatePipelineRun(ctx, retry))
	}
	count := func(t *testing.T, tx pgx.Tx, query string, args ...any) (n int) {
		t.Helper()
		require.NoError(t, tx.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}

	t.Run("DB-023 a project reads its own runs, whole, and no other", func(t *testing.T) {
		inAppSession(t, ctx, mine.id, false, func(tx pgx.Tx) {
			assert.Equal(t, 2, count(t, tx, `SELECT count(*) FROM pipeline_runs`))
			assert.Equal(t, 2, count(t, tx, `SELECT count(*) FROM pipeline_runs WHERE undo_on_failure`))
			assert.Equal(t, 1, count(t, tx, `SELECT count(*) FROM pipeline_runs WHERE waits_for_undo_of = $1`, myRun.ID))
			assert.Zero(t, count(t, tx, `SELECT count(*) FROM pipeline_runs WHERE id = $1`, theirRun.ID))
			assert.Zero(t, count(t, tx, `SELECT count(*) FROM pipeline_undo_waits WHERE project_id = $1`, theirs.id))
		})
	})
	t.Run("DB-025 a session that names no project reads nothing, and the platform scope all", func(t *testing.T) {
		inAppSession(t, ctx, "", false, func(tx pgx.Tx) {
			assert.Zero(t, count(t, tx, `SELECT count(*) FROM pipeline_runs`))
		})
		inAppSession(t, ctx, "", true, func(tx pgx.Tx) {
			assert.Equal(t, 4, count(t, tx, `SELECT count(*) FROM pipeline_runs`))
		})
	})
	t.Run("DB-023 a project locks, changes and removes only its own runs", func(t *testing.T) {
		for _, statement := range []string{
			`SELECT id FROM pipeline_runs WHERE id = ANY($1::uuid[]) ORDER BY id FOR NO KEY UPDATE`,
			`UPDATE pipeline_runs SET error = 'changed' WHERE id = ANY($1::uuid[])`,
			`DELETE FROM pipeline_runs WHERE id = ANY($1::uuid[])`,
		} {
			inAppSession(t, ctx, mine.id, false, func(tx pgx.Tx) {
				tag, err := tx.Exec(ctx, statement, []string{theirRun.ID})
				require.NoError(t, err, statement)
				assert.Zero(t, tag.RowsAffected(), statement)
				tag, err = tx.Exec(ctx, statement, []string{myRun.ID, theirRun.ID})
				require.NoError(t, err, statement)
				assert.EqualValues(t, 1, tag.RowsAffected(), statement)
			})
		}
	})
	t.Run("DB-023 a project adds a run to itself and to no other", func(t *testing.T) {
		const insert = `INSERT INTO pipeline_runs (pipeline_id, project_id) VALUES ($1, $2)`
		inAppSession(t, ctx, mine.id, false, func(tx pgx.Tx) {
			_, err := tx.Exec(ctx, insert, mine.pipeline.ID, mine.id)
			require.NoError(t, err)
			assert.Equal(t, 1, count(t, tx, `SELECT count(*) FROM runs WHERE kind = 'pipeline' AND index_state = 'pipeline_running' AND created_at = now()`))
			_, err = tx.Exec(ctx, insert, theirs.pipeline.ID, theirs.id)
			assert.Equal(t, "42501", sqlState(err))
		})
		inAppSession(t, ctx, mine.id, false, func(tx pgx.Tx) {
			_, err := tx.Exec(ctx, `UPDATE pipeline_runs SET project_id = $2 WHERE id = $1`, myRun.ID, theirs.id)
			assert.Equal(t, "42501", sqlState(err))
		})
	})
	t.Run("DB-023 the view reaches no run of another kind", func(t *testing.T) {
		inAppSession(t, ctx, mine.id, false, func(tx pgx.Tx) {
			for _, statement := range []string{
				`SELECT id FROM pipeline_runs WHERE id = $1 FOR NO KEY UPDATE`,
				`UPDATE pipeline_runs SET error = 'changed' WHERE id = $1`,
				`DELETE FROM pipeline_runs WHERE id = $1`,
			} {
				tag, err := tx.Exec(ctx, statement, mine.jobRun.ID)
				require.NoError(t, err)
				assert.Zero(t, tag.RowsAffected(), statement)
			}
			_, err := tx.Exec(ctx, `INSERT INTO pipeline_runs (pipeline_id, project_id, kind) VALUES ($1, $2, 'job')`, mine.pipeline.ID, mine.id)
			assert.Equal(t, "44000", sqlState(err))
		})
		inAppSession(t, ctx, mine.id, false, func(tx pgx.Tx) {
			_, err := tx.Exec(ctx, `INSERT INTO pipeline_runs (id, pipeline_id, project_id) VALUES ($1, $2, $3)`,
				mine.jobRun.ID, mine.pipeline.ID, mine.id)
			assert.Equal(t, "23505", sqlState(err), "a run id is unique over the kinds")
		})
	})
}

// RUNS-014: a pipeline run takes no place, work or row that belongs to the runs a worker does.
func TestPipelineRunIsNoWorkForTheQueue(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	p := newViewProject(t, ctx, q)
	measure := func(t *testing.T) (counts []int) {
		t.Helper()
		queued, running, err := q.CountProjectAdmissionRuns(ctx, p.id)
		require.NoError(t, err)
		counts = append(counts, queued, running)
		for _, query := range []string{
			`SELECT count(*) FROM strait_pgque_ready_events`, `SELECT count(*) FROM run_slots`,
			`SELECT count(*) FROM run_attempts`, `SELECT count(*) FROM run_events`,
			`SELECT count(*) FROM run_cost_owed`, `SELECT COALESCE(sum(amount), 0)::int FROM usage_daily`,
			`SELECT count(*) FROM event_outbox WHERE aggregate_type = 'run'`,
		} {
			var n int
			require.NoError(t, testDB.Pool.QueryRow(ctx, query).Scan(&n), query)
			counts = append(counts, n)
		}
		return counts
	}
	before := measure(t)

	run := p.run(t, ctx, q, domain.WfStatusRunning)
	require.NoError(t, q.UpdatePipelineRunStatusScoped(ctx, p.scope, run.ID, domain.WfStatusRunning, domain.WfStatusPaused, nil))
	require.NoError(t, q.UpdatePipelineRunStatusScoped(ctx, p.scope, run.ID, domain.WfStatusPaused, domain.WfStatusRunning, nil))
	assert.Equal(t, before, measure(t), "while it runs")
	require.NoError(t, q.UpdatePipelineRunStatusScoped(ctx, p.scope, run.ID, domain.WfStatusRunning, domain.WfStatusFailed, map[string]any{
		"finished_at": time.Now(), "failure_reason": domain.FailureReasonJobError,
	}))
	assert.Equal(t, before, measure(t), "once it ended")

	var events []string
	rows, err := testDB.Pool.Query(ctx, `
		SELECT topic || ' ' || COALESCE(payload->>'from', '-') || ' ' || (payload->>'state') FROM event_outbox
		WHERE aggregate_type = 'pipeline_run' AND aggregate_id = $1 ORDER BY seq`, run.ID)
	require.NoError(t, err)
	events, err = pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Equal(t, []string{
		"pipeline_run.created - running", "pipeline_run.state_changed running paused",
		"pipeline_run.state_changed paused running", "pipeline_run.state_changed running failed",
	}, events)
}

// PIPE-160: the undo setting of a run is the one of the version it was made from.
func TestPipelineRunReadsTheUndoSettingOfItsVersion(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	p := newViewProject(t, ctx, q)
	first := p.run(t, ctx, q, domain.WfStatusRunning)
	_, err := testDB.Pool.Exec(ctx, `UPDATE pipelines SET undo_on_failure = false, version = version + 1 WHERE id = $1`, p.pipeline.ID)
	require.NoError(t, err)
	require.NoError(t, q.CreatePipelineVersionSnapshot(ctx, p.pipeline.ID, p.pipeline.Version+1))
	second := testutil.BuildPipelineRun(p.pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &p.id})
	second.PipelineVersion = p.pipeline.Version + 1
	require.NoError(t, q.CreatePipelineRun(ctx, second))

	for id, want := range map[string]bool{first.ID: true, second.ID: false} {
		run, err := q.GetPipelineRun(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, want, run.UndoOnFailure)
	}
}

// PIPE-027: a pipeline that is being deleted takes no new run, though runs has no foreign key to it.
func TestPipelineRunIsRefusedForADeletedPipeline(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	p := newViewProject(t, ctx, q)
	build := func() *domain.PipelineRun {
		return testutil.BuildPipelineRun(p.pipeline.ID, &testutil.PipelineRunOpts{ProjectID: &p.id})
	}

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `DELETE FROM pipelines WHERE id = $1`, p.pipeline.ID)
	require.NoError(t, err)
	wg := tasks.New(t)
	var refused error
	wg.Go(func() { refused = q.CreatePipelineRun(ctx, build()) })
	require.Eventually(t, func() bool {
		var waiting bool
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting))
		return waiting
	}, 10*time.Second, 10*time.Millisecond, "the insert waits for the delete")
	require.NoError(t, tx.Commit(ctx))
	wg.Wait()
	require.ErrorIs(t, refused, store.ErrPipelineNotFound)
	require.ErrorIs(t, q.CreatePipelineRun(ctx, build()), store.ErrPipelineNotFound)
}

// DB-079, DB-078, RUNS-255: the sweeps that take both kinds of runs take each once, and none takes one that another keeps.
func TestSweepsSeeEachPipelineRunOnce(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	exec := func(t *testing.T, query string, args ...any) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	count := func(t *testing.T, query string, args ...any) (n int) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}
	p := newViewProject(t, ctx, q)

	t.Run("PROJ-011 a project with an open pipeline run or an undo under way is not deleted", func(t *testing.T) {
		for _, open := range []string{`state = 'running'`, `state = 'paused'`, `state = 'failed', failure_reason = 'job_error', undo_state = 'running'`} {
			run := p.run(t, ctx, q, domain.WfStatusRunning)
			exec(t, `UPDATE runs SET `+open+` WHERE id = $1`, run.ID)
			require.ErrorIs(t, q.DeleteProject(ctx, p.scope), store.ErrProjectActiveRuns, open)
			exec(t, `UPDATE runs SET state = 'canceled', failure_reason = NULL, undo_state = NULL, finished_at = now() WHERE id = $1`, run.ID)
		}
	})

	t.Run("DB-078 a pipeline run holds its trigger key while it is open or undone", func(t *testing.T) {
		run := p.run(t, ctx, q, domain.WfStatusRunning)
		exec(t, `INSERT INTO trigger_keys (project_id, scope_kind, scope_id, key, run_id, expires_at)
			VALUES ($1, 'pipeline', $2, 'k', $3, now() - interval '1 hour')`, p.id, p.pipeline.ID, run.ID)
		for _, held := range []string{`state = 'paused'`, `state = 'failed', failure_reason = 'job_error', undo_state = 'running'`} {
			exec(t, `UPDATE runs SET `+held+` WHERE id = $1`, run.ID)
			deleted, err := q.DeleteExpiredIdempotencyEntries(ctx, 10)
			require.NoError(t, err)
			assert.Zero(t, deleted, held)
		}
		exec(t, `UPDATE runs SET undo_state = 'done' WHERE id = $1`, run.ID)
		deleted, err := q.DeleteExpiredIdempotencyEntries(ctx, 10)
		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
	})

	t.Run("RUNS-255 each retention takes the runs of its own kind", func(t *testing.T) {
		old := time.Now().Add(-100 * 24 * time.Hour)
		exec(t, `UPDATE runs SET finished_at = $2, created_at = $2 WHERE project_id = $1`, p.id, old)
		pipelineRuns := count(t, `SELECT count(*) FROM pipeline_runs WHERE project_id = $1`, p.id)
		require.Positive(t, pipelineRuns)
		cutoff := time.Now().Add(-time.Hour)

		deleted, err := q.DeleteRetainedRuns(ctx, p.scope, store.RunRetentionCutoffs{Finished: cutoff, DeadLetter: cutoff}, 100)
		require.NoError(t, err)
		assert.EqualValues(t, 1, deleted)
		assert.Equal(t, pipelineRuns, count(t, `SELECT count(*) FROM runs WHERE project_id = $1`, p.id))

		job := mustCreateJob(t, ctx, q, p.id)
		completed := domain.RunStateCompleted
		kept := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &completed})
		exec(t, `UPDATE runs SET finished_at = $2 WHERE id = $1`, kept.ID, old)
		deleted, err = q.DeletePipelineRunsFinishedBefore(ctx, cutoff, 100)
		require.NoError(t, err)
		assert.EqualValues(t, pipelineRuns, deleted)
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE project_id = $1`, p.id))
	})

	t.Run("DB-079 the purge takes steps before their run, in batches that stay bounded", func(t *testing.T) {
		step := &domain.PipelineStep{PipelineID: p.pipeline.ID, StepRef: "a", StepType: domain.PipelineStepTypeSleep}
		require.NoError(t, q.CreatePipelineStep(ctx, step))
		for range 3 {
			run := p.run(t, ctx, q, domain.WfStatusCompleted)
			exec(t, `INSERT INTO pipeline_step_runs (pipeline_run_id, pipeline_step_id, step_ref) SELECT $1, $2, 's' || n FROM generate_series(1, 4) n`,
				run.ID, step.ID)
		}
		require.NoError(t, q.DeleteProject(ctx, p.scope))
		rows := func() int {
			return count(t, `SELECT (SELECT count(*) FROM runs WHERE project_id = $1) + (SELECT count(*) FROM pipeline_step_runs)`, p.id)
		}
		left := rows()
		require.Equal(t, 16, left, "one job run, three pipeline runs and their steps")
		for done := false; !done; {
			batch, err := q.PurgeProjectBatch(ctx, p.scope, time.Now().Add(time.Minute), 3)
			require.NoError(t, err)
			now := rows()
			assert.LessOrEqual(t, left-now, 3)
			left, done = now, batch.Done
		}
		assert.Zero(t, left)
	})
}
