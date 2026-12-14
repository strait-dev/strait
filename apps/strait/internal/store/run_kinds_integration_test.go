//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
)

// runKinds is a database of its own with one job. Its pipeline runs are in every state a run can
// have, name that job and look due, late and old, so that only their kind keeps them out of a
// statement written for runs that are called.
type runKinds struct {
	*testutil.TestDB

	q       *store.Queries
	job     *domain.Job
	project string
	scope   store.ProjectScope
}

func newRunKinds(t *testing.T) *runKinds {
	t.Helper()
	ctx := t.Context()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "store-run-kinds")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	// The values index_state has for a pipeline run. The check on its states goes, because each
	// statement has to leave such a run out by itself.
	_, err = db.Pool.Exec(ctx, `
		ALTER TABLE runs ALTER COLUMN index_state SET EXPRESSION AS (CASE
			WHEN kind = 'pipeline' THEN 'pipeline_' || state
			WHEN state IN ('queued', 'running') THEN 'active'
			ELSE state END);
		ALTER TABLE runs DROP CONSTRAINT IF EXISTS runs_pipeline_state_check`)
	require.NoError(t, err)

	q := store.New(db.Pool)
	project := newID()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-run-kinds", Name: "run kinds"}))
	job := mustCreateJob(t, ctx, q, project)
	_, err = db.Pool.Exec(ctx, `UPDATE jobs SET queue_depth_alert_threshold = 1, dlq_alert_threshold = 1 WHERE id = $1`, job.ID)
	require.NoError(t, err)
	return &runKinds{TestDB: db, q: q, job: job, project: project, scope: scopedProject(project)}
}

// insert writes one run of kind in each of states, created and finished age ago, and returns their
// ids by state. parent, when not empty, is the run they are children and continuations of.
func (k *runKinds) insert(t *testing.T, kind, parent string, age time.Duration, states ...domain.RunStateName) map[domain.RunStateName]string {
	t.Helper()
	ids := make(map[domain.RunStateName]string, len(states))
	for _, state := range states {
		id := newID()
		_, err := k.Pool.Exec(t.Context(), `
			INSERT INTO runs (id, project_id, kind, definition_id, state, failure_reason, parent_run_id, continued_from_run_id,
				created_at, started_at, finished_at, queued_at, scheduled_at, next_retry_at, expires_at)
			SELECT $1, $2, $3, $4, s.state, CASE WHEN s.state IN ('failed', 'dead_letter') THEN 'job_error' END,
				NULLIF($6, '')::uuid, NULLIF($6, '')::uuid, now() - $7::interval,
				CASE WHEN s.state NOT IN ('scheduled', 'queued') THEN now() - $7::interval END,
				CASE WHEN s.final THEN now() - $7::interval END, now(),
				now() - interval '1 minute', CASE WHEN NOT s.final THEN now() - interval '1 minute' END,
				now() - interval '1 minute'
			FROM (SELECT $5::text AS state, $8::boolean AS final) s`,
			id, k.project, kind, k.job.ID, string(state), parent, age, state.IsFinal())
		require.NoError(t, err, "%s %s", kind, state)
		if kind == "job" && state == domain.RunStateRunning {
			_, err := k.Pool.Exec(t.Context(), `
				WITH slot AS (
					INSERT INTO run_slots (run_id, project_id, definition_id, queue_name) VALUES ($1, $2, $3, 'default')
				)
				INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, heartbeat_at)
				VALUES ($1, $2, 1, 1, now() - interval '1 hour')`, id, k.project, k.job.ID)
			require.NoError(t, err)
		}
		ids[state] = id
	}
	return ids
}

var everyRunState = []domain.RunStateName{
	domain.RunStateScheduled, domain.RunStateQueued, domain.RunStateRunning, domain.RunStateWaiting,
	domain.RunStatePaused, domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateTimedOut,
	domain.RunStateExpired, domain.RunStateCanceled, domain.RunStateDeadLetter,
}

// pipelineRows is every pipeline run as it is stored, with how many rows of a run's life hang off
// them, which is none.
func (k *runKinds) pipelineRows(t *testing.T) (rows string, side int) {
	t.Helper()
	require.NoError(t, k.Pool.QueryRow(t.Context(), `
		WITH p AS (SELECT * FROM runs WHERE kind = 'pipeline')
		SELECT COALESCE(jsonb_agg(to_jsonb(p) ORDER BY p.id), '[]')::text,
			(SELECT count(*) FROM run_slots WHERE run_id IN (SELECT id FROM p)) +
			(SELECT count(*) FROM run_attempts WHERE run_id IN (SELECT id FROM p)) +
			(SELECT count(*) FROM run_events WHERE run_id IN (SELECT id FROM p)) +
			(SELECT count(*) FROM strait_pgque_ready_events WHERE run_id IN (SELECT id FROM p)) +
			(SELECT count(*) FROM event_outbox WHERE aggregate_id IN (SELECT id::text FROM p))
		FROM p`).Scan(&rows, &side))
	return rows, side
}

// unchanged runs write and holds that no pipeline run was moved, deleted or given a row.
func (k *runKinds) unchanged(t *testing.T, write func()) {
	t.Helper()
	before, _ := k.pipelineRows(t)
	require.NotEqual(t, "[]", before, "the test has no pipeline run")
	write()
	after, side := k.pipelineRows(t)
	assert.JSONEq(t, before, after)
	assert.Zero(t, side, "rows that only a called run has")
}

func runIDs(runs []domain.JobRun) []string {
	return lo.Map(runs, func(r domain.JobRun, _ int) string { return r.ID })
}

// RUNS-014: what the reads of job code answer is the same with pipeline runs beside the job runs.
func TestRunKindsReadsLeaveOutPipelineRuns(t *testing.T) {
	k := newRunKinds(t)
	ctx, q := t.Context(), k.q
	parent := k.insert(t, "job", "", time.Minute, domain.RunStateRunning)[domain.RunStateRunning]
	k.insert(t, "job", parent, time.Minute, everyRunState...)

	org, err := store.NewOrgScope("org-run-kinds", k.project)
	require.NoError(t, err)
	costs := usage.NewCostPGStore(k.Pool)
	now := time.Now()
	list := func(f store.RunListFilter) func() (any, error) {
		f.Limit = 100
		return func() (any, error) {
			runs, err := q.ListRunsByProjectScoped(ctx, k.scope, f)
			return runIDs(runs), err
		}
	}
	listOf := func(read func() ([]domain.JobRun, error)) func() (any, error) {
		return func() (any, error) { runs, err := read(); return runIDs(runs), err }
	}
	reads := []struct {
		name string
		read func() (any, error)
	}{
		{"RUNS-014 queued runs of a project", func() (any, error) {
			var n int
			err := k.Pool.QueryRow(ctx, "SELECT "+store.CountQueuedRunsSQL("$1"), k.project).Scan(&n)
			return n, err
		}},
		{"RUNS-014 admission of a project", func() (any, error) {
			queued, running, err := q.CountProjectAdmissionRuns(ctx, k.project)
			return []int{queued, running}, err
		}},
		{"RUNS-014 admission of a cron pass", func() (any, error) {
			return q.CountRunsByProjects(ctx, leaderScope, []string{k.project})
		}},
		{"RUNS-014 queue stats", func() (any, error) { return q.QueueStats(ctx) }},
		{"RUNS-014 queue stats of a project", func() (any, error) { return q.GetQueueStatsScoped(ctx, k.scope) }},
		{"RUNS-014 backlog of the server", func() (any, error) { return q.QueuedRunsUpTo(ctx, 1000) }},
		{"RUNS-014 queue depth by job", func() (any, error) { return q.ListQueueDepthByJob(ctx) }},
		{"RUNS-014 active runs of a job", func() (any, error) { return q.CountActiveRunsForJob(ctx, k.job.ID) }},
		{"RUNS-014 dead letters by job", func() (any, error) { return q.ListDLQDepthByJob(ctx) }},
		{"RUNS-014 dead letters of a project", func() (any, error) { return q.DLQDepthByProject(ctx, k.project) }},
		{"RUNS-014 time to the next due run", func() (any, error) {
			delay, due, err := q.NextRunDelay(ctx)
			return []bool{due, delay < 0}, err
		}},

		{"RUNS-014 list", list(store.RunListFilter{})},
		{"RUNS-014 list of running runs", list(store.RunListFilter{Status: new(domain.RunStateRunning)})},
		{"RUNS-014 list of queued runs", list(store.RunListFilter{Status: new(domain.RunStateQueued)})},
		{"RUNS-014 list of several states", list(store.RunListFilter{Statuses: []domain.RunStateName{domain.RunStateRunning, domain.RunStateCompleted}})},
		{"RUNS-014 list of a scope", listOf(func() ([]domain.JobRun, error) { return q.ListRunsScoped(ctx, k.scope, 100, nil) })},
		{"RUNS-014 list of an organization", listOf(func() ([]domain.JobRun, error) { return q.ListRunsByOrg(ctx, org, 100, nil) })},
		{"RUNS-014 children of a run", listOf(func() ([]domain.JobRun, error) { return q.ListChildRunsScoped(ctx, k.scope, parent, 100, nil) })},
		{"RUNS-014 lineage of a run", listOf(func() ([]domain.JobRun, error) { return q.ListRunLineageScoped(ctx, k.scope, parent, 100, nil) })},
		{"RUNS-014 export", func() (any, error) {
			var ids []string
			err := q.StreamRunsScoped(ctx, k.scope, now.Add(-time.Hour), now.Add(time.Hour), func(r *domain.JobRun) error {
				ids = append(ids, r.ID)
				return nil
			})
			return ids, err
		}},

		{"RUNS-014 performance analytics", func() (any, error) { return q.GetPerformanceAnalyticsScoped(ctx, k.scope, 24) }},
		{"RUNS-014 hourly statistics", func() (any, error) {
			if err := q.AggregateHourlyStats(ctx, now.Add(-time.Minute)); err != nil {
				return nil, err
			}
			var total, failed int
			err := k.Pool.QueryRow(ctx, `SELECT COALESCE(sum(total), 0), COALESCE(sum(failed), 0) FROM job_stats_hourly`).Scan(&total, &failed)
			return []int{total, failed}, err
		}},
		{"RUNS-014 cost of a short period", func() (any, error) {
			return q.GetCostAnalyticsScoped(ctx, k.scope, now.Add(-time.Hour), now.Add(time.Hour))
		}},
		{"RUNS-014 cost of a long period", func() (any, error) {
			return q.GetCostAnalyticsScoped(ctx, k.scope, now.Add(-72*time.Hour), now.Add(time.Hour))
		}},
		{"RUNS-014 cost trend", func() (any, error) {
			return q.GetCostTrendsScoped(ctx, k.scope, now.Add(-time.Hour), now.Add(time.Hour))
		}},
		{"RUNS-014 usage of an organization", func() (any, error) {
			records, err := costs.GetOrgCostForPeriod(ctx, "org-run-kinds", now.Add(-24*time.Hour), now)
			return lo.Map(records, func(r usage.CostRecord, _ int) int64 { return r.RunsCount }), err
		}},

		{"RUNS-014 due runs", listOf(func() ([]domain.JobRun, error) { return q.ListDueRuns(ctx) })},
		{"RUNS-014 runs past their start deadline", listOf(func() ([]domain.JobRun, error) { return q.ListExpiredRuns(ctx) })},
		{"RUNS-014 runs that lost their holder", listOf(func() ([]domain.JobRun, error) { return q.ListStaleRuns(ctx, time.Minute) })},
		{"RUNS-014 retries that are due", func() (any, error) { return q.ReadyRetries(ctx, 100) }},
	}

	alone := make([]any, len(reads))
	for i, r := range reads {
		alone[i], err = r.read()
		require.NoError(t, err, r.name)
		require.NotEmpty(t, alone[i], "%s: the read finds no job run", r.name)
	}
	pipelines := k.insert(t, "pipeline", parent, time.Minute, everyRunState...)
	for i, r := range reads {
		t.Run(r.name, func(t *testing.T) {
			beside, err := r.read()
			require.NoError(t, err)
			testutil.AssertEqual(t, beside, alone[i])
		})
	}

	t.Run("RUNS-014 a pipeline run is not found by its id", func(t *testing.T) {
		ids := lo.Values(pipelines)
		for state, id := range pipelines {
			_, err := q.GetRun(ctx, id)
			require.ErrorIs(t, err, store.ErrRunNotFound, state)
			_, err = q.GetRunScoped(ctx, k.scope, id)
			require.ErrorIs(t, err, store.ErrRunNotFound, state)
			_, _, err = q.GetRunWithCacheVersion(ctx, id)
			require.ErrorIs(t, err, store.ErrRunNotFound, state)
			_, err = q.GetRunStatus(ctx, id)
			require.ErrorIs(t, err, store.ErrRunNotFound, state)
			_, err = q.GetDebugBundle(ctx, id)
			require.ErrorIs(t, err, store.ErrRunNotFound, state)
			_, err = q.GetDebugBundleScoped(ctx, k.scope, id)
			require.ErrorIs(t, err, store.ErrRunNotFound, state)
			lineage, err := q.ListRunLineageScoped(ctx, k.scope, id, 100, nil)
			require.NoError(t, err)
			assert.NotContains(t, runIDs(lineage), id)
			require.NoError(t, q.UpsertRunState(ctx, &domain.RunState{RunID: id, StateKey: "k", Value: []byte(`1`)}))
			saved, err := q.ListRunStateScoped(ctx, k.scope, id)
			require.NoError(t, err)
			assert.Empty(t, saved)
		}
		found, err := q.GetRunsByIDs(ctx, append(ids, parent))
		require.NoError(t, err)
		assert.Equal(t, []string{parent}, lo.Keys(found))
		found, err = q.GetRunsByIDsScoped(ctx, k.scope, append(ids, parent))
		require.NoError(t, err)
		assert.Equal(t, []string{parent}, lo.Keys(found))
	})
}

// RUNS-014: no write of job code that names a run by id, parent or filter changes a pipeline run.
func TestRunKindsMovesRefusePipelineRuns(t *testing.T) {
	k := newRunKinds(t)
	ctx, q := t.Context(), k.q
	parent := k.insert(t, "job", "", time.Minute, domain.RunStateRunning)[domain.RunStateRunning]
	pipelines := k.insert(t, "pipeline", parent, time.Minute, everyRunState...)
	running, dead := pipelines[domain.RunStateRunning], pipelines[domain.RunStateDeadLetter]
	ids := lo.Values(pipelines)
	now := time.Now()

	for _, tc := range []struct {
		name  string
		write func(t *testing.T)
	}{
		{"RUNS-014 a move", func(t *testing.T) {
			move := func(ctx context.Context, from, to domain.RunStateName) error {
				return q.UpdateRunStatus(ctx, pipelines[from], from, to, nil)
			}
			require.ErrorIs(t, move(ctx, domain.RunStateRunning, domain.RunStateCompleted), store.ErrRunConflict)
			require.ErrorIs(t, move(ctx, domain.RunStatePaused, domain.RunStateQueued), store.ErrRunConflict)
			require.ErrorIs(t, move(store.WithRunClaim(ctx, running, 1), domain.RunStateRunning, domain.RunStateCompleted), store.ErrRunConflict)
			require.ErrorIs(t, move(store.WithRunSilentSince(ctx, running, nil), domain.RunStateRunning, domain.RunStateQueued), store.ErrRunConflict)
			require.ErrorIs(t, q.UpdateRunStatusForActiveRun(ctx, running, domain.RunStateRunning, domain.RunStateCompleted, nil, 1), store.ErrRunConflict)
			require.ErrorIs(t, q.UpdateRunStatusScoped(ctx, k.scope, running, domain.RunStateRunning, domain.RunStateCanceled, nil), store.ErrRunNotFound)
			require.ErrorIs(t, q.SnoozeRunWithLock(ctx, running, domain.RunStateRunning, domain.RunStateWaiting, nil), store.ErrRunConflict)
		}},
		{"RUNS-014 a batch of moves", func(t *testing.T) {
			for _, claim := range []int64{0, 1} {
				results, err := q.MoveRuns(ctx, []store.RunMove{{
					RunID: running, From: domain.RunStateRunning, To: domain.RunStateCompleted, Claim: claim,
				}})
				require.NoError(t, err)
				require.Len(t, results, 1)
				require.ErrorIs(t, results[0], store.ErrRunConflict)
			}
		}},
		{"RUNS-014 a bulk cancel by id", func(t *testing.T) {
			job := k.insert(t, "job", "", time.Minute, domain.RunStateQueued)[domain.RunStateQueued]
			canceled, err := q.BulkCancelRuns(ctx, append(ids, job), now, "test")
			require.NoError(t, err)
			require.Len(t, canceled, 1)
			assert.Equal(t, job, canceled[0].ID)
			_, err = q.BulkCancelRunsScoped(ctx, k.scope, ids, now, "test")
			require.ErrorIs(t, err, store.ErrRunNotFound)
		}},
		{"RUNS-014 a bulk cancel by filter", func(t *testing.T) {
			job := k.insert(t, "job", "", time.Minute, domain.RunStateQueued)[domain.RunStateQueued]
			for _, f := range []store.BulkCancelFilter{{}, {JobID: k.job.ID}, {Status: domain.RunStateScheduled}} {
				canceled, err := q.BulkCancelByFilterScoped(ctx, k.scope, f, now, "test")
				require.NoError(t, err)
				assert.NotSubset(t, ids, append(canceled, job))
				assert.Empty(t, lo.Intersect(ids, canceled))
			}
			status, err := q.GetRunStatus(ctx, job)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateCanceled, status)
		}},
		{"RUNS-014 a cancel of children", func(t *testing.T) {
			k.insert(t, "job", parent, time.Minute, domain.RunStateQueued)
			canceled, err := q.CancelChildRunsByParentIDs(ctx, []string{parent}, now, "test")
			require.NoError(t, err)
			assert.EqualValues(t, 1, canceled)
		}},
		{"RUNS-014 a cancel of descendants", func(t *testing.T) {
			child := k.insert(t, "job", parent, time.Minute, domain.RunStateQueued)[domain.RunStateQueued]
			between := k.insert(t, "pipeline", child, time.Minute, domain.RunStateRunning)[domain.RunStateRunning]
			below := k.insert(t, "job", between, time.Minute, domain.RunStateQueued)[domain.RunStateQueued]
			canceled, err := q.CancelRunDescendants(ctx, parent, now, "test")
			require.NoError(t, err)
			assert.EqualValues(t, 1, canceled)
			status, err := q.GetRunStatus(ctx, below)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateQueued, status, "the walk goes through a pipeline run")
		}},
		{"RUNS-014 a new start time", func(t *testing.T) {
			for _, state := range []domain.RunStateName{domain.RunStateScheduled, domain.RunStateQueued, domain.RunStateRunning} {
				require.ErrorIs(t, q.RescheduleRun(ctx, k.scope, pipelines[state], now, nil), store.ErrRunNotFound)
			}
		}},
		{"RUNS-014 metadata, debug mode and key", func(t *testing.T) {
			require.ErrorIs(t, q.UpdateRunMetadata(ctx, running, map[string]string{"a": "b"}), store.ErrRunNotFound)
			require.ErrorIs(t, q.UpdateRunDebugMode(ctx, k.scope, running, true), store.ErrRunNotFound)
			require.ErrorIs(t, q.ResetRunIdempotencyKey(ctx, k.scope, dead), store.ErrRunNotFound)
		}},
		{"RUNS-014 the dead letter calls", func(t *testing.T) {
			require.ErrorIs(t, q.UnmaskDLQRun(ctx, k.scope, dead), store.ErrRunNotFound)
			require.ErrorIs(t, q.PurgeDLQRun(ctx, k.scope, dead), store.ErrRunNotFound)
			require.ErrorIs(t, q.ReplayDeadLetter(ctx, k.scope, dead, nil, func(context.Context, store.DBTX) error {
				return assert.AnError
			}), store.ErrRunNotFound)
			require.NoError(t, k.q.RunInTx(ctx, func(ctx context.Context, tq *store.Queries) error {
				if err := tq.LockDeadLetterRuns(ctx, k.scope, ids); err != nil {
					return err
				}
				// Another session can still lock the run, so the call did not.
				_, err := k.Pool.Exec(context.WithoutCancel(t.Context()), `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE NOWAIT`, dead)
				return err
			}))
		}},
		{"RUNS-014 the cancel of a job's runs", func(t *testing.T) {
			// The statement names the job, and no pipeline run names one. The move refuses it all the same.
			job := k.insert(t, "job", "", time.Minute, domain.RunStateQueued)[domain.RunStateQueued]
			canceled, err := q.CancelActiveRunsForJobExcept(ctx, k.job.ID, parent, "test")
			require.NoError(t, err)
			got := lo.Map(canceled, func(c store.CanceledRun, _ int) string { return c.ID })
			assert.Contains(t, got, job)
			assert.Empty(t, lo.Intersect(ids, got))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "RUNS-014 a cancel of descendants" {
				// The case adds a pipeline run of its own, which is compared by its state.
				tc.write(t)
				var open int
				require.NoError(t, k.Pool.QueryRow(ctx,
					`SELECT count(*) FROM runs WHERE kind = 'pipeline' AND state = 'running'`).Scan(&open))
				assert.Equal(t, 2, open)
				return
			}
			k.unchanged(t, func() { tc.write(t) })
		})
	}

	t.Run("RUNS-014 the end of a child a pipeline run awaits", func(t *testing.T) {
		waiting := pipelines[domain.RunStateWaiting]
		child := k.insert(t, "job", waiting, time.Minute, domain.RunStateRunning)[domain.RunStateRunning]
		mustCreateJobRunEventTrigger(t, ctx, q, k.project, waiting, "waiting", domain.SpawnAwaitEventKeyPrefix+child, now, nil, nil)
		require.NoError(t, q.AwaitRunChild(ctx, waiting))
		k.unchanged(t, func() {
			require.NoError(t, q.UpdateRunStatus(ctx, child, domain.RunStateRunning, domain.RunStateCompleted, nil))
		})
	})
}

// RUNS-014: the loops of the server and the claim take job runs and leave pipeline runs alone.
func TestRunKindsLoopsLeavePipelineRunsAlone(t *testing.T) {
	k := newRunKinds(t)
	ctx, q := t.Context(), k.q
	const old = 90 * 24 * time.Hour
	k.insert(t, "pipeline", "", old, everyRunState...)

	t.Run("RUNS-014 a project with pipeline runs only has nothing to retain", func(t *testing.T) {
		projects, err := q.ListRetentionProjects(ctx, leaderScope)
		require.NoError(t, err)
		assert.Empty(t, projects)
	})
	t.Run("RUNS-014 retention", func(t *testing.T) {
		k.insert(t, "job", "", old, domain.RunStateCompleted, domain.RunStateDeadLetter)
		cutoffs := store.RunRetentionCutoffs{Finished: time.Now().Add(-time.Hour), DeadLetter: time.Now().Add(-time.Hour)}
		k.unchanged(t, func() {
			deleted, err := q.DeleteRetainedRuns(ctx, k.scope, cutoffs, 100)
			require.NoError(t, err)
			assert.EqualValues(t, 2, deleted)
		})
	})
	t.Run("RUNS-014 due runs, retries and snoozes", func(t *testing.T) {
		due := k.insert(t, "job", "", time.Minute, domain.RunStateScheduled, domain.RunStateQueued, domain.RunStateWaiting)
		k.unchanged(t, func() {
			for state, release := range map[domain.RunStateName]func(context.Context, store.DBTX, int) ([]*domain.JobRun, error){
				domain.RunStateScheduled: store.ActivateScheduledRuns,
				domain.RunStateQueued:    store.ReleaseDueRetries,
				domain.RunStateWaiting:   store.WakeSnoozedRuns,
			} {
				released, err := release(ctx, k.Pool, 100)
				require.NoError(t, err)
				assert.Contains(t, lo.Map(released, func(r *domain.JobRun, _ int) string { return r.ID }), due[state])
				assert.Subset(t, lo.Values(due), lo.Map(released, func(r *domain.JobRun, _ int) string { return r.ID }))
			}
		})
	})
	t.Run("RUNS-014 the claim and the repair of lost ready events", func(t *testing.T) {
		pq := queue.NewPgQueQueue(k.Pool, queue.NewPostgresRunWriter(k.Pool), queue.PgQueConfig{
			TickInterval: time.Hour, ConsumerName: "run-kinds-" + newID(), ReceiveWindow: 100,
		})
		require.NoError(t, pq.PrepareRouteForJob(ctx, k.job))
		run := &domain.JobRun{ID: newID(), JobID: k.job.ID, ProjectID: k.project}
		k.unchanged(t, func() {
			require.NoError(t, pq.Enqueue(ctx, run))
			_, err := pq.ReconcileReadyRuns(ctx, 100)
			require.NoError(t, err)
			require.NoError(t, pq.ForceTick(ctx, "http"))
			claimed, err := pq.DequeueN(ctx, 100)
			require.NoError(t, err)
			assert.Contains(t, runIDs(claimed), run.ID)
		})
		var kinds []string
		rows, err := k.Pool.Query(ctx, `SELECT DISTINCT r.kind FROM run_attempts a JOIN runs r ON r.id = a.run_id`)
		require.NoError(t, err)
		kinds, err = pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		assert.Equal(t, []string{"job"}, kinds)
	})
}

// RUNS-014: the statements that must see every kind do: an open pipeline run keeps its key and its
// project, and the purge of the project takes it.
func TestRunKindsStatementsOfEveryKind(t *testing.T) {
	k := newRunKinds(t)
	ctx, q := t.Context(), k.q
	for _, state := range []domain.RunStateName{domain.RunStateRunning, domain.RunStatePaused} {
		id := k.insert(t, "pipeline", "", time.Minute, state)[state]
		_, err := k.Pool.Exec(ctx, `
			INSERT INTO trigger_keys (project_id, scope_kind, scope_id, key, run_id, expires_at)
			VALUES ($1, 'pipeline', $2, $3, $2, now() - interval '1 hour')`, k.project, id, "key-"+string(state))
		require.NoError(t, err)

		t.Run("RUNS-014 the key and the project of a "+string(state)+" pipeline run", func(t *testing.T) {
			freed, err := q.DeleteExpiredIdempotencyEntries(ctx, 100)
			require.NoError(t, err)
			assert.Zero(t, freed)
			require.ErrorIs(t, q.DeleteProject(ctx, k.scope), store.ErrProjectActiveRuns)
		})
		_, err = k.Pool.Exec(ctx, `UPDATE runs SET state = 'completed', finished_at = now() WHERE id = $1`, id)
		require.NoError(t, err)
		freed, err := q.DeleteExpiredIdempotencyEntries(ctx, 100)
		require.NoError(t, err)
		assert.EqualValues(t, 1, freed)
	}

	t.Run("RUNS-014 the purge of a project", func(t *testing.T) {
		require.NoError(t, q.DeleteProject(ctx, k.scope))
		for range 20 {
			_, err := q.PurgeProjectBatch(ctx, k.scope, time.Now().Add(time.Hour), 1000)
			require.NoError(t, err)
		}
		rows, _ := k.pipelineRows(t)
		assert.Equal(t, "[]", rows)
	})
}
