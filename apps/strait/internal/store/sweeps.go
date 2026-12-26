package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// Background deletes. Every statement here is bounded, runs in a short
// transaction of its own, and takes no queue-style locks. specs/retention models
// the run and engine sweeps against triggers and replays.

// The windows no sweep may cut into.
const (
	// SweepKeyWindow is how long after a run finished its idempotency key may
	// still answer with it.
	SweepKeyWindow = 24 * time.Hour
	// SweepEngineWindow is how long the rows that deduplicate a run's ready
	// events are kept after the run ends.
	SweepEngineWindow = 7 * 24 * time.Hour
	// SweepBufferGrace is how long past its fire time a buffered trigger is kept
	// for its poller before it is dropped.
	SweepBufferGrace = 24 * time.Hour
)

const (
	// sweepRunTimelineBudget bounds the timeline rows one run batch deletes. A
	// run is deleted whole, so a batch may pass it by one run's timeline.
	sweepRunTimelineBudget = 50_000
	// sweepFinalStates must list the states of idx_runs_finished for the run
	// sweeps to use it. A final state reads the same in state and in index_state.
	sweepFinalStates = `'completed', 'failed', 'timed_out', 'expired', 'canceled', 'dead_letter'`
)

// sweepStepBudget bounds the steps one batch of pipeline runs deletes, the way
// sweepRunTimelineBudget bounds the timelines of a batch of the other runs.
const sweepStepBudget = 10_000

// RetentionProject is how long one project keeps its finished runs.
type RetentionProject struct {
	ProjectID      string
	RunsDays       int
	DeadLetterDays int
	// Own says that the project has settings of its own. RunsDays is the default
	// of the runs that are no pipeline runs when it has none.
	Own bool
}

// finishedRunProjects is the body of a recursive CTE named name that lists the
// projects with a run in the index states given. It steps through the index of
// those states one project at a time rather than reading every run.
func finishedRunProjects(name, states string) string {
	// run-kinds: all. It finds runs by index_state, which says the kind.
	return name + `(project_id) AS (
			(SELECT project_id FROM runs WHERE index_state IN ` + states + ` ORDER BY project_id LIMIT 1)
			UNION ALL
			SELECT (SELECT r.project_id FROM runs r
			        WHERE r.index_state IN ` + states + ` AND r.project_id > ` + name + `.project_id
			        ORDER BY r.project_id LIMIT 1)
			FROM ` + name + `
			WHERE ` + name + `.project_id IS NOT NULL
		)`
}

// ListRetentionProjects returns the projects that hold finished runs of any
// kind, with their retention settings. Soft-deleted projects are left out: their
// runs stay until the purge, so a revived project loses nothing.
func (q *Queries) ListRetentionProjects(ctx context.Context, system SystemScope) ([]RetentionProject, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRetentionProjects")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list retention projects: %w", err)
	}
	var projects []RetentionProject
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		rows, err := tq.db.Query(ctx, `
		WITH RECURSIVE `+finishedRunProjects("held", "("+sweepFinalStates+")")+`,
		`+finishedRunProjects("held_pipelines", pipelineRunFinalIndexStates)+`
		SELECT h.project_id::text,
		       COALESCE(s.retention_runs_days, $1),
		       COALESCE(s.retention_dead_letter_days, s.retention_runs_days, $1),
		       s.project_id IS NOT NULL
		FROM (SELECT project_id FROM held UNION SELECT project_id FROM held_pipelines) h
		LEFT JOIN project_settings s ON s.project_id = h.project_id
		WHERE h.project_id IS NOT NULL AND `+liveProject("h.project_id"), domain.DefaultRunRetentionDays)
		if err != nil {
			return err
		}
		projects, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (RetentionProject, error) {
			var p RetentionProject
			err := row.Scan(&p.ProjectID, &p.RunsDays, &p.DeadLetterDays, &p.Own)
			return p, err
		})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("list retention projects: %w", err)
	}
	return projects, nil
}

// RunRetentionCutoffs are the times before which a project's finished runs are
// no longer kept.
type RunRetentionCutoffs struct {
	// Finished applies to every final state but dead_letter.
	Finished time.Time
	// DeadLetter applies to dead_letter runs.
	DeadLetter time.Time
}

// retainedRunDue is the condition of a run DeleteRetainedRuns may delete. $3 is
// the later cutoff, $4 the one of dead letters, $5 the one of other final states
// and $6 the idempotency window in seconds.
//
// run-kinds: all. The original is found by its id.
const retainedRunDue = `
	r.project_id = $1
	AND r.kind <> 'pipeline'
	AND r.state IN (` + sweepFinalStates + `) AND r.index_state IN (` + sweepFinalStates + `)
	AND r.finished_at < $3::timestamptz
	AND r.finished_at < CASE WHEN r.state = 'dead_letter' THEN $4::timestamptz ELSE $5::timestamptz END
	AND r.finished_at < now() - make_interval(secs => $6)
	AND NOT EXISTS (
		SELECT 1 FROM jobs j
		WHERE j.id = r.definition_id
		  AND r.created_at >= now() - make_interval(secs => GREATEST(
			COALESCE(j.dedup_window_secs, 0),
			CASE WHEN j.rate_limit_max > 0 THEN COALESCE(j.rate_limit_window_secs, 0) ELSE 0 END)))
	AND NOT EXISTS (
		SELECT 1 FROM pipeline_step_runs s
		JOIN runs w ON w.id = s.pipeline_run_id AND w.kind = 'pipeline'
		WHERE s.id = r.pipeline_step_run_id
		  AND (w.state IN ('running', 'paused') OR w.undo_state = 'running'))
	AND NOT EXISTS (SELECT 1 FROM runs original WHERE original.id = r.replay_of_run_id)`

// DeleteRetainedRuns deletes up to limit runs of one project that finished
// before their cutoff, with their child rows, in one transaction. Whatever the
// cutoffs say, it keeps a run that still answers its idempotency key, a run its
// job's payload deduplication or rate limit window still counts, a run of a
// pipeline run that has not finished, and a replay whose original still exists:
// the replay is the only record that a dead letter has left its queue
// (specs/replay-retention). It deletes no pipeline run: DeleteRetainedPipelineRuns
// does.
func (q *Queries) DeleteRetainedRuns(ctx context.Context, scope ProjectScope, cutoffs RunRetentionCutoffs, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteRetainedRuns")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("delete retained runs: %w", err)
	}
	latest := cutoffs.Finished
	if cutoffs.DeadLetter.After(latest) {
		latest = cutoffs.DeadLetter
	}

	var deleted int64
	err = q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		deleted = 0
		ids, err := tq.sweepRunIDs(ctx, retainedRunDue, sweepRunTimeline, "finished_at, id", projectID, limit,
			latest, cutoffs.DeadLetter, cutoffs.Finished, SweepKeyWindow.Seconds())
		if err != nil || len(ids) == 0 {
			return err
		}
		// A run deleted before the engine window ends leaves its ready-event
		// rows dated at its end, so the engine sweep still counts from there.
		//
		// run-kinds: job, workflow, agent, external. sweepRunIDs chose the runs with the conditions above.
		if _, err := tq.db.Exec(ctx, `
			UPDATE strait_pgque_ready_events e SET emitted_at = r.finished_at
			FROM runs r
			WHERE e.run_id = ANY($1::uuid[]) AND r.id = e.run_id AND r.finished_at > e.emitted_at`, ids); err != nil {
			return fmt.Errorf("date ready events: %w", err)
		}
		// The waits a run opened go with it.
		if _, err := tq.db.Exec(ctx,
			`DELETE FROM run_waits WHERE job_run_id = ANY($1::uuid[]) AND project_id = $2`, ids, projectID); err != nil {
			return fmt.Errorf("delete waits of runs: %w", err)
		}
		// run-kinds: job, workflow, agent, external. sweepRunIDs chose the runs with the conditions above.
		return tq.db.QueryRow(ctx, runDeleteSQL(`SELECT id FROM runs WHERE id = ANY($1::uuid[]) FOR UPDATE`), ids).Scan(&deleted)
	})
	if err != nil {
		return 0, fmt.Errorf("delete retained runs: %w", err)
	}
	return deleted, nil
}

// DeleteRetainedPipelineRuns deletes up to limit pipeline runs of one project
// that finished before the time given, with their steps, in one transaction. It
// keeps a run that still answers its idempotency key, one that is being undone,
// and one that still has a run below it: a job run of a step or of its undo, or a
// child pipeline run. So a pipeline run goes after its members, whatever keeps
// those longer.
func (q *Queries) DeleteRetainedPipelineRuns(ctx context.Context, scope ProjectScope, finishedBefore time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteRetainedPipelineRuns")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("delete retained pipeline runs: %w", err)
	}
	var deleted int64
	err = q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		deleted = 0
		// run-kinds: all. It takes pipeline runs, and any run below one holds it back.
		ids, err := tq.sweepRunIDs(ctx, `
			r.project_id = $1
			AND r.kind = 'pipeline'
			AND r.index_state IN `+pipelineRunFinalIndexStates+`
			AND r.undo_state IS DISTINCT FROM 'running'
			AND r.finished_at < $3::timestamptz
			AND r.finished_at < now() - make_interval(secs => $4)
			AND NOT EXISTS (
				SELECT 1 FROM pipeline_step_runs s JOIN runs m ON m.id = s.job_run_id
				WHERE s.pipeline_run_id = r.id)
			AND NOT EXISTS (
				SELECT 1 FROM compensation_runs c JOIN runs m ON m.id = c.job_run_id
				WHERE c.pipeline_run_id = r.id)
			AND NOT EXISTS (SELECT 1 FROM runs child WHERE child.parent_run_id = r.id AND child.kind = 'pipeline')`,
			sweepRunSteps, "finished_at, id", projectID, limit, finishedBefore, SweepKeyWindow.Seconds())
		if err != nil || len(ids) == 0 {
			return err
		}
		// The steps go before their runs, in one statement for the batch.
		if _, err := tq.db.Exec(ctx, deleteStepsOfPipelineRunsSQL, ids); err != nil {
			return fmt.Errorf("delete steps: %w", err)
		}
		return tq.db.QueryRow(ctx,
			deletePipelineRunsSQL(`SELECT id FROM runs WHERE id = ANY($1::uuid[]) AND kind = 'pipeline'`), ids).Scan(&deleted)
	})
	if err != nil {
		return 0, fmt.Errorf("delete retained pipeline runs: %w", err)
	}
	return deleted, nil
}

// deleteStepsOfPipelineRunsSQL deletes the rows that hang off the steps of the
// pipeline runs $1 names, and the steps. It lets go of the outputs that the steps and the undo steps keep in
// object storage.
var deleteStepsOfPipelineRunsSQL = `
	WITH decisions AS (DELETE FROM pipeline_step_decisions WHERE pipeline_run_id = ANY($1::uuid[])),
	undone AS (DELETE FROM compensation_runs WHERE pipeline_run_id = ANY($1::uuid[]) RETURNING id, pipeline_run_id),
	steps AS (DELETE FROM pipeline_step_runs WHERE pipeline_run_id = ANY($1::uuid[]) RETURNING id, pipeline_run_id),
	step_owners AS (
		SELECT r.project_id, s.id FROM (SELECT id, pipeline_run_id FROM steps UNION ALL SELECT id, pipeline_run_id FROM undone) s
		JOIN runs r ON r.id = s.pipeline_run_id AND r.kind = 'pipeline'
	),
	` + strings.TrimSuffix(releaseBigValues("step_owners", ValueOwnerStep), ",\n") + `
	SELECT count(*) FROM steps`

// sweepWeight counts the rows that go with a run r, and is how many of them one
// batch deletes. A run is deleted whole, so a batch may pass it by one run.
type sweepWeight struct {
	rows   string
	budget int
}

var (
	sweepRunTimeline = sweepWeight{
		// The journal of a workflow run goes with it, up to the step limit of a run, so it weighs too.
		rows: `COALESCE((SELECT c.events FROM run_timeline_counts c WHERE c.run_id = r.id), 0)
			+ CASE WHEN r.kind = 'workflow' THEN (SELECT count(*) FROM workflow_run_steps s WHERE s.run_id = r.id) ELSE 0 END`,
		budget: sweepRunTimelineBudget,
	}
	sweepRunSteps = sweepWeight{
		rows:   `(SELECT count(*) FROM pipeline_step_runs s WHERE s.pipeline_run_id = r.id)`,
		budget: sweepStepBudget,
	}
)

// sweepRunIDs locks up to limit runs matching where, first by order, and returns
// the leading ones whose weight fits one batch. The row locks make Postgres
// check where again against a run that changed while the statement waited. where
// reads runs as r and binds $1 to the project, $2 to the limit and args from $3.
// order names plain run columns.
func (q *Queries) sweepRunIDs(ctx context.Context, where string, weight sweepWeight, order, projectID string, limit int, args ...any) ([]string, error) {
	bound := append([]any{projectID, limit}, args...)
	// run-kinds: all. where says which.
	rows, err := q.db.Query(ctx, `
		SELECT id::text FROM (
			SELECT locked.id,
			       sum(locked.weight + 1) OVER (ORDER BY `+order+`) - locked.weight - 1 AS ahead
			FROM (
				SELECT r.id, r.finished_at, `+weight.rows+` AS weight
				FROM runs r
				WHERE `+where+`
				ORDER BY `+order+`
				LIMIT $2
				FOR UPDATE
			) locked
		) weighed
		WHERE ahead < `+strconv.Itoa(weight.budget), bound...)
	if err != nil {
		return nil, fmt.Errorf("choose runs: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("choose runs: %w", err)
	}
	return ids, nil
}

// deleteRunSideRows deletes the rows of sweepRunSideTables and workflowRunSideTables, and the cleanup links, for runs
// that are deleted without runDeleteSQL. The runs still exist: the rows only a workflow run has are looked for only
// for the ids that are workflow runs.
func (q *Queries) deleteRunSideRows(ctx context.Context, ids []string) error {
	for _, table := range sweepRunSideTables {
		if _, err := q.db.Exec(ctx, `DELETE FROM `+table+` WHERE run_id = ANY($1::uuid[])`, ids); err != nil {
			return fmt.Errorf("delete %s of runs: %w", table, err)
		}
	}
	// Only a workflow run has a journal, a pause or a cleanup link.
	rows, err := q.db.Query(ctx, `SELECT id::text FROM runs WHERE id = ANY($1::uuid[]) AND kind = 'workflow'`, ids)
	if err != nil {
		return fmt.Errorf("find workflow runs: %w", err)
	}
	workflowIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("find workflow runs: %w", err)
	}
	// A batch of job runs reads no partition of the journal.
	if len(workflowIDs) == 0 {
		return nil
	}
	for _, table := range workflowRunSideTables {
		if _, err := q.db.Exec(ctx, `DELETE FROM `+table+` WHERE run_id = ANY($1::uuid[])`, workflowIDs); err != nil {
			return fmt.Errorf("delete %s of runs: %w", table, err)
		}
	}
	if _, err := q.db.Exec(ctx, workflowCleanupLinksDeleteSQL, workflowIDs); err != nil {
		return fmt.Errorf("delete workflow_cleanups of runs: %w", err)
	}
	return nil
}

// workflowCleanupLinksDeleteSQL deletes the links of workflow runs and their cleanup runs that name a deleted
// workflow run on either side. The table has no run_id, so it is not one of workflowRunSideTables.
const workflowCleanupLinksDeleteSQL = `DELETE FROM workflow_cleanups
WHERE parent_run_id = ANY($1::uuid[]) OR cleanup_run_id = ANY($1::uuid[])`

// sweepRunSideTables are the tables whose rows hang off a run by run_id with no foreign key, so a delete of the run
// deletes them itself.
var sweepRunSideTables = []string{
	"run_checkpoints", "run_child_waits", "run_iterations", "run_outputs", "run_resource_snapshots", "run_state",
	"run_timeline_counts", "worker_tasks",
}

// workflowRunSideTables are the tables of sweepRunSideTables that only a workflow run has rows in. The journal is
// one: it is partitioned by day and has no foreign key. A delete looks in them only for the workflow runs it
// deletes, so a batch of job runs reads no partition of the journal.
var workflowRunSideTables = []string{"workflow_run_steps", "workflow_run_pauses"}

// AnalyticsExportLagging reports whether an event written before the given time
// is still waiting to be published or exported. The export reads parts of a run
// from its row, so runs and inbound events are not deleted while it is behind. An
// event the relay gave up on does not count: it is never exported.
func (q *Queries) AnalyticsExportLagging(ctx context.Context, system SystemScope, before time.Time) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AnalyticsExportLagging")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return false, fmt.Errorf("check analytics export lag: %w", err)
	}
	var lagging bool
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		return tq.db.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM (
					SELECT created_at FROM event_outbox
					WHERE published_at IS NULL AND failed_at IS NULL
					ORDER BY seq LIMIT 1
				) pending WHERE pending.created_at < $1
			) OR EXISTS (
				SELECT 1 FROM (
					SELECT created_at FROM event_outbox
					WHERE `+outboxAwaitsExport+`
					ORDER BY seq LIMIT 1
				) unexported WHERE unexported.created_at < $1
			)`, before).Scan(&lagging)
	})
	if err != nil {
		return false, fmt.Errorf("check analytics export lag: %w", err)
	}
	return lagging, nil
}

// SweepReadyEvents deletes up to limit ready-event rows whose run ended, or was
// last announced if the run is gone, more than SweepEngineWindow ago.
func (q *Queries) SweepReadyEvents(ctx context.Context, system SystemScope, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepReadyEvents")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep ready events: %w", err)
	}
	var deleted int64
	// A session that cannot see a run must not take its row for a deleted run's.
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		tag, err := tq.db.Exec(ctx, `
			DELETE FROM strait_pgque_ready_events
			WHERE ctid = ANY(ARRAY(
				SELECT e.ctid FROM strait_pgque_ready_events e
				WHERE e.emitted_at < now() - make_interval(secs => $1)
				  AND NOT EXISTS (
					SELECT 1 FROM runs r
					WHERE r.id = e.run_id
					  AND (r.state NOT IN (`+sweepFinalStates+`)
					       OR r.finished_at IS NULL
					       OR r.finished_at >= now() - make_interval(secs => $1)))
				ORDER BY e.emitted_at
				LIMIT $2
			))`, SweepEngineWindow.Seconds(), limit)
		deleted = tag.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("sweep ready events: %w", err)
	}
	return deleted, nil
}

// SweepParkedRuns deletes up to limit parked rows whose run is no longer queued
// at the generation it was parked at. Such a row holds nothing back; it only
// takes space.
func (q *Queries) SweepParkedRuns(ctx context.Context, system SystemScope, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepParkedRuns")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep parked runs: %w", err)
	}
	var deleted int64
	// A session that cannot see a run must not take its row for a deleted run's.
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		tag, err := tq.db.Exec(ctx, `
			DELETE FROM run_parked
			WHERE ctid = ANY(ARRAY(
				SELECT p.ctid FROM run_parked p
				WHERE NOT EXISTS (
					SELECT 1 FROM runs r
					WHERE r.id = p.run_id AND r.state = 'queued' AND r.ready_generation = p.ready_generation)
				LIMIT $1
			))`, limit)
		deleted = tag.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("sweep parked runs: %w", err)
	}
	return deleted, nil
}

// SweepDeadLetterEvents deletes up to limit PgQue dead letter events older than
// SweepEngineWindow. A ready event that ends there is a record for an operator:
// the ready-run reconciler sends the run again from the runs table.
func (q *Queries) SweepDeadLetterEvents(ctx context.Context, system SystemScope, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepDeadLetterEvents")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep dead letter events: %w", err)
	}
	var deleted int64
	if err := q.db.QueryRow(ctx, `SELECT queue_purge_dead_letter(make_interval(secs => $1), $2)`,
		SweepEngineWindow.Seconds(), limit).Scan(&deleted); err != nil {
		return 0, fmt.Errorf("sweep dead letter events: %w", err)
	}
	return deleted, nil
}

// SweepRetainedEvents deletes up to limit inbound events that were older than their
// project's event retention at asOf, each project's oldest first. asOf is the time
// the caller read before it asked AnalyticsExportLagging: counted on the clock of
// this statement, a pass that stalls in between would delete an event that was too
// young when it asked (specs/retention). An event with a key stays
// while a run of the project that is older than it has not ended, because that run
// may still wait for it. A soft-deleted project keeps its events until the purge.
func (q *Queries) SweepRetainedEvents(ctx context.Context, system SystemScope, asOf time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepRetainedEvents")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep inbound events: %w", err)
	}
	var deleted int64
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		// held walks the index from one project to the next, so a pass costs one
		// probe per project with events instead of a read of every kept event.
		//
		// run-kinds: job, workflow, agent, external, pipeline. Any run may wait for an event.
		tag, err := tq.db.Exec(ctx, `
			WITH RECURSIVE held(project_id) AS (
				(SELECT project_id FROM events ORDER BY project_id LIMIT 1)
				UNION ALL
				SELECT (SELECT e.project_id FROM events e
				        WHERE e.project_id > held.project_id
				        ORDER BY e.project_id LIMIT 1)
				FROM held
				WHERE held.project_id IS NOT NULL
			)
			DELETE FROM events
			WHERE id IN (
				SELECT due.id FROM held h
				LEFT JOIN project_settings s ON s.project_id = h.project_id
				CROSS JOIN LATERAL (
					SELECT e.id FROM events e
					WHERE e.project_id = h.project_id
					  AND e.received_at < $3::timestamptz - make_interval(days => COALESCE(s.retention_events_days, $1))
					  AND (e.event_key IS NULL OR NOT EXISTS (
						SELECT 1 FROM runs r
						WHERE r.project_id = h.project_id AND r.created_at <= e.received_at
						  AND (r.index_state IN `+runUnfinishedIndexStates+` OR r.index_state IN `+pipelineRunOpenIndexStates+`)))
					ORDER BY e.received_at
					LIMIT $2) due
				WHERE h.project_id IS NOT NULL AND `+liveProject("h.project_id")+`
				LIMIT $2)`, domain.DefaultEventRetentionDays, limit, asOf)
		deleted = tag.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("sweep inbound events: %w", err)
	}
	return deleted, nil
}

// SweepWebhookDeliveries deletes up to limit webhook deliveries of any project that
// were made before the given time and are delivered or dead. One that may still be
// sent stays, however old.
func (q *Queries) SweepWebhookDeliveries(ctx context.Context, system SystemScope, before time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepWebhookDeliveries")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep webhook deliveries: %w", err)
	}
	var deleted int
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		var err error
		deleted, err = tq.DeleteOldWebhookDeliveries(ctx, before, limit)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("sweep webhook deliveries: %w", err)
	}
	return int64(deleted), nil
}

// SweepNotificationDeliveries is SweepWebhookDeliveries for the deliveries of
// notification channels, whose final states are delivered and failed.
func (q *Queries) SweepNotificationDeliveries(ctx context.Context, system SystemScope, before time.Time, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepNotificationDeliveries")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep notification deliveries: %w", err)
	}
	var deleted int64
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		// The oldest rows are read without a lock and locked in id order, the order
		// a claim takes its rows in (specs/rowclaim). The condition on status is
		// written so that the second read goes by the primary key.
		tag, err := tq.db.Exec(ctx, `
			WITH picked AS MATERIALIZED (
				SELECT id FROM notification_deliveries
				WHERE status IN ('delivered', 'failed') AND created_at < $1
				ORDER BY created_at
				LIMIT $2
			), locked AS MATERIALIZED (
				SELECT l.id
				FROM (SELECT id FROM picked ORDER BY id) p
				CROSS JOIN LATERAL (
					SELECT n.id FROM notification_deliveries n
					WHERE n.id = p.id AND n.status || '' IN ('delivered', 'failed') AND n.created_at < $1
					FOR UPDATE OF n
				) l
			)
			DELETE FROM notification_deliveries
			USING locked
			WHERE notification_deliveries.id = locked.id`, before, limit)
		deleted = tag.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("sweep notification deliveries: %w", err)
	}
	return deleted, nil
}

// SweepStaleBuffers deletes up to limit debounce rows, and up to limit batch
// items, whose fire time is more than SweepBufferGrace past. Their triggers never
// start. Each dropped debounce trigger is recorded as a trigger.rejected event in
// the same transaction. It returns how many rows it dropped.
func (q *Queries) SweepStaleBuffers(ctx context.Context, system SystemScope, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepStaleBuffers")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep stale buffers: %w", err)
	}
	var deleted int64
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		// The delete tests the fire time itself, so a trigger that moves it while
		// the statement waits keeps its row.
		debounced, err := tq.dropStaleDebounces(ctx, limit)
		if err != nil {
			return err
		}
		// A batch item is due its job's window after it arrived. Items are never
		// updated, so nothing can move one while this runs.
		batched, err := tq.db.Exec(ctx, `
			DELETE FROM batch_buffer
			WHERE id IN (
				SELECT b.id FROM batch_buffer b
				LEFT JOIN jobs j ON j.id = b.job_id
				WHERE b.created_at < now() - make_interval(secs => $1)
				  AND b.created_at + make_interval(secs => COALESCE(j.batch_window_secs, 0))
				      < now() - make_interval(secs => $1)
				ORDER BY b.created_at
				LIMIT $2)`, SweepBufferGrace.Seconds(), limit)
		if err != nil {
			return fmt.Errorf("batch items: %w", err)
		}
		deleted = debounced + batched.RowsAffected()
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("sweep stale buffers: %w", err)
	}
	return deleted, nil
}

// dropStaleDebounces deletes up to limit debounce rows long past their fire
// time and records each as a rejected trigger.
func (q *Queries) dropStaleDebounces(ctx context.Context, limit int) (int64, error) {
	rows, err := q.db.Query(ctx, `
		DELETE FROM debounce_pending
		WHERE fire_at < now() - make_interval(secs => $1)
		  AND id IN (
			SELECT id FROM debounce_pending
			WHERE fire_at < now() - make_interval(secs => $1)
			ORDER BY fire_at
			LIMIT $2)
		RETURNING id::text, project_id::text, job_id::text`, SweepBufferGrace.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("debounce rows: %w", err)
	}
	dropped, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (OutboxEvent, error) {
		var projectID string
		rejection := domain.TriggerRejection{TargetType: domain.RejectedTargetJob, Reason: domain.RejectedExpired}
		if err := row.Scan(&rejection.PendingID, &projectID, &rejection.TargetID); err != nil {
			return OutboxEvent{}, err
		}
		payload, err := json.Marshal(rejection)
		if err != nil {
			return OutboxEvent{}, fmt.Errorf("marshal rejection: %w", err)
		}
		id, err := uuid.NewV7()
		if err != nil {
			return OutboxEvent{}, fmt.Errorf("generate event id: %w", err)
		}
		aggregateType, aggregateID := rejection.Aggregate()
		return OutboxEvent{
			ID: id.String(), ProjectID: projectID, Topic: domain.TriggerRejectedTopic,
			AggregateType: aggregateType, AggregateID: aggregateID, Payload: payload,
		}, nil
	})
	if err != nil {
		return 0, fmt.Errorf("debounce rows: %w", err)
	}
	if err := insertOutboxEvents(ctx, q.db, dropped); err != nil {
		return 0, fmt.Errorf("record dropped debounce triggers: %w", err)
	}
	return int64(len(dropped)), nil
}

// SweepExpiredKeys deletes keys and short-lived entries past their own expiry:
// API idempotency keys, trigger keys, job memory, CLI device codes and saved simulations.
func (q *Queries) SweepExpiredKeys(ctx context.Context, system SystemScope) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepExpiredKeys")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep expired keys: %w", err)
	}
	var deleted int64
	for _, sweep := range []func(context.Context) (int64, error){
		func(ctx context.Context) (int64, error) { return q.CleanExpiredIdempotencyKeys(ctx, system) },
		func(ctx context.Context) (n int64, err error) {
			err = q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
				n, err = tq.DeleteExpiredIdempotencyEntries(ctx, 0)
				return err
			})
			return n, err
		},
		func(ctx context.Context) (n int64, err error) {
			err = q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
				n, err = tq.DeleteExpiredJobMemory(ctx)
				return err
			})
			return n, err
		},
		q.CleanupExpiredDeviceCodes,
		q.sweepPipelineSimulations,
	} {
		n, err := sweep(ctx)
		deleted += n
		if err != nil {
			return deleted, fmt.Errorf("sweep expired keys: %w", err)
		}
	}
	return deleted, nil
}

// inEveryProject runs fn in a transaction that sees every project's rows. A
// pooled connection that never had the project setting shows none of a protected
// table, and a sweep on it would quietly do nothing. It is for background jobs
// only: joined to a request's transaction it would widen it.
func (q *Queries) inEveryProject(ctx context.Context, fn func(ctx context.Context, tq *Queries) error) error {
	return q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		if err := tq.EnterPlatformScope(ctx); err != nil {
			return err
		}
		return fn(ctx, tq)
	})
}
