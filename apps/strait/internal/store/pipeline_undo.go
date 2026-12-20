package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The undo of a pipeline run is the undo_state of the run, one compensation_runs row for each step to
// undo, and the undo timer that moves them. Everything here but BeginPipelineUndo and
// WakePipelineUndo runs in the transaction that fired the timer, which holds the pipeline run.

// undoTimer arms the undo timer of the rows selection yields, or brings it forward. It never moves a
// timer back: a wake that raced the firing would be lost.
func undoTimer(selection string) string {
	return "INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)\n\t" + selection + "\n\t" +
		"ON CONFLICT (kind, subject_id) DO UPDATE SET fire_at = LEAST(timers.fire_at, EXCLUDED.fire_at), attempts = 0, last_error = NULL"
}

// BeginPipelineUndo starts the undo of a final pipeline run of the project in the caller's
// transaction. It reports false when the run is not final, completed, or has an undo already.
func (q *Queries) BeginPipelineUndo(ctx context.Context, scope ProjectScope, pipelineRunID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BeginPipelineUndo")
	defer span.End()
	return q.beginPipelineUndo(ctx, scope, pipelineRunID, "")
}

// BeginPipelineUndoOnFailure is BeginPipelineUndo for a run that has just failed or timed out. It
// reports false too when the version the run was made from does not ask for an undo on failure.
func (q *Queries) BeginPipelineUndoOnFailure(ctx context.Context, scope ProjectScope, pipelineRunID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BeginPipelineUndoOnFailure")
	defer span.End()
	return q.beginPipelineUndo(ctx, scope, pipelineRunID, `
			  AND EXISTS (SELECT 1 FROM pipeline_versions v
				WHERE v.pipeline_id = r.definition_id AND v.version = r.job_version AND v.undo_on_failure)`)
}

func (q *Queries) beginPipelineUndo(ctx context.Context, scope ProjectScope, pipelineRunID, asked string) (bool, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("begin pipeline undo: %w", err)
	}
	var begun int
	if err := q.db.QueryRow(ctx, `
		WITH begun AS (
			UPDATE runs r SET undo_state = 'running'
			WHERE r.id = $1 AND r.kind = 'pipeline' AND r.project_id = $2
			  AND r.undo_state IS NULL AND r.state IN ('failed', 'timed_out', 'canceled')`+asked+`
			RETURNING `+pipelineRunEventColumns+`
		),
		event AS (`+pipelineRunEvents(topicPipelineRunUndoChanged, "begun", pipelineRunEndFields)+`),
		due AS (`+undoTimer(`SELECT 'undo', id::text, project_id, environment_id, now() FROM begun`)+`)
		SELECT count(*) FROM begun`, pipelineRunID, projectID).Scan(&begun); err != nil {
		return false, fmt.Errorf("begin pipeline undo: %w", err)
	}
	return begun == 1, nil
}

// WakePipelineUndo makes the undo timer of a pipeline run due after delay, unless it is due sooner.
// A run whose undo is not under way is left alone.
func (q *Queries) WakePipelineUndo(ctx context.Context, scope ProjectScope, pipelineRunID string, delay time.Duration) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.WakePipelineUndo")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("wake pipeline undo: %w", err)
	}
	if _, err := q.db.Exec(ctx, undoTimer(`SELECT 'undo', id::text, project_id, environment_id, now() + $3::interval
		FROM runs WHERE id = $1 AND kind = 'pipeline' AND project_id = $2 AND undo_state = 'running'`),
		pipelineRunID, projectID, delay); err != nil {
		return fmt.Errorf("wake pipeline undo: %w", err)
	}
	return nil
}

// EndPipelineUndo records how the undo of a pipeline run of the project ended.
func (q *Queries) EndPipelineUndo(ctx context.Context, scope ProjectScope, pipelineRunID string, state domain.UndoState) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EndPipelineUndo")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("end pipeline undo: %w", err)
	}
	// The event is the outer statement, so its count is that of the runs changed.
	tag, err := q.db.Exec(ctx, `
		WITH ended AS (
			UPDATE runs r SET undo_state = $3
			WHERE r.id = $1 AND r.kind = 'pipeline' AND r.project_id = $2 AND r.undo_state = 'running'
			RETURNING `+pipelineRunEventColumns+`
		)
		`+pipelineRunEvents(topicPipelineRunUndoChanged, "ended", pipelineRunEndFields), pipelineRunID, projectID, string(state))
	if err != nil {
		return fmt.Errorf("end pipeline undo: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("end pipeline undo: %w", ErrPipelineRunStatusConflict)
	}
	return nil
}

// CancelIdleJobRunsByPipelineRun cancels the job runs of the steps of the project's pipeline run that
// no worker has: those that never started and those between two attempts. An undo must not wait for
// work that has not begun, and that work must not begin beside it. A running one is left to end.
func (q *Queries) CancelIdleJobRunsByPipelineRun(ctx context.Context, scope ProjectScope, pipelineRunID string, finishedAt time.Time, reason string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelIdleJobRunsByPipelineRun")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("cancel idle job runs: %w", err)
	}
	query := moveRunsSQL(q.jobWebhookAttempts(),
		// state-ok: the steps of the pipeline run name their runs by id.
		//
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		`SELECT r.id FROM runs r
		 JOIN pipeline_step_runs wsr ON wsr.job_run_id = r.id
		 WHERE wsr.pipeline_run_id = $3::uuid AND r.state IN ('scheduled', 'queued', 'waiting', 'paused')
		   AND r.project_id = $4::uuid
		 ORDER BY r.id FOR UPDATE OF r`,
		runCancelSet,
		`SELECT count(*) FROM moved`,
	)
	var count int64
	if err := q.db.QueryRow(ctx, query, finishedAt, reason, pipelineRunID, projectID).Scan(&count); err != nil {
		return 0, fmt.Errorf("cancel idle job runs: %w", err)
	}
	return count, nil
}

// UndoStepWork is what a step of an ended pipeline run left behind, as its undo plan needs it.
type UndoStepWork struct {
	StepRunID string
	StepRef   string
	Status    domain.StepRunStatus
	Output    json.RawMessage
	// OutputRef is set in place of Output, and ResultRef of Result, when the value is in object storage.
	OutputRef *domain.ValueRef
	// JobRunID is the step's job run, or empty for a step that has none.
	JobRunID string
	// State is the state of the step's job run, or empty for a step that has none.
	State         domain.RunStateName
	FailureReason domain.FailureReason
	Result        json.RawMessage
	ResultRef     *domain.ValueRef
	// Late is what the job answered after its run was canceled or timed out.
	Late json.RawMessage
	// Started says that a worker had the job run at least once.
	Started bool
	// UnderWay says that a worker may still be doing the step's work, for at most LeaseLeft more if
	// that is known. It is over once the job answers or the lease of the last attempt runs out.
	UnderWay  bool
	LeaseLeft time.Duration
}

// ListUndoStepWork reads what every step of the project's pipeline run left behind. A scope of one environment leaves
// out the steps that ListStepRunsByPipelineRunScoped leaves out; an undo needs the whole project.
func (q *Queries) ListUndoStepWork(ctx context.Context, scope TenantScope, pipelineRunID string) ([]UndoStepWork, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListUndoStepWork")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list undo step work: %w", err)
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	query := `
		SELECT pipeline_step_runs.id, step_ref, pipeline_step_runs.status, pipeline_step_runs.output, pipeline_step_runs.output_ref, COALESCE(r.id::text, ''),
		       r.state, r.failure_reason, r.result, r.result_ref, a.late_result, a.run_id IS NOT NULL,
		       COALESCE(r.state IN ` + runUnfinishedStates + ` OR (r.state IN ('canceled', 'timed_out')
		           AND a.outcome IS DISTINCT FROM 'failed' AND a.late_result IS NULL
		           AND a.heartbeat_at + a.lease_duration > now()), false),
		       COALESCE(GREATEST(extract(epoch FROM a.heartbeat_at + a.lease_duration - now()), 0), 0)::float8
		FROM pipeline_step_runs
		LEFT JOIN runs r ON r.id = pipeline_step_runs.job_run_id AND r.project_id = $2::uuid
		LEFT JOIN LATERAL (
			SELECT * FROM run_attempts l WHERE l.run_id = r.id ORDER BY l.attempt_number DESC LIMIT 1
		) a ON true
		WHERE pipeline_step_runs.pipeline_run_id = $1 AND ` + stepRunOfProject("$1", "$2")
	args := sqlArgs{pipelineRunID, projectID}
	if environmentID != "" {
		query += stepRunInEnvironment(args.add(environmentID))
	}
	rows, err := q.db.Query(ctx, query+` ORDER BY pipeline_step_runs.created_at, pipeline_step_runs.id`, args...)
	if err != nil {
		return nil, fmt.Errorf("list undo step work: %w", err)
	}
	work, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (UndoStepWork, error) {
		var w UndoStepWork
		var output, result, late []byte
		var state *domain.RunStateName
		var left float64
		err := row.Scan(&w.StepRunID, &w.StepRef, &w.Status, &output, &w.OutputRef, &w.JobRunID, &state, &w.FailureReason,
			&result, &w.ResultRef, &late, &w.Started, &w.UnderWay, &left)
		if state != nil {
			w.State = *state
		}
		w.Output, w.Result, w.Late = output, result, late
		w.LeaseLeft = time.Duration(left * float64(time.Second))
		return w, err
	})
	if err != nil {
		return nil, fmt.Errorf("list undo step work: %w", err)
	}
	return work, nil
}

// CreateUndoSteps stores the plan of an undo. A step the undo already has keeps its row. Each new step with an
// OriginalOutputRef takes the value from its owner in from, by the id of the undo step.
func (q *Queries) CreateUndoSteps(ctx context.Context, scope ProjectScope, steps []domain.CompensationRun, from map[string]ValueOwner) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateUndoSteps")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("create undo steps: %w", err)
	}
	ids, runs := make([]string, len(steps)), make([]string, len(steps))
	stepRuns, refs := make([]string, len(steps)), make([]string, len(steps))
	jobs, inputs := make([]string, len(steps)), make([]string, len(steps))
	originals := make([]*string, len(steps))
	for i := range steps {
		ids[i], runs[i], stepRuns[i] = steps[i].ID, steps[i].PipelineRunID, steps[i].StepRunID
		refs[i], jobs[i], inputs[i] = steps[i].StepRef, steps[i].CompensationJobID, string(steps[i].Input)
		originals[i] = valueRefText(steps[i].OriginalOutputRef)
	}
	rows, err := q.db.Query(ctx, `
		INSERT INTO compensation_runs (id, pipeline_run_id, step_run_id, step_ref, compensation_job_id, status, input, original_output_ref)
		SELECT i.id, i.run_id, i.step_run_id, i.ref, i.job_id, 'pending', i.input::jsonb, i.original_output_ref::jsonb
		FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::uuid[], $6::text[], $7::text[])
			AS i(id, run_id, step_run_id, ref, job_id, input, original_output_ref)
		ON CONFLICT (pipeline_run_id, step_ref) DO NOTHING
		RETURNING id::text`, ids, runs, stepRuns, refs, jobs, inputs, originals)
	if err != nil {
		return fmt.Errorf("create undo steps: %w", err)
	}
	created, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("create undo steps: %w", err)
	}
	var takes []ValueTake
	for i := range steps {
		if ref := steps[i].OriginalOutputRef; ref != nil && slices.Contains(created, ids[i]) {
			takes = append(takes, ValueTake{Owner: StepValueOwner(projectID, ids[i]), From: from[ids[i]], Ref: *ref})
		}
	}
	if err := TakeEachBigValue(ctx, q.db, takes); err != nil {
		return fmt.Errorf("take outputs to undo: %w", err)
	}
	return nil
}

// SettleUndoSteps records the end of the running undo steps whose job run is final. A step whose job
// run is gone can never answer, so it ends as failed.
func (q *Queries) SettleUndoSteps(ctx context.Context, scope ProjectScope, pipelineRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SettleUndoSteps")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("settle undo steps: %w", err)
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	rows, err := q.db.Query(ctx, `
		WITH settled AS (
		UPDATE compensation_runs c
		SET status = CASE WHEN e.state = 'completed' THEN 'completed' ELSE 'failed' END,
		    output = e.result,
		    output_ref = e.result_ref,
		    error = CASE WHEN e.state IS DISTINCT FROM 'completed'
		        THEN COALESCE(NULLIF(e.error, ''), 'the undo job ended with status ' || COALESCE(e.state, 'unknown')) END,
		    finished_at = COALESCE(e.finished_at, now())
		FROM (
			SELECT s.id, r.state, r.result, r.result_ref, r.error, r.finished_at
			FROM compensation_runs s
			LEFT JOIN runs r ON r.id = s.job_run_id AND r.project_id = $2::uuid
			WHERE s.pipeline_run_id = $1 AND s.status = 'running'
			  AND (r.id IS NULL OR r.state NOT IN `+runUnfinishedStates+`)
		) e
		WHERE c.id = e.id AND c.status = 'running'
		RETURNING c.id, c.job_run_id, c.output_ref
		)
		SELECT id::text, job_run_id::text, output_ref FROM settled WHERE output_ref IS NOT NULL`, pipelineRunID, projectID)
	if err != nil {
		return fmt.Errorf("settle undo steps: %w", err)
	}
	takes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (ValueTake, error) {
		var id, jobRunID string
		var take ValueTake
		err := row.Scan(&id, &jobRunID, &take.Ref)
		take.Owner, take.From = StepValueOwner(projectID, id), RunValueOwner(projectID, jobRunID)
		return take, err
	})
	if err != nil {
		return fmt.Errorf("settle undo steps: %w", err)
	}
	if err := TakeEachBigValue(ctx, q.db, takes); err != nil {
		return fmt.Errorf("take results of undo steps: %w", err)
	}
	return nil
}

// StartUndoSteps marks pending undo steps running with the job run that undoes each.
func (q *Queries) StartUndoSteps(ctx context.Context, scope ProjectScope, ids, jobRunIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.StartUndoSteps")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("start undo steps: %w", err)
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE compensation_runs c SET status = 'running', job_run_id = i.job_run_id, started_at = now()
		FROM unnest($1::uuid[], $2::uuid[]) AS i(id, job_run_id)
		WHERE c.id = i.id AND c.status = 'pending'`, ids, jobRunIDs)
	if err != nil {
		return fmt.Errorf("start undo steps: %w", err)
	}
	if tag.RowsAffected() != int64(len(ids)) {
		return fmt.Errorf("start undo steps: %w", ErrStepRunStarted)
	}
	return nil
}

// FailUndoStep ends a pending undo step that cannot be started.
func (q *Queries) FailUndoStep(ctx context.Context, scope ProjectScope, id, reason string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FailUndoStep")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("fail undo step: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		UPDATE compensation_runs SET status = 'failed', error = $2, finished_at = now()
		WHERE id = $1 AND status = 'pending'`, id, reason); err != nil {
		return fmt.Errorf("fail undo step: %w", err)
	}
	return nil
}

// ListUndoSteps returns the undo steps of the project's pipeline run in the order they were planned. A scope
// of one environment leaves out an undo step when its step, or the job run that undoes it, is in another environment.
func (q *Queries) ListUndoSteps(ctx context.Context, scope TenantScope, pipelineRunID string) ([]domain.CompensationRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListUndoSteps")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list undo steps: %w", err)
	}
	query := `
		SELECT id, pipeline_run_id, step_run_id, step_ref, compensation_job_id,
		       job_run_id, status, input, original_output_ref, output, output_ref, error, started_at, finished_at, created_at
		FROM compensation_runs
		WHERE pipeline_run_id = $1 AND ` + stepRunOfProject("$1", "$2")
	args := sqlArgs{pipelineRunID, projectID}
	if environmentID != "" {
		query += undoStepInEnvironment(args.add(environmentID))
	}
	rows, err := q.db.Query(ctx, query+` ORDER BY id`, args...)
	if err != nil {
		return nil, fmt.Errorf("list undo steps: %w", err)
	}
	steps, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.CompensationRun, error) {
		var run domain.CompensationRun
		var jobRunID, errMsg *string
		var input, output []byte
		err := row.Scan(&run.ID, &run.PipelineRunID, &run.StepRunID, &run.StepRef, &run.CompensationJobID,
			&jobRunID, &run.Status, &input, &run.OriginalOutputRef, &output, &run.OutputRef, &errMsg, &run.StartedAt, &run.FinishedAt, &run.CreatedAt)
		if jobRunID != nil {
			run.JobRunID = *jobRunID
		}
		if errMsg != nil {
			run.Error = *errMsg
		}
		run.Input, run.Output = input, output
		return run, err
	})
	if err != nil {
		return nil, fmt.Errorf("list undo steps: %w", err)
	}
	return steps, nil
}

// undoStepInEnvironment holds the undo steps of a query over compensation_runs to the environment bound at param. A job
// run that retention deleted is judged by where its job is now.
func undoStepInEnvironment(param string) string {
	// run-kinds: job. An undo step starts runs of its undo job only.
	return ofStepRunInEnvironment("compensation_runs.step_run_id", param) + `
		AND (compensation_runs.job_run_id IS NULL OR COALESCE(
			(SELECT r.environment_id FROM runs r WHERE r.id = compensation_runs.job_run_id),
			(SELECT j.environment_id FROM jobs j WHERE j.id = compensation_runs.compensation_job_id)) = ` + param + `)`
}

// HasPipelineRetry reports whether the project has a retry or a replay of the pipeline run.
func (q *Queries) HasPipelineRetry(ctx context.Context, scope ProjectScope, pipelineRunID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.HasPipelineRetry")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return false, fmt.Errorf("find retry of pipeline run: %w", err)
	}
	var exists bool
	if err := q.db.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM runs WHERE replay_of_run_id = $1 AND kind = 'pipeline' AND project_id = $2)`,
		pipelineRunID, projectID).Scan(&exists); err != nil {
		return false, fmt.Errorf("find retry of pipeline run: %w", err)
	}
	return exists, nil
}

// StartRunsHeldByUndo lets go the retries that waited for the undo of the project's pipeline run: each
// gets its start time, and its timeout counts from now. It returns their ids, and the caller starts
// their steps in the same transaction.
func (q *Queries) StartRunsHeldByUndo(ctx context.Context, scope ProjectScope, pipelineRunID string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.StartRunsHeldByUndo")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("start runs held by undo: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		WITH held AS MATERIALIZED (
			SELECT id FROM runs
			WHERE kind = 'pipeline' AND id IN (SELECT run_id FROM pipeline_undo_waits WHERE project_id = $2 AND waits_for_undo_of = $1)
			  AND project_id = $2 AND started_at IS NULL AND state IN ('running', 'paused')
			ORDER BY id FOR NO KEY UPDATE
		),
		started AS (
			UPDATE runs w
			SET started_at = now(), deadline_at = now() + (w.deadline_at - w.created_at)
			FROM held h WHERE w.id = h.id AND w.kind = 'pipeline'
			RETURNING w.id, w.project_id, w.environment_id, w.deadline_at
		),
		timer AS (`+timerInsert(`SELECT 'pipeline_timeout', id::text, project_id, environment_id, deadline_at
			FROM started WHERE deadline_at IS NOT NULL`)+`)
		SELECT id::text FROM started ORDER BY id`, pipelineRunID, projectID)
	if err != nil {
		return nil, fmt.Errorf("start runs held by undo: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("start runs held by undo: %w", err)
	}
	return ids, nil
}
