package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrPipelineDeadLetterNotFound means the project has no such dead letter.
var ErrPipelineDeadLetterNotFound = errors.New("pipeline dead letter not found")

// deadLetterErrorLimit bounds the error text a dead letter keeps.
const deadLetterErrorLimit = 2000

const deadLetterColumns = `id::text, project_id::text, kind, subject_id,
	COALESCE(pipeline_run_id::text, ''), attempts, last_error, dead_at`

func scanDeadLetter(row pgx.CollectableRow) (domain.PipelineDeadLetter, error) {
	var letter domain.PipelineDeadLetter
	err := row.Scan(&letter.ID, &letter.ProjectID, &letter.Kind, &letter.SubjectID,
		&letter.PipelineRunID, &letter.Attempts, &letter.LastError, &letter.DeadAt)
	return letter, err
}

// DeadLetterTimer moves a timer whose last allowed attempt failed to the dead
// letters, where it waits for a replay. It returns nil when the timer is gone.
func (q *Queries) DeadLetterTimer(ctx context.Context, kind TimerKind, subjectID, cause string) (*domain.PipelineDeadLetter, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeadLetterTimer")
	defer span.End()

	// A subject that is a run, a step run or a pipeline run has a uuid.
	var subjectUUID *string
	if _, err := uuid.Parse(subjectID); err == nil {
		subjectUUID = &subjectID
	}
	rows, err := q.db.Query(ctx, `
		WITH gone AS (
			DELETE FROM timers WHERE kind = $1 AND subject_id = $2
			RETURNING project_id, environment_id, kind, subject_id, attempts
		)
		INSERT INTO pipeline_dead_letters (project_id, environment_id, kind, subject_id, pipeline_run_id, attempts, last_error)
		SELECT project_id, environment_id, kind, subject_id,
		       CASE kind
		           WHEN 'sleep' THEN (SELECT pipeline_run_id FROM event_triggers WHERE id = $2)
		           WHEN 'event_timeout' THEN (SELECT pipeline_run_id FROM event_triggers WHERE id = $2)
		           WHEN 'approval_timeout' THEN (SELECT pipeline_run_id FROM pipeline_step_approvals WHERE id = $2)
		           WHEN 'step_advance' THEN (SELECT pipeline_run_id FROM pipeline_step_runs WHERE id = $3::uuid)
		           WHEN 'pipeline_timeout' THEN $3::uuid
		           WHEN 'undo' THEN $3::uuid
		           WHEN 'run_deadline' THEN (
		               SELECT s.pipeline_run_id FROM runs r
		               JOIN pipeline_step_runs s ON s.id = r.pipeline_step_run_id
		               WHERE r.id = $3::uuid AND r.kind <> 'pipeline')
		       END,
		       attempts + 1, left($4, $5)
		FROM gone
		ON CONFLICT (kind, subject_id) DO UPDATE
		SET attempts = EXCLUDED.attempts, last_error = EXCLUDED.last_error, dead_at = now()
		RETURNING `+deadLetterColumns,
		kind, subjectID, subjectUUID, cause, deadLetterErrorLimit)
	if err != nil {
		return nil, fmt.Errorf("dead letter timer: %w", err)
	}
	letter, err := pgx.CollectExactlyOneRow(rows, scanDeadLetter)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // The timer was already gone; the caller tests for nil.
	}
	if err != nil {
		return nil, fmt.Errorf("dead letter timer: %w", err)
	}
	return &letter, nil
}

// ListPipelineDeadLetters returns the project's dead letters, newest first.
// cursor is the dead_at and id of the last one already returned.
func (q *Queries) ListPipelineDeadLetters(ctx context.Context, scope ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.PipelineDeadLetter, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListPipelineDeadLetters")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list pipeline dead letters: %w", err)
	}

	args := sqlArgs{projectID}
	query := `
		SELECT ` + deadLetterColumns + `
		FROM pipeline_dead_letters
		WHERE project_id = $1` +
		keysetAfter(&args, cursor, "dead_at", "id", newestFirst) +
		keysetOrder("dead_at", "id", newestFirst) + " LIMIT " + args.add(limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list pipeline dead letters: %w", err)
	}
	letters, err := pgx.CollectRows(rows, scanDeadLetter)
	if err != nil {
		return nil, fmt.Errorf("list pipeline dead letters: %w", err)
	}
	return letters, nil
}

// ReplayPipelineDeadLetter turns a dead letter back into a timer that is due now
// with no failed attempts, and returns what it was.
func (q *Queries) ReplayPipelineDeadLetter(ctx context.Context, scope ProjectScope, id string) (*domain.PipelineDeadLetter, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReplayPipelineDeadLetter")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("replay pipeline dead letter: %w", err)
	}
	if _, err := uuid.Parse(id); err != nil {
		return nil, ErrPipelineDeadLetterNotFound
	}
	rows, err := q.db.Query(ctx, `
		WITH gone AS (
			DELETE FROM pipeline_dead_letters WHERE id = $1 AND project_id = $2
			RETURNING *
		),
		due AS (`+timerInsert("SELECT kind, subject_id, project_id, environment_id, now() FROM gone")+`)
		SELECT `+deadLetterColumns+` FROM gone`, id, projectID)
	if err != nil {
		return nil, fmt.Errorf("replay pipeline dead letter: %w", err)
	}
	letter, err := pgx.CollectExactlyOneRow(rows, scanDeadLetter)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPipelineDeadLetterNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("replay pipeline dead letter: %w", err)
	}
	return &letter, nil
}

// stepAdvanceInsert creates the step_advance timers of the steps a selection
// names. A step that already has one keeps its attempts, and a dead letter stays
// dead until it is replayed. selection yields id, project_id, environment_id,
// fire_at, attempts and last_error.
func stepAdvanceInsert(selection string) string {
	return `INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at, attempts, last_error)
		SELECT 'step_advance', due.id::text, due.project_id, due.environment_id, due.fire_at, due.attempts, due.last_error
		FROM (` + selection + `) AS due
		WHERE NOT EXISTS (
			SELECT 1 FROM pipeline_dead_letters d WHERE d.kind = 'step_advance' AND d.subject_id = due.id::text
		)
		ON CONFLICT (kind, subject_id) DO NOTHING`
}

// RetryStepAdvances records that the transition of these steps rolled back:
// after delay the timer driver runs it again. failures is how many attempts the
// failure used up.
func (q *Queries) RetryStepAdvances(ctx context.Context, stepRunIDs []string, failures int, cause string, delay time.Duration) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RetryStepAdvances")
	defer span.End()

	_, err := q.db.Exec(ctx, stepAdvanceInsert(`
		SELECT s.id, r.project_id, r.environment_id, now() + $2::interval AS fire_at, $3::integer AS attempts, left($4, $5) AS last_error
		FROM pipeline_step_runs s
		JOIN runs r ON r.id = s.pipeline_run_id AND r.kind = 'pipeline'
		WHERE s.id = ANY($1::uuid[])`), stepRunIDs, delay, failures, cause, deadLetterErrorLimit)
	if err != nil {
		return fmt.Errorf("retry step advances: %w", err)
	}
	return nil
}

// ScheduleStepRepairs gives a step_advance timer to up to limit steps of
// running pipeline runs that stopped moving: one that ended and was never counted
// for its dependents, and a ready step that nobody started while nothing else in
// its run is in flight. A step advances its run in the transaction that ends it,
// so this only finds work whose process died or that was written outside that
// path. grace keeps it clear of a step that is being advanced right now.
// ListOrphanedStepRuns finds the steps whose job run ended unreported.
func (q *Queries) ScheduleStepRepairs(ctx context.Context, grace time.Duration, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ScheduleStepRepairs")
	defer span.End()

	tag, err := q.db.Exec(ctx, stepAdvanceInsert(`
		SELECT stalled.id, stalled.project_id, stalled.environment_id, now() AS fire_at, 0 AS attempts, NULL::text AS last_error
		FROM (
			SELECT s.id, r.project_id, r.environment_id
			FROM pipeline_step_runs s
			JOIN runs r ON r.id = s.pipeline_run_id AND r.kind = 'pipeline'
			WHERE NOT s.advanced
			  AND s.status IN ('completed', 'failed', 'skipped', 'canceled')
			  AND s.finished_at <= now() - $1::interval
			  AND r.index_state = 'pipeline_running'
			UNION
			SELECT ready.id, r.project_id, r.environment_id
			FROM pipeline_step_runs ready
			JOIN runs r ON r.id = ready.pipeline_run_id AND r.kind = 'pipeline'
			WHERE ready.status IN ('pending', 'waiting')
			  AND ready.deps_completed >= ready.deps_required
			  AND ready.started_at IS NULL
			  AND ready.created_at <= now() - $1::interval
			  AND r.index_state = 'pipeline_running'
			  AND (r.started_at IS NOT NULL OR NOT EXISTS (SELECT 1 FROM pipeline_undo_waits u WHERE u.run_id = r.id))
			  AND NOT EXISTS (
			      SELECT 1 FROM pipeline_step_runs busy
			      WHERE busy.pipeline_run_id = ready.pipeline_run_id
			        AND (busy.status = 'running'
			             OR (busy.status = 'waiting' AND busy.started_at IS NOT NULL)
			             OR busy.finished_at > now() - $1::interval)
			  )
		) AS stalled
		WHERE NOT EXISTS (
			SELECT 1 FROM timers t WHERE t.kind = 'step_advance' AND t.subject_id = stalled.id::text
		)
		LIMIT $2`), grace, limit)
	if err != nil {
		return 0, fmt.Errorf("schedule step repairs: %w", err)
	}
	return tag.RowsAffected(), nil
}
