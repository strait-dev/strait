package store

import (
	"context"
	"fmt"
	"log/slog"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// dlqTrimLockSQL takes the trim lock of every project of the runs, in key order. A trim that waits
// for it counts after the one before it committed (specs/deadletter-trim).
const dlqTrimLockSQL = `
SELECT pg_advisory_xact_lock(key) FROM (
	SELECT DISTINCT hashtextextended('dlq-trim:' || r.project_id::text, 0) AS key
	FROM runs r WHERE r.id = ANY($1::uuid[])
	ORDER BY key
) AS projects`

// dlqTrimSQL hides the oldest dead letters of the jobs of $1 past the job limit $2 and the project
// limit $3. A job gives up at most one for each run it brought, and never its only one. What a full
// project still needs after the job limits is taken from its jobs in id order. The choice is
// materialized: a limited, locking subquery joined straight to the update can be rescanned, and
// each rescan would pick further rows.
const dlqTrimSQL = `
WITH entrants AS (
	SELECT r.project_id, r.definition_id, count(*) AS brought
	FROM runs r
	WHERE r.id = ANY($1::uuid[]) AND r.state = 'dead_letter' AND r.visible_until IS NULL
	GROUP BY r.project_id, r.definition_id
),
depths AS (
	SELECT e.project_id, e.definition_id, e.brought,
		(SELECT count(*) FROM runs r WHERE r.project_id = e.project_id AND r.definition_id = e.definition_id
		   AND ` + DeadLetterQueuedSQL + `) AS job_depth,
		(SELECT count(*) FROM runs r WHERE r.project_id = e.project_id
		   AND ` + DeadLetterQueuedSQL + `) AS project_depth
	FROM entrants e
),
job_drops AS (
	SELECT d.*, LEAST(d.brought, GREATEST(d.job_depth - 1, 0)) AS room,
		CASE WHEN $2::int > 0
		     THEN LEAST(d.brought, GREATEST(d.job_depth - 1, 0), GREATEST(d.job_depth - $2::int, 0))
		     ELSE 0 END AS for_job
	FROM depths d
),
project_drops AS (
	SELECT j.*,
		CASE WHEN $3::int > 0 THEN GREATEST(j.project_depth - $3::int - sum(j.for_job) OVER project, 0)
		     ELSE 0 END AS still_over,
		COALESCE(sum(j.room - j.for_job) OVER (project ORDER BY j.definition_id
			ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) AS offered_before
	FROM job_drops j
	WINDOW project AS (PARTITION BY j.project_id)
),
drops AS (
	SELECT project_id, definition_id,
		for_job + LEAST(room - for_job, GREATEST(still_over - offered_before, 0)) AS hide
	FROM project_drops
),
chosen AS MATERIALIZED (
	SELECT oldest.id
	FROM drops d
	CROSS JOIN LATERAL (
		SELECT r.id FROM runs r
		WHERE r.project_id = d.project_id AND r.definition_id = d.definition_id
		  AND ` + DeadLetterQueuedSQL + `
		ORDER BY r.finished_at, r.id
		LIMIT d.hide
		FOR NO KEY UPDATE OF r
	) AS oldest
)
UPDATE runs SET visible_until = now()
FROM chosen
WHERE runs.id = chosen.id AND runs.state = 'dead_letter' AND runs.visible_until IS NULL`

// deadLetterEntrants returns the runs of rows whose move trims the dead-letter queue, and the
// limits it trims to.
func deadLetterEntrants(rows []runMoveRow) ([]string, DLQLimits) {
	var ids []string
	var limits DLQLimits
	for i := range rows {
		move := rows[i].move
		if move.To != domain.RunStateDeadLetter || move.DeadLetterLimits == (DLQLimits{}) {
			continue
		}
		if len(ids) == 0 {
			limits = move.DeadLetterLimits
		}
		ids = append(ids, move.RunID)
	}
	return ids, limits
}

// moveRunsAndTrim runs the batch statement and the trim of the runs it dead-letters as one
// transaction. An error means neither happened.
func (q *Queries) moveRunsAndTrim(ctx context.Context, statement string, args []any, letters []string, limits DLQLimits, out *moveOutcomes) (int, error) {
	batch := &pgx.Batch{}
	batch.Queue(statement, args...)
	batch.Queue(dlqTrimLockSQL, letters)
	batch.Queue(dlqTrimSQL, letters, limits.MaxPerJob, limits.MaxPerProject)

	var count int
	var hidden int64
	// The transaction commits when the batch closes, so its error is the commit's.
	err := q.sendBatch(ctx, batch, func(results pgx.BatchResults) (err error) {
		count, hidden, err = readMoveAndTrim(results, out)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("move runs and trim dead letters: %w", err)
	}
	recordTrim(ctx, hidden)
	return count, nil
}

func recordTrim(ctx context.Context, hidden int64) {
	if hidden > 0 {
		trace.SpanFromContext(ctx).SetAttributes(attribute.Int64("dead_letters_hidden", hidden))
		slog.InfoContext(ctx, "dlq overflow: dropped oldest rows", "rows", hidden)
	}
}

// UpdateRunStatusForActiveRunTrimmed is UpdateRunStatusForActiveRun for a mover that carries the
// dead-letter limits: a move into dead_letter hides the oldest dead letters past them in the
// transaction of the move, as a batch of moves does. The attempt fence is judged first, so a move
// of an attempt the run left hides nothing.
func (q *Queries) UpdateRunStatusForActiveRunTrimmed(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any, attempt int, limits DLQLimits) error {
	if to != domain.RunStateDeadLetter || limits == (DLQLimits{}) {
		return q.UpdateRunStatusForActiveRun(ctx, id, from, to, fields, attempt)
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunStatusForActiveRunTrimmed")
	defer span.End()

	return q.withTx(ctx, func(txQ *Queries) error {
		if err := txQ.updateRunStatusForAttempt(ctx, id, from, to, fields, attempt, nil); err != nil {
			return err
		}
		return txQ.trimDeadLetters(ctx, []string{id}, limits)
	})
}

// UpdateRunStatusTrimmed is UpdateRunStatus for a mover that carries the dead-letter limits and
// moves one run inside a transaction of its own work (a cost budget stop): a move into
// dead_letter hides the oldest dead letters past the limits in the same transaction, so no
// committed state is over the cap. It joins the open transaction, or opens one.
func (q *Queries) UpdateRunStatusTrimmed(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any, limits DLQLimits) error {
	if to != domain.RunStateDeadLetter || limits == (DLQLimits{}) {
		return q.UpdateRunStatus(ctx, id, from, to, fields)
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunStatusTrimmed")
	defer span.End()

	return q.withTx(ctx, func(txQ *Queries) error {
		if err := txQ.UpdateRunStatus(ctx, id, from, to, fields); err != nil {
			return err
		}
		return txQ.trimDeadLetters(ctx, []string{id}, limits)
	})
}

// UpdateRunStatusForActiveRunTrimmedScoped is UpdateRunStatusForActiveRunTrimmed for a run of the
// project; a run outside it is ErrRunNotFound and nothing is trimmed.
func (q *Queries) UpdateRunStatusForActiveRunTrimmedScoped(ctx context.Context, scope ProjectScope, id string, from, to domain.RunStateName, fields map[string]any, attempt int, limits DLQLimits) error {
	if to != domain.RunStateDeadLetter || limits == (DLQLimits{}) {
		return q.UpdateRunStatusForActiveRunScoped(ctx, scope, id, from, to, fields, attempt)
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunStatusForActiveRunTrimmedScoped")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update run status: %w", err)
	}
	within, err := bindRunTenant(ctx, scope)
	if err != nil {
		return fmt.Errorf("update run status: %w", err)
	}
	return q.withTx(ctx, func(txQ *Queries) error {
		if err := txQ.updateRunStatusForAttempt(ctx, id, from, to, fields, attempt, within); err != nil {
			return err
		}
		return txQ.trimDeadLetters(ctx, []string{id}, limits)
	})
}

// trimDeadLetters hides the oldest dead letters past the limits in the queues of letters, in the
// transaction it runs in.
func (q *Queries) trimDeadLetters(ctx context.Context, letters []string, limits DLQLimits) error {
	if _, err := q.db.Exec(ctx, dlqTrimLockSQL, letters); err != nil {
		return fmt.Errorf("lock dead-letter queues: %w", err)
	}
	tag, err := q.db.Exec(ctx, dlqTrimSQL, letters, limits.MaxPerJob, limits.MaxPerProject)
	if err != nil {
		return fmt.Errorf("trim dead letters: %w", err)
	}
	recordTrim(ctx, tag.RowsAffected())
	return nil
}

func readMoveAndTrim(results pgx.BatchResults, out *moveOutcomes) (count int, hidden int64, err error) {
	cursor, err := results.Query()
	if err != nil {
		return 0, 0, fmt.Errorf("batch move: %w", err)
	}
	if count, err = readMovedRows(cursor, out); err != nil {
		return 0, 0, err
	}
	if _, err := results.Exec(); err != nil {
		return 0, 0, fmt.Errorf("lock dead-letter queues: %w", err)
	}
	tag, err := results.Exec()
	if err != nil {
		return 0, 0, fmt.Errorf("trim dead letters: %w", err)
	}
	return count, tag.RowsAffected(), nil
}
