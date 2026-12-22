package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/domain"
)

// workerAnswerRow is a WorkerAnswer as the statement of RecordWorkerAnswers reads it.
type workerAnswerRow struct {
	Ord        int             `json:"ord"`
	TaskID     string          `json:"task_id"`
	WorkerID   string          `json:"worker_id"`
	RunID      string          `json:"run_id"`
	Attempt    int             `json:"attempt"`
	Claim      int64           `json:"claim"`
	GatewayID  string          `json:"gateway_id"`
	Status     string          `json:"status"`
	Error      string          `json:"error"`
	Output     json.RawMessage `json:"output,omitempty"`
	DurationMS int64           `json:"duration_ms"`
	AckedForUS int64           `json:"acked_for_us"`
}

// workerAnswerRows are the answers a statement for the project can store, each under its place in answers.
func workerAnswerRows(projectID string, answers []WorkerAnswer) []workerAnswerRow {
	rows := make([]workerAnswerRow, 0, len(answers))
	named := make(map[string]bool, len(answers))
	for i := range answers {
		a := &answers[i]
		if a.Attempt <= 0 || a.ProjectID != projectID || named[a.TaskID] {
			continue
		}
		named[a.TaskID] = true
		row := workerAnswerRow{
			Ord: i, TaskID: a.TaskID, WorkerID: a.WorkerID, RunID: a.RunID, Attempt: a.Attempt, Claim: a.Claim,
			GatewayID: a.GatewayID, Status: a.Status, Error: a.Error, DurationMS: a.DurationMS, AckedForUS: a.AckedFor.Microseconds(),
		}
		if len(a.Output) > 0 && json.Valid(a.Output) {
			row.Output = a.Output
		}
		rows = append(rows, row)
	}
	return rows
}

// RecordWorkerAnswers is RecordWorkerAnswer for the answers of one project that arrive together. It returns one
// receipt for each, in order. Of two answers to one task the first counts.
//
// The statement waits for no lock, and it stores all of them or none. ErrWorkerTaskLocked says that another
// transaction holds one of the tasks, and an error that RefusalOf knows says that the database will never take one
// of the answers. The caller then divides the batch to find which. The ids are UUIDs.
func (q *Queries) RecordWorkerAnswers(ctx context.Context, scope ProjectScope, answers []WorkerAnswer) ([]WorkerTaskReceipt, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordWorkerAnswers")
	defer span.End()
	span.SetAttributes(attribute.Int("batch.size", len(answers)))

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("record worker answers: %w", err)
	}
	rows := workerAnswerRows(projectID, answers)
	receipts := make([]WorkerTaskReceipt, len(answers))
	if len(rows) == 0 {
		return receipts, nil
	}
	input, err := json.Marshal(rows)
	if err != nil {
		return nil, fmt.Errorf("record worker answers: encode: %w", err)
	}

	cursor, err := q.db.Query(ctx, `
WITH answers AS (
	SELECT * FROM jsonb_to_recordset($1::jsonb) AS a(
		ord int, task_id uuid, worker_id text, run_id uuid, attempt int, claim bigint, gateway_id text,
		status text, error text, output jsonb, duration_ms bigint, acked_for_us bigint)
	WHERE a.ord BETWEEN 0 AND 2147483647
),
target AS MATERIALIZED (
	SELECT l.id, a.*
	FROM (SELECT * FROM answers ORDER BY task_id) a
	CROSS JOIN LATERAL (
		SELECT t.id FROM worker_tasks t
		WHERE t.id = a.task_id AND t.worker_id = a.worker_id AND t.project_id = $2 AND t.run_id = a.run_id
		  AND t.attempt = a.attempt AND t.status IN ('assigned', 'accepted')
		  AND (a.gateway_id = '' OR EXISTS (
		      SELECT 1 FROM workers w WHERE w.id = a.worker_id AND w.project_id = $2 AND w.gateway_id = a.gateway_id))
		  AND (a.claim = 0 OR COALESCE((t.call->>'claim')::bigint, a.claim) = a.claim)
		FOR UPDATE OF t NOWAIT
	) l
)
UPDATE worker_tasks t
SET status = $3, result_status = a.status, result_error = NULLIF(a.error, ''), result_output = a.output,
	result_duration_ms = a.duration_ms, result_received_at = now(),
	accepted_at = COALESCE(t.accepted_at, now() - NULLIF(a.acked_for_us, 0) * interval '1 microsecond')
FROM target a
WHERE t.id = a.id
RETURNING a.ord, COALESCE(t.engine_id, '')`, input, projectID, string(domain.WorkerTaskStatusResultReceived))
	if err != nil {
		return nil, workerAnswersError(err)
	}
	var ord int
	var engineID string
	_, err = pgx.ForEachRow(cursor, []any{&ord, &engineID}, func() error {
		receipts[ord] = WorkerTaskReceipt{Stored: true, EngineID: engineID}
		return nil
	})
	if err != nil {
		return nil, workerAnswersError(err)
	}
	return receipts, nil
}

func workerAnswersError(err error) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == pgLockNotAvailable {
		return ErrWorkerTaskLocked
	}
	return fmt.Errorf("record worker answers: %w", err)
}
