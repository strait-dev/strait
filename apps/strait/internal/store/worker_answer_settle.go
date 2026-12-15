package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// AnsweredClaim is the claim a worker's recorded answer belongs to, and how the answer ended it.
type AnsweredClaim struct {
	RunID string
	// TaskID is the assignment the worker answered.
	TaskID  string
	Attempt int
	// Claim is the claim generation the task was given for, 0 for a task that does not say. Such an
	// answer is judged by its attempt alone.
	Claim     int64
	Succeeded bool
	// Error is the error the attempt records when this answer failed it.
	Error string
}

// SettleIgnoredWorkerAnswer reports whether the claim of an answer still holds its run, so that the
// answer may move it. When it does not, the answer is ignored, and the run gets one event that says so.
//
// Two answers get no event, because nothing was lost: one that moved the run before its task was
// closed, and one of a run its own claim put into waiting. A claim that no longer holds a run never
// does again, so false is final. True may be out of date by the time it is read: the move checks the
// claim once more (WithRunClaim). A run that is gone holds nothing.
func (q *Queries) SettleIgnoredWorkerAnswer(ctx context.Context, scope ProjectScope, answer AnsweredClaim) (held bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SettleIgnoredWorkerAnswer")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("settle ignored worker answer: %w", err)
	}
	outcome := "failed"
	if answer.Succeeded {
		outcome = "succeeded"
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	err = q.db.QueryRow(ctx, `
WITH answered AS MATERIALIZED (
	SELECT r.id, r.state, r.attempt = $3 AND ($4::bigint = 0 OR `+runHeldClaim("r", 4)+`) AS current
	FROM runs r
	WHERE r.id = $1::uuid AND r.project_id = $2::uuid
),
noted AS (
	INSERT INTO run_events (run_id, type, level, message, data)
	SELECT a.id, 'worker_result_ignored', 'warn', 'a worker answered after the run had moved on, and its result was ignored',
	       jsonb_build_object('attempt', $3::int, 'assignment_id', $5::text)
	FROM answered a
	WHERE NOT (a.current AND a.state IN ('running', 'waiting'))
	  AND NOT EXISTS (
		SELECT 1 FROM run_attempts t
		WHERE t.run_id = a.id AND t.attempt_number = $3 AND ($4::bigint = 0 OR t.claim_generation = $4)
		  AND t.outcome = $6::text AND ($6::text = 'succeeded' OR t.error = $7::text))
	  AND NOT EXISTS (
		SELECT 1 FROM run_events e
		WHERE e.run_id = a.id AND e.type = 'worker_result_ignored' AND e.data ->> 'assignment_id' = $5::text)
)
SELECT a.current AND a.state = 'running' FROM answered a`,
		answer.RunID, projectID, answer.Attempt, answer.Claim, answer.TaskID, outcome, answer.Error).Scan(&held)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("settle ignored worker answer: %w", err)
	}
	return held, nil
}
