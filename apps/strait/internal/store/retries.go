package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
)

// The retry timer of a run is runs.next_retry_at. A queued run is not claimed before it, and the
// queue sends the ready event when it passes.

// ScheduleRetry sets the time before which the run is not claimed. attempt is the attempt the
// run is on or is about to start; a caller whose attempt the run has passed changes nothing.
// Repeating the call is a no-op.
func (q *Queries) ScheduleRetry(ctx context.Context, runID string, at time.Time, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ScheduleRetry")
	defer span.End()

	var claim *int64
	if generation, ok := runClaimGeneration(ctx, runID); ok {
		claim = &generation
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	if _, err := q.db.Exec(ctx, `
		UPDATE runs SET next_retry_at = $2::timestamptz
		WHERE id = $1::uuid
		  AND attempt IN ($3::int, $3::int - 1)
		  AND state IN ('scheduled', 'queued', 'running', 'waiting', 'paused')
		  AND ($4::bigint IS NULL OR ready_generation = $4::bigint)
		  AND next_retry_at IS DISTINCT FROM $2::timestamptz`,
		runID, at, attempt, claim); err != nil {
		return fmt.Errorf("schedule retry: %w", err)
	}
	return nil
}

// ClearRetry removes the run's retry timer.
func (q *Queries) ClearRetry(ctx context.Context, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClearRetry")
	defer span.End()

	if _, err := q.db.Exec(ctx,
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		`UPDATE runs SET next_retry_at = NULL WHERE id = $1 AND next_retry_at IS NOT NULL`, runID); err != nil {
		return fmt.Errorf("clear retry: %w", err)
	}
	return nil
}

// ReadyRetries returns up to limit queued runs whose retry time has passed.
func (q *Queries) ReadyRetries(ctx context.Context, limit int) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadyRetries")
	defer span.End()

	if limit <= 0 {
		limit = 500
	}
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	rows, err := q.db.Query(ctx, `
		SELECT id FROM runs
		WHERE state = 'queued' AND index_state = 'active' AND next_retry_at <= now()
		ORDER BY next_retry_at, id
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("ready retries: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// CountPendingRetries returns the number of unfinished runs that wait on a retry timer.
func (q *Queries) CountPendingRetries(ctx context.Context) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CountPendingRetries")
	defer span.End()

	var count int
	// run-kinds: job, workflow, agent, external. It finds runs by index_state.
	err := q.db.QueryRow(ctx, `
		SELECT count(*) FROM runs
		WHERE next_retry_at IS NOT NULL
		  AND index_state IN `+runUnfinishedIndexStates).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count retries: %w", err)
	}
	return count, nil
}
