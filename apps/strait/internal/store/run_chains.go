package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// RunChain is what a run that ended owes: the start of what its job chains to. The statement that
// ends the run writes it.
type RunChain struct {
	RunID     string
	ProjectID string
	// Generation tells the chain of one end of the run from the chain of a later one.
	Generation int64
	// Attempts counts the claims of this generation, the one that returned it included.
	Attempts int
	// Since is when the run ended.
	Since time.Time
}

// ClaimRunChains takes up to limit due chains, oldest first, and keeps them from other claimers for
// lease. A claimer that meets a row another one holds waits for it and then passes it over.
func (q *Queries) ClaimRunChains(ctx context.Context, system SystemScope, limit int, lease time.Duration) ([]RunChain, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimRunChains")
	defer span.End()
	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("claim run chains: %w", err)
	}

	const query = `
WITH due AS (
	SELECT run_id FROM run_chains WHERE due_at <= now()
	ORDER BY due_at, run_id LIMIT $1 FOR UPDATE
)
UPDATE run_chains c SET attempts = c.attempts + 1, due_at = now() + $2::bigint * INTERVAL '1 microsecond'
FROM due WHERE c.run_id = due.run_id
RETURNING c.run_id, c.project_id, c.generation, c.attempts, c.created_at`

	var chains []RunChain
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		rows, err := tq.db.Query(ctx, query, limit, lease.Microseconds())
		if err != nil {
			return err
		}
		chains, err = pgx.CollectRows(rows, pgx.RowToStructByPos[RunChain])
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("claim run chains: %w", err)
	}
	return chains, nil
}

// FinishRunChain deletes a claimed chain. The chain of a later end of the run stays.
func (q *Queries) FinishRunChain(ctx context.Context, system SystemScope, chain RunChain) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FinishRunChain")
	defer span.End()
	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("finish run chain: %w", err)
	}

	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		_, err := tq.db.Exec(ctx, `DELETE FROM run_chains WHERE run_id = $1 AND generation = $2`,
			chain.RunID, chain.Generation)
		return err
	})
	if err != nil {
		return fmt.Errorf("finish run chain: %w", err)
	}
	return nil
}

// RetryRunChain makes a claimed chain due again after backoff and keeps why it was not started.
func (q *Queries) RetryRunChain(ctx context.Context, system SystemScope, chain RunChain, backoff time.Duration, cause string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RetryRunChain")
	defer span.End()
	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("retry run chain: %w", err)
	}

	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		_, err := tq.db.Exec(ctx, `
			UPDATE run_chains SET due_at = now() + $3::bigint * INTERVAL '1 microsecond', last_error = $4
			WHERE run_id = $1 AND generation = $2`,
			chain.RunID, chain.Generation, backoff.Microseconds(), cause)
		return err
	})
	if err != nil {
		return fmt.Errorf("retry run chain: %w", err)
	}
	return nil
}
