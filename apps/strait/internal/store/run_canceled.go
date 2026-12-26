package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// ListCanceledRunIDs returns which of runIDs are canceled. An executor asks for
// the runs it holds, which cross projects.
func (q *Queries) ListCanceledRunIDs(ctx context.Context, system SystemScope, runIDs []string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListCanceledRunIDs")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list canceled runs: %w", err)
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	rows, err := q.db.Query(ctx, `SELECT id FROM runs WHERE id = ANY($1::uuid[]) AND state = 'canceled'`, runIDs)
	if err != nil {
		return nil, fmt.Errorf("list canceled runs: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("list canceled runs: %w", err)
	}
	return ids, nil
}
