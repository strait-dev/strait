package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
)

// InstanceIsEmpty reports whether the database holds no organization and no project, deleted ones included. It spans
// every tenant, so its context must carry a platform scope. The development seed runs only on an empty instance.
func (q *Queries) InstanceIsEmpty(ctx context.Context) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.InstanceIsEmpty")
	defer span.End()

	var taken bool
	if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM organizations) OR EXISTS (SELECT 1 FROM projects)`).Scan(&taken); err != nil {
		return false, fmt.Errorf("check that the instance is empty: %w", err)
	}
	return !taken, nil
}
