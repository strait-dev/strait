package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

// WorkerLiveness is what one connected worker stream has to record.
type WorkerLiveness struct {
	WorkerID  string
	ProjectID string
	Status    string
	// LeaseExpiresAt is when the stream lease ends, counted from the last
	// heartbeat. The stored lease never moves back.
	LeaseExpiresAt time.Time
	// Seen also refreshes last_seen_at.
	Seen bool
}

// FlushWorkerLiveness records the liveness of many worker streams in one
// statement and returns the workers that have a row. A gateway node writes the
// streams of many projects at once, and each row is matched on its own project
// and worker ID.
func (q *Queries) FlushWorkerLiveness(ctx context.Context, workers []WorkerLiveness) ([]ActiveWorkerRef, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FlushWorkerLiveness")
	defer span.End()
	span.SetAttributes(attribute.Int("workers", len(workers)))

	if len(workers) == 0 {
		return nil, nil
	}
	ids := make([]string, len(workers))
	projectIDs := make([]string, len(workers))
	statuses := make([]string, len(workers))
	leases := make([]time.Time, len(workers))
	seen := make([]bool, len(workers))
	for i, w := range workers {
		ids[i], projectIDs[i], statuses[i] = w.WorkerID, w.ProjectID, w.Status
		leases[i], seen[i] = w.LeaseExpiresAt, w.Seen
	}

	rows, err := q.db.Query(ctx, `
		UPDATE workers w SET
			stream_lease_expires_at = GREATEST(w.stream_lease_expires_at, u.lease_expires_at),
			last_seen_at = CASE WHEN u.seen THEN now() ELSE w.last_seen_at END,
			status = u.status
		FROM unnest($1::text[], $2::uuid[], $3::text[], $4::timestamptz[], $5::boolean[])
			AS u(id, project_id, status, lease_expires_at, seen)
		WHERE w.project_id = u.project_id AND w.id = u.id
		RETURNING w.id, w.project_id`,
		ids, projectIDs, statuses, leases, seen,
	)
	if err != nil {
		return nil, fmt.Errorf("flush worker liveness: %w", err)
	}
	written, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ActiveWorkerRef])
	if err != nil {
		return nil, fmt.Errorf("flush worker liveness: %w", err)
	}
	return written, nil
}
