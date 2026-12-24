package store

import (
	"context"
	"fmt"
	"strings"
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
	// LeaseLeft is what is left of the stream lease, counted from the last
	// heartbeat. The database turns it into a time with its own clock, which every
	// reader of the lease judges it by, so the clock of the gateway does not
	// matter. The stored lease never moves back.
	LeaseLeft time.Duration
	// Seen also refreshes last_seen_at.
	Seen bool
	// SlotsTotal is how many calls the worker holds at once, as it said last.
	SlotsTotal int
	// SlotsCarried is what domain.Worker says.
	SlotsCarried int
	// APIKeyID is the API key that owns the stream, filled on a row from before it was stored.
	APIKeyID string
	// Registrations are those the row may name for the stream, its own first, none when that is not known.
	// The row names its own from then on.
	Registrations []string
}

// The rows that were written and the rows that exist are grouped, not joined: PostgreSQL expects one
// row of an UPDATE in a WITH, so it joined the two in a nested loop, and a flush of 5,000 workers
// compared 25 million pairs and took seconds.
const flushWorkerLivenessSQL = `
		WITH live AS MATERIALIZED (
			SELECT u.*, string_to_array(NULLIF(u.registrations, ''), ',')::uuid[] AS names
			FROM unnest($1::text[], $2::uuid[], $3::text[], $4::bigint[], $5::boolean[], $7::int[], $8::text[], $9::text[], $10::int[])
				AS u(id, project_id, status, lease_left_ms, seen, slots_carried, registrations, api_key_id, slots_total)
		),
		written AS (
			UPDATE workers w SET
				stream_lease_expires_at = GREATEST(w.stream_lease_expires_at, now() + u.lease_left_ms * interval '1 millisecond'),
				last_seen_at = CASE WHEN u.seen THEN now() ELSE w.last_seen_at END,
				status = u.status,
				slots_total = u.slots_total,
				slots_carried = u.slots_carried,
				registration_id = COALESCE(u.names[1], w.registration_id),
				api_key_id = COALESCE(w.api_key_id, NULLIF(u.api_key_id, '')::uuid)
			FROM live u
			WHERE w.project_id = u.project_id AND w.id = u.id AND NULLIF(w.gateway_id, '') IS NOT DISTINCT FROM NULLIF($6::text, '')
			  AND (u.names IS NULL OR w.registration_id IS NULL OR w.registration_id = ANY (u.names))
			RETURNING w.id, w.project_id
		)
		SELECT known.id, known.project_id::text, bool_or(known.renewed)
		FROM (
			SELECT id, project_id, true AS renewed FROM written
			UNION ALL
			SELECT w.id, w.project_id,
			       NULLIF(w.gateway_id, '') IS NOT DISTINCT FROM NULLIF($6::text, '')
			       AND COALESCE(w.registration_id <> ALL (u.names), false)
			FROM live u JOIN workers w ON w.project_id = u.project_id AND w.id = u.id
		) known
		GROUP BY known.project_id, known.id`

// FlushWorkerLiveness records the liveness of many worker streams in one
// statement. written are the workers whose row was renewed. moved are those whose
// row names another gateway than gatewayID, which is empty for a process that
// delivers for no other: they have connected there, so this process neither
// renews their lease nor speaks for them. A worker in neither has no row. A row of
// the same gateway that names none of the registrations is left as it is and counts
// as written: the worker has a newer stream, whose own flush writes it. A gateway
// node writes the streams of many projects at once, and each row is matched on its
// own project and worker ID.
func (q *Queries) FlushWorkerLiveness(ctx context.Context, gatewayID string, workers []WorkerLiveness) (written, moved []ActiveWorkerRef, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FlushWorkerLiveness")
	defer span.End()
	span.SetAttributes(attribute.Int("workers", len(workers)))

	if len(workers) == 0 {
		return nil, nil, nil
	}
	ids := make([]string, len(workers))
	projectIDs := make([]string, len(workers))
	statuses := make([]string, len(workers))
	leases := make([]int64, len(workers))
	seen := make([]bool, len(workers))
	carried, totals := make([]int, len(workers)), make([]int, len(workers))
	registrations, apiKeyIDs := make([]string, len(workers)), make([]string, len(workers))
	for i := range workers {
		w := &workers[i]
		ids[i], projectIDs[i], statuses[i] = w.WorkerID, w.ProjectID, w.Status
		leases[i], seen[i], carried[i] = w.LeaseLeft.Milliseconds(), w.Seen, w.SlotsCarried
		totals[i] = w.SlotsTotal
		registrations[i] = strings.Join(w.Registrations, ",")
		apiKeyIDs[i] = w.APIKeyID
	}

	rows, err := q.db.Query(ctx, flushWorkerLivenessSQL, ids, projectIDs, statuses, leases, seen, gatewayID, carried, registrations, apiKeyIDs, totals)
	if err != nil {
		return nil, nil, fmt.Errorf("flush worker liveness: %w", err)
	}
	var ref ActiveWorkerRef
	var renewed bool
	if _, err := pgx.ForEachRow(rows, []any{&ref.WorkerID, &ref.ProjectID, &renewed}, func() error {
		if renewed {
			written = append(written, ref)
		} else {
			moved = append(moved, ref)
		}
		return nil
	}); err != nil {
		return nil, nil, fmt.Errorf("flush worker liveness: %w", err)
	}
	return written, moved, nil
}
