package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
)

// The statements by which a gateway says which workers it holds and settles the tasks of a stream
// that ended or was replaced (specs/gatewayroute). Each names the worker's project, and each acts on
// the worker's row only while it names the calling process, because the newest registration owns the
// worker.

// WorkerStreamEnd is the end of the stream a worker registered last in this process.
type WorkerStreamEnd struct {
	WorkerID  string
	ProjectID string
	// GatewayID is what the process wrote in the worker's row, empty when it delivers for no other.
	GatewayID string
	// Grace keeps the tasks the worker has open that much longer, for a worker that is expected to
	// connect again and report a result. Until then the worker gets no new task.
	Grace time.Duration
}

// EndWorkerStream takes the worker out of service, and without a grace closes the tasks it was sent,
// which nobody will answer. It returns the engines that wait for those. A worker that has registered
// elsewhere is left alone.
func (q *Queries) EndWorkerStream(ctx context.Context, end WorkerStreamEnd) ([]string, error) {
	q = q.boundTo(end.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EndWorkerStream")
	defer span.End()

	var engines []string
	if err := q.db.QueryRow(ctx, `
		WITH ended AS (
			UPDATE workers SET
				status = CASE WHEN $4::bigint > 0 THEN 'draining' ELSE 'offline' END,
				gateway_id = NULL,
				last_seen_at = now(),
				stream_lease_expires_at = CASE WHEN $4::bigint > 0 THEN now() + $4::bigint * interval '1 millisecond'
				                               ELSE stream_lease_expires_at END
			WHERE id = $1 AND project_id = $2 AND gateway_id IS NOT DISTINCT FROM NULLIF($3::text, '')
			RETURNING id, project_id
		),
		target AS MATERIALIZED (
			SELECT l.id
			FROM (
				SELECT t.id FROM worker_tasks t JOIN ended w ON w.id = t.worker_id AND w.project_id = t.project_id
				WHERE $4::bigint = 0 AND t.engine_id IS NOT NULL AND t.status IN ('assigned', 'accepted')
				  AND t.delivered_at IS NOT NULL
				ORDER BY t.id
			) p
			CROSS JOIN LATERAL (
				SELECT t.id FROM worker_tasks t
				WHERE t.id = p.id AND t.status IN ('assigned', 'accepted')
				FOR UPDATE OF t
			) l
		),
		closed AS (
			UPDATE worker_tasks t SET status = 'failed', finished_at = now()
			FROM target
			WHERE t.id = target.id
			RETURNING t.engine_id
		)
		SELECT ARRAY(SELECT DISTINCT engine_id FROM closed)`,
		end.WorkerID, end.ProjectID, end.GatewayID, end.Grace.Milliseconds(),
	).Scan(&engines); err != nil {
		return nil, fmt.Errorf("end worker stream: %w", err)
	}
	return engines, nil
}

// WorkerHandover is a worker that has just registered a stream, with the tasks that are still its own.
type WorkerHandover struct {
	WorkerID  string
	ProjectID string
	// GatewayID is the gateway it registered at, empty when the process delivers for no other.
	GatewayID string
	// Keep are the tasks the worker reported and those already handed to its new stream.
	Keep []string
}

// TakeOverWorkerTasks settles what earlier streams of the worker left open for engines of other
// processes. A task that was claimed and is not in Keep went to a stream the worker had left, so it is
// closed. A task addressed to another gateway that no gateway claimed is declined: that gateway may
// have read the row before the worker moved, and finds it closed when it locks it.
//
// It returns the engines to wake and the tasks of Keep that are still open.
func (q *Queries) TakeOverWorkerTasks(ctx context.Context, h WorkerHandover) (engines, open []string, err error) {
	q = q.boundTo(h.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TakeOverWorkerTasks")
	defer span.End()

	keep := h.Keep
	if keep == nil {
		keep = []string{}
	}
	if err := q.db.QueryRow(ctx, `
		WITH target AS MATERIALIZED (
			SELECT l.id
			FROM (
				SELECT t.id FROM worker_tasks t
				WHERE t.worker_id = $1 AND t.project_id = $2 AND t.engine_id IS NOT NULL
				  AND t.status IN ('assigned', 'accepted') AND t.id::text <> ALL ($4::text[])
				  AND (t.delivered_at IS NOT NULL OR t.gateway_id IS DISTINCT FROM NULLIF($3::text, ''))
				ORDER BY t.id
			) p
			CROSS JOIN LATERAL (
				SELECT t.id FROM worker_tasks t
				WHERE t.id = p.id AND t.status IN ('assigned', 'accepted')
				FOR UPDATE OF t
			) l
		),
		closed AS (
			UPDATE worker_tasks t SET
				status = 'failed', finished_at = now(),
				declined_at = CASE WHEN t.delivered_at IS NULL THEN now() END
			FROM target
			WHERE t.id = target.id
			RETURNING t.engine_id
		)
		SELECT ARRAY(SELECT DISTINCT engine_id FROM closed),
		       ARRAY(SELECT t.id::text FROM worker_tasks t
		             WHERE t.worker_id = $1 AND t.project_id = $2 AND t.engine_id IS NOT NULL
		               AND t.status IN ('assigned', 'accepted') AND t.id::text = ANY ($4::text[]))`,
		h.WorkerID, h.ProjectID, h.GatewayID, keep,
	).Scan(&engines, &open); err != nil {
		return nil, nil, fmt.Errorf("take over worker tasks: %w", err)
	}
	return engines, open, nil
}
