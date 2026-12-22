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
// worker. The end of a stream compares the registration too: the worker may have a newer stream here.

// WorkerStreamEnd is the end of one stream of a worker.
type WorkerStreamEnd struct {
	WorkerID  string
	ProjectID string
	// GatewayID is what the process wrote in the worker's row, empty when it delivers for no other.
	GatewayID string
	// Registrations are those the stream speaks for: its own, and that of a stream it replaced before its
	// own was stored.
	Registrations []string
	// Grace keeps the tasks the worker has open that much longer, for a worker that is expected to
	// connect again and report a result. Until then the worker gets no new task.
	Grace time.Duration
}

// EndWorkerStream takes the worker out of service, and without a grace closes the tasks it was sent,
// which nobody will answer. It returns the engines that wait for those. A worker that has registered
// again, here or elsewhere, is left alone.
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
				registration_id = NULL,
				last_seen_at = now(),
				stream_lease_expires_at = CASE WHEN $4::bigint > 0 THEN now() + $4::bigint * interval '1 millisecond'
				                               ELSE stream_lease_expires_at END
			WHERE id = $1 AND project_id = $2 AND gateway_id IS NOT DISTINCT FROM NULLIF($3::text, '')
			  AND (registration_id IS NULL OR registration_id = ANY ($5::uuid[]))
			RETURNING id, project_id
		),
		target AS MATERIALIZED (
			SELECT l.id
			FROM (
				SELECT t.id FROM worker_tasks t JOIN ended w ON w.id = t.worker_id AND w.project_id = t.project_id
				WHERE $4::bigint = 0 AND t.engine_id IS NOT NULL AND t.finished_at IS NULL AND t.status IN ('assigned', 'accepted')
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
		end.WorkerID, end.ProjectID, end.GatewayID, end.Grace.Milliseconds(), end.Registrations,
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
	// Reported are the tasks the worker says it has, and Handed those its new stream was given already.
	Reported, Handed []string
}

// WorkerTakeover is what became of the tasks of a WorkerHandover.
type WorkerTakeover struct {
	// Engines have to be woken, because a task they wait for was closed.
	Engines []string
	// Open are the reported and handed tasks that engines of other processes still wait for.
	Open []string
	// OwnOpen are the reported and handed tasks that are open and were not sent for another process.
	OwnOpen []string
}

// TakeOverWorkerTasks settles what earlier streams of the worker left open for engines of other
// processes. A task that was claimed and is neither reported nor handed went to a stream the worker had
// left, so it is closed. A task addressed to another gateway that no gateway claimed is declined: that gateway may
// have read the row before the worker moved, and finds it closed when it locks it.
//
// A reported task that is still open counts as an open task from here on, so the row of the worker no
// longer counts its slot as carried (ConnectionRegistry.tookOver does the same in memory).
//
// It moves nothing that this process sent itself.
func (q *Queries) TakeOverWorkerTasks(ctx context.Context, h WorkerHandover) (WorkerTakeover, error) {
	q = q.boundTo(h.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TakeOverWorkerTasks")
	defer span.End()

	// Never nil: a comparison with a null array matches no row.
	handed := append([]string{}, h.Handed...)
	keep := append(append([]string{}, h.Reported...), h.Handed...)
	var over WorkerTakeover
	if err := q.db.QueryRow(ctx, `
		WITH target AS MATERIALIZED (
			SELECT l.id
			FROM (
				SELECT t.id FROM worker_tasks t
				WHERE t.worker_id = $1 AND t.project_id = $2 AND t.engine_id IS NOT NULL
				  AND t.finished_at IS NULL AND t.status IN ('assigned', 'accepted') AND t.id::text <> ALL ($4::text[])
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
		),
		kept AS MATERIALIZED (
			SELECT t.id::text AS id FROM worker_tasks t
			WHERE t.worker_id = $1 AND t.project_id = $2 AND t.engine_id IS NOT NULL
			  AND t.finished_at IS NULL AND t.status IN ('assigned', 'accepted') AND t.id::text = ANY ($4::text[])
		),
		counted AS (
			UPDATE workers w SET slots_carried = GREATEST(w.slots_carried - known.tasks, 0)
			FROM (SELECT count(*)::int AS tasks FROM kept WHERE id <> ALL ($5::text[])) known
			WHERE w.id = $1 AND w.project_id = $2 AND w.gateway_id IS NOT DISTINCT FROM NULLIF($3::text, '')
			  AND known.tasks > 0 AND w.slots_carried > 0
		)
		SELECT ARRAY(SELECT DISTINCT engine_id FROM closed), ARRAY(SELECT id FROM kept),
		       ARRAY(SELECT t.id::text FROM worker_tasks t
		             WHERE t.worker_id = $1 AND t.project_id = $2 AND t.engine_id IS NULL
		               AND t.finished_at IS NULL AND t.status IN ('assigned', 'accepted') AND t.id::text = ANY ($4::text[]))`,
		h.WorkerID, h.ProjectID, h.GatewayID, keep, handed,
	).Scan(&over.Engines, &over.Open, &over.OwnOpen); err != nil {
		return WorkerTakeover{}, fmt.Errorf("take over worker tasks: %w", err)
	}
	return over, nil
}

// MarkGatewayDraining takes every worker of a gateway that shuts down out of service: engines choose
// among active workers only. The caller has no other write of these rows under way, or that write
// would make the worker active again (specs/gatewaydrain).
func (q *Queries) MarkGatewayDraining(ctx context.Context, system SystemScope, gatewayID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MarkGatewayDraining")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("mark gateway draining: %w", err)
	}
	// Locked in the order of the liveness flush, which writes many rows too.
	if _, err := q.db.Exec(ctx, `
		WITH target AS MATERIALIZED (
			SELECT l.project_id, l.id
			FROM (
				SELECT project_id, id FROM workers WHERE gateway_id = $1 AND status = 'active' ORDER BY project_id, id
			) p
			CROSS JOIN LATERAL (
				SELECT w.project_id, w.id FROM workers w
				WHERE w.project_id = p.project_id AND w.id = p.id AND w.gateway_id = $1 AND w.status = 'active'
				FOR UPDATE OF w
			) l
		)
		UPDATE workers w SET status = 'draining'
		FROM target
		WHERE w.project_id = target.project_id AND w.id = target.id`, gatewayID); err != nil {
		return fmt.Errorf("mark gateway draining: %w", err)
	}
	return nil
}

// MarkWorkerDraining takes one worker out of service that said it shuts down. gatewayID is the
// gateway it is connected to, empty in a process that delivers for no other. A worker that has
// registered again since, with none of registrations, is left alone.
func (q *Queries) MarkWorkerDraining(ctx context.Context, scope ProjectScope, gatewayID, workerID string, registrations []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MarkWorkerDraining")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("mark worker draining: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		UPDATE workers SET status = 'draining'
		WHERE id = $1 AND project_id = $2 AND gateway_id IS NOT DISTINCT FROM NULLIF($3::text, '') AND status = 'active'
		  AND (registration_id IS NULL OR registration_id = ANY ($4::uuid[]))`,
		workerID, projectID, gatewayID, registrations); err != nil {
		return fmt.Errorf("mark worker draining: %w", err)
	}
	return nil
}
