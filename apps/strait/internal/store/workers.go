package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ActiveWorkerRef identifies a live worker stream by its tenant-local worker ID.
type ActiveWorkerRef struct {
	WorkerID  string
	ProjectID string
}

func activeWorkerRefsFromIDs(workerIDs []string) []ActiveWorkerRef {
	if len(workerIDs) == 0 {
		return nil
	}
	refs := make([]ActiveWorkerRef, 0, len(workerIDs))
	for _, workerID := range workerIDs {
		if workerID == "" {
			continue
		}
		refs = append(refs, ActiveWorkerRef{WorkerID: workerID})
	}
	return refs
}

func activeWorkerRefArrays(activeWorkers []ActiveWorkerRef) (workerIDs, projectIDs []string) {
	workerIDs = make([]string, 0, len(activeWorkers))
	projectIDs = make([]string, 0, len(activeWorkers))
	for _, worker := range activeWorkers {
		if worker.WorkerID == "" || worker.ProjectID == "" {
			continue
		}
		workerIDs = append(workerIDs, worker.WorkerID)
		projectIDs = append(projectIDs, worker.ProjectID)
	}
	return workerIDs, projectIDs
}

// RegisterWorker upserts a worker record scoped by project_id and worker id,
// updating last_seen_at and status. Worker IDs are tenant-local identifiers:
// two projects may use the same worker ID without colliding. The row names the gateway of
// the newest registration, or none when the process does not deliver for other engines. A worker
// with a StreamLease gets its stream lease in the same statement, counted on the database clock, which
// every reader of the lease judges it by.
//
// A worker that is connected, or in the grace of a stream that just ended, or that has open tasks,
// keeps its ID from another API key and another environment: the registration is refused with
// ErrWorkerIDInUse. A worker whose stream ended for good is offline, and its ID is free at once,
// whatever is left of its lease.
func (q *Queries) RegisterWorker(ctx context.Context, w *domain.Worker) error {
	q = q.forRecord(ctx, w.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RegisterWorker")
	defer span.End()

	query := `
		INSERT INTO workers AS w (id, project_id, queue_name, hostname, version, status, environment_id, protocol_version,
		                          queues, job_slugs, slots_total, gateway_id, stream_lease_expires_at, slots_carried, registration_id, api_key_id,
		                          code_version, workflow_slugs, code_version_since, last_seen_at, registered_at)
		VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7::text, '')::uuid, $8,
		        COALESCE($9::text[], '{}'), COALESCE($10::text[], '{}'), $11, NULLIF($12::text, ''),
		        CASE WHEN $13::bigint > 0 THEN now() + $13::bigint * interval '1 millisecond' END, $14, NULLIF($15::text, '')::uuid,
		        NULLIF($16::text, '')::uuid, NULLIF($17::text, ''), COALESCE($18::text[], '{}'), transaction_timestamp(), NOW(), NOW())
		ON CONFLICT (project_id, id) DO UPDATE
		SET queue_name       = EXCLUDED.queue_name,
		    hostname         = EXCLUDED.hostname,
		    version          = EXCLUDED.version,
		    status           = EXCLUDED.status,
		    environment_id   = EXCLUDED.environment_id,
		    protocol_version = EXCLUDED.protocol_version,
		    queues           = EXCLUDED.queues,
		    job_slugs        = EXCLUDED.job_slugs,
		    slots_total      = EXCLUDED.slots_total,
		    slots_carried    = EXCLUDED.slots_carried,
		    gateway_id       = EXCLUDED.gateway_id,
		    registration_id  = EXCLUDED.registration_id,
		    api_key_id       = COALESCE(EXCLUDED.api_key_id, w.api_key_id),
		    code_version     = EXCLUDED.code_version,
		    workflow_slugs   = EXCLUDED.workflow_slugs,
		    code_version_since = CASE WHEN w.code_version IS NOT DISTINCT FROM EXCLUDED.code_version
		                              THEN COALESCE(w.code_version_since, w.registered_at) ELSE NOW() END,
		    stream_lease_expires_at = COALESCE(EXCLUDED.stream_lease_expires_at, w.stream_lease_expires_at),
		    last_seen_at     = NOW()
		WHERE (EXCLUDED.environment_id IS NULL
		       OR w.environment_id IS NOT DISTINCT FROM EXCLUDED.environment_id
		       OR ((w.status = 'offline' OR COALESCE(w.stream_lease_expires_at <= NOW(), true))
		           AND NOT EXISTS (
		               SELECT 1 FROM worker_tasks t
		               WHERE t.worker_id = w.id AND t.project_id = w.project_id
		                 AND t.finished_at IS NULL AND t.status NOT IN ('completed', 'failed')
		                 AND t.environment_id IS DISTINCT FROM EXCLUDED.environment_id)))
		  AND (EXCLUDED.api_key_id IS NULL
		       OR w.api_key_id IS NULL
		       OR w.api_key_id = EXCLUDED.api_key_id
		       OR ((w.status = 'offline' OR COALESCE(w.stream_lease_expires_at <= NOW(), true))
		           AND NOT EXISTS (
		               SELECT 1 FROM worker_tasks t
		               WHERE t.worker_id = w.id AND t.project_id = w.project_id
		                 AND t.finished_at IS NULL AND t.status NOT IN ('completed', 'failed'))))`

	tag, err := q.db.Exec(ctx, query,
		w.ID, w.ProjectID, w.QueueName, w.Hostname, w.Version, string(w.Status), w.EnvironmentID, w.ProtocolVersion,
		w.Queues, w.JobSlugs, w.SlotsTotal, w.GatewayID, w.StreamLease.Milliseconds(), w.SlotsCarried, w.RegistrationID, w.APIKeyID,
		w.CodeVersion, w.WorkflowSlugs,
	)
	if err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("register worker: %w", ErrWorkerIDInUse)
	}
	return nil
}

// GetWorkerProjectByID returns one project_id for an existing worker id, or
// "" with (false, nil) if no row exists. Worker IDs are scoped by project, so
// this helper is only for legacy diagnostics and must not be used as an
// authorization or registration uniqueness check.
func (q *Queries) GetWorkerProjectByID(ctx context.Context, workerID string) (projectID string, found bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkerProjectByID")
	defer span.End()

	err = q.db.QueryRow(ctx,
		`SELECT project_id FROM workers WHERE id = $1 ORDER BY registered_at DESC LIMIT 1`,
		workerID,
	).Scan(&projectID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("get worker project by id: %w", err)
	}
	return projectID, true, nil
}

// GetWorkerScoped fetches a worker of the project by id. A worker of another project is not found.
func (q *Queries) GetWorkerScoped(ctx context.Context, scope TenantScope, workerID string) (*domain.Worker, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkerScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get worker: %w", err)
	}

	var w domain.Worker
	var status string
	args := sqlArgs{workerID, projectID}
	err = q.db.QueryRow(ctx,
		`SELECT id, project_id, queue_name, hostname, version, protocol_version, status, last_seen_at, registered_at
		 FROM workers WHERE id = $1 AND project_id = $2 AND `+liveProject("$2")+inEnvironment(&args, "environment_id", environmentID),
		args...,
	).Scan(&w.ID, &w.ProjectID, &w.QueueName, &w.Hostname, &w.Version, &w.ProtocolVersion, &status, &w.LastSeenAt, &w.RegisteredAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWorkerNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get worker: %w", err)
	}
	w.Status = domain.WorkerStatus(status)
	return &w, nil
}

// ListWorkersPage returns the workers the scope can see, the newest registration first, optionally of one queue.
// A worker keeps its registered_at when it connects again, so pages neither repeat nor skip one while others
// register.
func (q *Queries) ListWorkersPage(ctx context.Context, scope TenantScope, queueName string, limit int, cursor *domain.PageCursor) ([]domain.Worker, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkersPage")
	defer span.End()

	return q.listWorkers(ctx, scope, queueName, func(args *sqlArgs) string {
		return keysetAfter(args, cursor, "registered_at", "id", newestFirst) +
			keysetOrder("registered_at", "id", newestFirst) + " LIMIT " + args.add(limit)
	})
}

// ListWorkersScoped returns the workers the scope can see, optionally filtered by queue.
func (q *Queries) ListWorkersScoped(ctx context.Context, scope TenantScope, queueName string, limit, offset int) ([]domain.Worker, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkersScoped")
	defer span.End()

	return q.listWorkers(ctx, scope, queueName, func(args *sqlArgs) string {
		return " ORDER BY registered_at DESC LIMIT " + args.add(limit) + " OFFSET " + args.add(offset)
	})
}

// listWorkers reads one page of workers. page adds its own clauses.
func (q *Queries) listWorkers(ctx context.Context, scope TenantScope, queueName string, page func(args *sqlArgs) string) ([]domain.Worker, error) {
	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}

	args := sqlArgs{projectID}
	query := `SELECT id, project_id, queue_name, hostname, version, protocol_version, status, last_seen_at, registered_at
	          FROM workers WHERE project_id = $1 AND ` + liveProject("$1") + inEnvironment(&args, "environment_id", environmentID)
	if queueName != "" {
		query += " AND queue_name = " + args.add(queueName)
	}
	query += page(&args)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}
	defer rows.Close()

	var workers []domain.Worker
	for rows.Next() {
		var w domain.Worker
		var status string
		if err := rows.Scan(&w.ID, &w.ProjectID, &w.QueueName, &w.Hostname, &w.Version, &w.ProtocolVersion, &status, &w.LastSeenAt, &w.RegisteredAt); err != nil {
			return nil, fmt.Errorf("list workers scan: %w", err)
		}
		w.Status = domain.WorkerStatus(status)
		workers = append(workers, w)
	}
	return workers, rows.Err()
}

// EvictStaleWorkers marks workers offline that have not been seen for silent.
func (q *Queries) EvictStaleWorkers(ctx context.Context, silent time.Duration) (int64, error) {
	return q.EvictStaleWorkersExceptRefs(ctx, silent, nil)
}

// EvictStaleWorkersExcept marks stale workers offline unless they are known to
// still be connected on this replica.
func (q *Queries) EvictStaleWorkersExcept(ctx context.Context, silent time.Duration, activeWorkerIDs []string) (int64, error) {
	return q.EvictStaleWorkersExceptRefs(ctx, silent, activeWorkerRefsFromIDs(activeWorkerIDs))
}

// EvictStaleWorkersExceptRefs marks stale workers offline unless the exact
// (project_id, worker_id) pair is known to still be connected on this replica.
func (q *Queries) EvictStaleWorkersExceptRefs(ctx context.Context, silent time.Duration, activeWorkers []ActiveWorkerRef) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EvictStaleWorkers")
	defer span.End()
	activeWorkerIDs, activeProjectIDs := activeWorkerRefArrays(activeWorkers)

	tag, err := q.db.Exec(ctx,
		`UPDATE workers
		 SET status = 'offline'
		 WHERE last_seen_at < now() - $1::bigint * interval '1 millisecond'
		   AND (stream_lease_expires_at IS NULL OR stream_lease_expires_at < NOW())
		   AND status != 'offline'
		   AND NOT EXISTS (
		     SELECT 1
		     FROM unnest($2::text[], $3::uuid[]) AS active(id, project_id)
		     WHERE active.id = workers.id
		       AND active.project_id = workers.project_id
		   )`,
		silent.Milliseconds(), activeWorkerIDs, activeProjectIDs,
	)
	if err != nil {
		return 0, fmt.Errorf("evict stale workers: %w", err)
	}
	return tag.RowsAffected(), nil
}

// gatewayOfTask is the gateway that delivers for the worker of a worker_tasks row now.
const gatewayOfTask = `(SELECT w.gateway_id FROM workers w WHERE w.id = worker_tasks.worker_id AND w.project_id = worker_tasks.project_id)`

// openTaskClaim is the claim of the run that the task wt was written for, 0 when the row does not say.
const openTaskClaim = `COALESCE((wt.call ->> 'claim')::bigint, 0) AS claim`

// requeueLostWorkerRunsSQL builds the statement that gives up open worker tasks. open_tasks
// selects (id, run_id, attempt, claim) of the tasks, the last one with openTaskClaim. A running run with
// attempts left goes back to the queue with the attempt spent; one on its last attempt keeps running with
// no open task, and the reaper ends it. A workflow run follows rule 5 of specs/workflowcall: a call whose
// claim saved a step goes back on the same attempt, and only an empty call spends one, counted from the last
// attempt that saved. So does one whose policy has a time window or a limit on the time
// spent retrying: those are decided in Go, and the reaper moves the run by them. A task of an earlier
// attempt, or of an earlier claim of the same attempt, is only closed: the run belongs to another worker by
// now. reason is the placeholder of the error recorded on the run. It returns the number of tasks and the
// ids of the runs this statement put back in the queue.
// It names no claim, so it frees one taken while it waited for the run (runLateClaimEffect).
// The tasks are locked in id order before they are failed, the order every claim of worker tasks
// uses, so two statements that hold several of them cannot wait on each other.
// A worker that may still run a task of another process's engine is told to stop, by the gateway it is
// at now.
func requeueLostWorkerRunsSQL(openTasks, reason string) string {
	// state-ok: the open tasks name their runs by id.
	//
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	return `
WITH open_tasks AS (` + openTasks + `),
candidates AS (
	SELECT r.id, r.kind = 'workflow' AND w.saved AS kept FROM runs r
	LEFT JOIN jobs j ON r.kind <> 'workflow' AND j.id = r.definition_id AND j.project_id = r.project_id
	LEFT JOIN LATERAL (
		SELECT EXISTS (SELECT 1 FROM workflow_run_steps s WHERE s.run_id = r.id AND s.saved_claim = r.ready_generation) AS saved,
		       COALESCE((SELECT max(p.attempt_number) FROM run_attempts p WHERE p.run_id = r.id AND p.saved_steps), 0) AS last_saved
	) w ON r.kind = 'workflow'
	WHERE (r.id, r.attempt) IN (SELECT run_id, attempt FROM open_tasks) AND r.state = 'running'
	  AND EXISTS (SELECT 1 FROM open_tasks o WHERE o.run_id = r.id AND o.attempt = r.attempt
	              AND (o.claim = 0 OR o.claim = r.ready_generation))
	  AND CASE WHEN r.kind = 'workflow'
	           -- workflowcall rule 5: a call whose claim saved a step goes back on its attempt; an empty call
	           -- spends one, and the last one the run may make is left for the reaper.
	           THEN w.saved OR r.attempt - GREATEST(w.last_saved, 1) + 1 < r.max_attempts
	           ELSE j.id IS NOT NULL AND r.attempt < r.max_attempts
	                AND COALESCE(j.retry_policy -> 'retry_on' ? 'crash', true)
	                AND NOT COALESCE(j.retry_policy ?| '{window_cron,give_up_after_secs}', false)
	      END
	ORDER BY r.id
	FOR UPDATE OF r
),
moved AS (
	UPDATE runs r SET
		state = 'queued', attempt = r.attempt + CASE WHEN c.kept THEN 0 ELSE 1 END, ready_generation = r.ready_generation + 1,
		queued_at = now(), started_at = NULL, finished_at = NULL, next_retry_at = NULL,
		retrying_since = CASE WHEN c.kept THEN r.retrying_since ELSE COALESCE(r.retrying_since, r.started_at, now()) END,
		error = CASE WHEN c.kept THEN r.error ELSE NULLIF(` + reason + `::text, '') END, declared_error = NULL
	FROM candidates c
	WHERE r.id = c.id
	RETURNING old.state AS from_state, r.*
)` + RunMoveEffects(RunNoLease) + runLateClaimEffect + `,
locked_tasks AS MATERIALIZED (
	SELECT l.id
	FROM (SELECT id FROM open_tasks ORDER BY id) o
	CROSS JOIN LATERAL (SELECT wt.id FROM worker_tasks wt WHERE wt.id = o.id FOR UPDATE OF wt) l
),
failed_tasks AS (
	UPDATE worker_tasks SET
		status = 'failed', finished_at = now(),
		cancel_requested_at = CASE WHEN engine_id IS NOT NULL AND delivered_at IS NOT NULL AND ` + gatewayOfTask + ` IS NOT NULL THEN now() END,
		gateway_id = CASE WHEN engine_id IS NOT NULL THEN COALESCE(` + gatewayOfTask + `, gateway_id) ELSE gateway_id END
	WHERE id IN (SELECT id FROM locked_tasks)
	RETURNING id
)
SELECT (SELECT count(*) FROM failed_tasks), ARRAY(SELECT id::text FROM moved)`
}

// LostWorkerTasks is what giving up the open tasks of lost workers did.
type LostWorkerTasks struct {
	// Tasks is how many assignments were failed.
	Tasks int64
	// RequeuedRunIDs are the runs that went back to the queue.
	RequeuedRunIDs []string
}

// RecoverStaleWorkerTasks marks stale workers' open assignments failed and
// requeues still-executing worker-mode runs before the worker row is evicted.
func (q *Queries) RecoverStaleWorkerTasks(ctx context.Context, silent time.Duration, reason string) (LostWorkerTasks, error) {
	return q.RecoverStaleWorkerTasksExceptRefs(ctx, silent, reason, nil)
}

// RecoverStaleWorkerTasksExcept requeues open tasks owned by stale workers
// unless the worker is still connected in the caller's local registry.
func (q *Queries) RecoverStaleWorkerTasksExcept(ctx context.Context, silent time.Duration, reason string, activeWorkerIDs []string) (LostWorkerTasks, error) {
	return q.RecoverStaleWorkerTasksExceptRefs(ctx, silent, reason, activeWorkerRefsFromIDs(activeWorkerIDs))
}

// RecoverStaleWorkerTasksExceptRefs requeues the open tasks nobody will answer. Those are the
// tasks of a stale worker, unless the exact (project_id, worker_id) pair is still connected
// locally, and the tasks whose attempt has had no heartbeat for a lease and a half. The second
// kind has lost the process that waited for its result. The worker may be connected again, to any
// node, and may have sent its result to the dead process, so it would never send it again and
// nothing else would move the run. The lease proves the process is gone; the half is the worker's
// time to reconnect and report the result itself.
//
// A task an engine in another process waits for is never of the first kind: that engine sees the
// worker's lease end and moves the run itself. It has a third one: the attempt ended longer than silent
// ago and the task is still open. A live engine closes its task at once, so this one is dead, and the
// task would hold a slot of its worker for ever.
func (q *Queries) RecoverStaleWorkerTasksExceptRefs(ctx context.Context, silent time.Duration, reason string, activeWorkers []ActiveWorkerRef) (LostWorkerTasks, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecoverStaleWorkerTasks")
	defer span.End()
	activeWorkerIDs, activeProjectIDs := activeWorkerRefArrays(activeWorkers)

	query := requeueLostWorkerRunsSQL(`
	SELECT wt.id, wt.run_id, wt.attempt, `+openTaskClaim+`
	FROM worker_tasks wt
	JOIN workers w ON w.id = wt.worker_id AND w.project_id = wt.project_id
	WHERE wt.finished_at IS NULL AND wt.status IN ('assigned', 'accepted')
	  AND ((
	    wt.engine_id IS NULL
	    AND w.last_seen_at < now() - $1::bigint * interval '1 millisecond'
	    AND (w.stream_lease_expires_at IS NULL OR w.stream_lease_expires_at < now())
	    AND NOT EXISTS (
	      SELECT 1 FROM unnest($3::text[], $4::uuid[]) AS active(id, project_id)
	      WHERE active.id = w.id AND active.project_id = w.project_id
	    )
	  ) OR EXISTS (
	    SELECT 1 FROM run_attempts a
	    WHERE a.run_id = wt.run_id AND a.attempt_number = wt.attempt AND a.outcome IS NULL
	      AND a.heartbeat_at < now() - 1.5 * a.lease_duration
	  ) OR (
	    wt.engine_id IS NOT NULL AND wt.assigned_at < now() - $1::bigint * interval '1 millisecond'
	    AND NOT EXISTS (
	      SELECT 1 FROM run_attempts a
	      WHERE a.run_id = wt.run_id AND a.attempt_number = wt.attempt
	        AND (a.outcome IS NULL OR a.finished_at >= now() - $1::bigint * interval '1 millisecond')
	    )
	  ))`, "$2")

	var lost LostWorkerTasks
	if err := q.db.QueryRow(ctx, query, silent.Milliseconds(), reason, activeWorkerIDs, activeProjectIDs).Scan(&lost.Tasks, &lost.RequeuedRunIDs); err != nil {
		return LostWorkerTasks{}, fmt.Errorf("recover stale worker tasks: %w", err)
	}
	return lost, nil
}

// DeleteStaleOfflineWorkers removes old offline worker rows once they have no
// open task handoff state. This prevents stale rows from reserving a globally
// keyed worker_id forever while preserving recent disconnect history.
func (q *Queries) DeleteStaleOfflineWorkers(ctx context.Context, unseen time.Duration) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteStaleOfflineWorkers")
	defer span.End()

	tag, err := q.db.Exec(ctx,
		`DELETE FROM workers w
		 WHERE w.status = 'offline'
		   AND w.last_seen_at < now() - $1::bigint * interval '1 millisecond'
		   AND NOT EXISTS (
			SELECT 1
			FROM worker_tasks wt
			WHERE wt.worker_id = w.id
			  AND wt.project_id = w.project_id
			  AND wt.finished_at IS NULL
			  AND wt.status IN ('assigned', 'accepted', 'result_received', 'finalizing')
		   )`,
		unseen.Milliseconds(),
	)
	if err != nil {
		return 0, fmt.Errorf("delete stale offline workers: %w", err)
	}
	return tag.RowsAffected(), nil
}

// CreateWorkerTask records a task assignment. It is the last write before a run is sent to a
// worker, so it records nothing and returns domain.ErrRunCanceled for a run canceled since its
// claim, and it records on the run's attempt that a call goes out, as RecordCallSent does for an
// HTTP call, both at no extra round trip. WithdrawCall takes that back for an assignment that
// never reaches the worker's stream.
func (q *Queries) CreateWorkerTask(ctx context.Context, t *domain.WorkerTask) error {
	q = q.forRecord(ctx, t.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkerTask")
	defer span.End()
	if t.Attempt <= 0 {
		t.Attempt = 1
	}

	call, err := encodeWorkerCall(t.Call)
	if err != nil {
		return fmt.Errorf("create worker task: %w", err)
	}

	tag, err := q.db.Exec(ctx,
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		`WITH sent AS (
			UPDATE run_attempts a SET target = COALESCE(a.target, '`+string(CallWorker)+`:' || a.claim_generation)
			FROM runs r
			WHERE r.id = $3::uuid AND r.state = 'running'
			  AND a.run_id = r.id AND a.attempt_number = r.attempt AND a.outcome IS NULL
		 )
		 INSERT INTO worker_tasks (id, worker_id, run_id, project_id, attempt, status, assigned_at, environment_id,
		                           gateway_id, engine_id, call, delivered_at)
		 SELECT $1::uuid, $2::text, $3::uuid, $4::uuid, $5::int, $6::text, NOW(),
		        (SELECT environment_id FROM runs WHERE id = $3::uuid),
		        NULLIF($7::text, ''), NULLIF($8::text, ''), $9::jsonb, CASE WHEN $10::boolean THEN NOW() END
		 WHERE NOT EXISTS (SELECT 1 FROM runs WHERE id = $3::uuid AND state = 'canceled')`,
		t.ID, t.WorkerID, t.RunID, t.ProjectID, t.Attempt, string(t.Status),
		t.GatewayID, t.EngineID, call, t.Delivered,
	)
	if err != nil {
		return fmt.Errorf("create worker task: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("create worker task: %w", domain.ErrRunCanceled)
	}
	return nil
}

// isOpenTaskStatus is true for the statuses of a task that is not closed. finished_at is null for exactly
// these, in every row: it is the column the indexes of worker_tasks name, because it changes once in the
// life of a task and status three times. So each statement that closes a task sets it, each that opens one
// again clears it, and each that looks for open tasks without an id asks for finished_at IS NULL.
func isOpenTaskStatus(status domain.WorkerTaskStatus) bool {
	switch status {
	case domain.WorkerTaskStatusAssigned, domain.WorkerTaskStatusAccepted,
		domain.WorkerTaskStatusResultReceived, domain.WorkerTaskStatusFinalizing:
		return true
	case domain.WorkerTaskStatusCompleted, domain.WorkerTaskStatusFailed:
		return false
	default:
		return false
	}
}

// UpdateWorkerTaskStatus transitions a worker task to a new status.
func (q *Queries) UpdateWorkerTaskStatus(ctx context.Context, taskID string, status domain.WorkerTaskStatus) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateWorkerTaskStatus")
	defer span.End()

	var query string
	switch status {
	case domain.WorkerTaskStatusAccepted:
		query = `UPDATE worker_tasks SET status = $1, accepted_at = NOW(), finished_at = NULL WHERE id = $2 AND status IS DISTINCT FROM $1`
	case domain.WorkerTaskStatusResultReceived:
		query = `UPDATE worker_tasks SET status = $1, finished_at = NULL WHERE id = $2 AND status IS DISTINCT FROM $1`
	case domain.WorkerTaskStatusCompleted, domain.WorkerTaskStatusFailed:
		query = `UPDATE worker_tasks SET status = $1, finished_at = NOW() WHERE id = $2 AND status IS DISTINCT FROM $1`
	default:
		query = `UPDATE worker_tasks SET status = $1, finished_at = NULL WHERE id = $2 AND status IS DISTINCT FROM $1`
	}

	_, err := q.db.Exec(ctx, query, string(status), taskID)
	if err != nil {
		return fmt.Errorf("update worker task status: %w", err)
	}
	return nil
}

// CloseUnansweredWorkerTask closes a task whose dispatch stopped waiting. A task with a stored answer is
// left as it is, because the sweep of late answers looks for its status (specs/stoppedcalls).
func (q *Queries) CloseUnansweredWorkerTask(ctx context.Context, scope ProjectScope, taskID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CloseUnansweredWorkerTask")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("close unanswered worker task: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		UPDATE worker_tasks SET status = 'failed', finished_at = now()
		WHERE id = $1 AND project_id = $2 AND status IN ('assigned', 'accepted')`, taskID, projectID); err != nil {
		return fmt.Errorf("close unanswered worker task: %w", err)
	}
	return nil
}

// WorkerTaskReceipt is what storing a worker's result did.
type WorkerTaskReceipt struct {
	// Stored is false for a result whose task was closed first, or is not the worker's.
	Stored bool
	// EngineID is the engine in another process that waits for the result, "" for none.
	EngineID string
}

// WorkerAnswer is what a worker answered for one assignment, and who it has to be to answer it.
type WorkerAnswer struct {
	TaskID    string
	WorkerID  string
	ProjectID string
	RunID     string
	Attempt   int
	// Claim is the claim generation the worker sent back, 0 from a worker that sends none. One that
	// is not the task's is refused.
	Claim int64
	// GatewayID is the gateway the answer reached, "" for the process that also holds the dispatch.
	// Nothing is stored once the worker's row names another gateway: the worker has connected there,
	// and reports on that stream what it still has to answer.
	GatewayID string

	Status     string
	Error      string
	Output     json.RawMessage
	DurationMS int64
	// AckedFor is how long ago the worker acknowledged the task when no row says so yet, 0 for no such
	// acknowledgement.
	AckedFor time.Duration
}

// storedOutput is the output as the column takes it: null for none and for one that is not JSON.
func (a WorkerAnswer) storedOutput() any {
	if len(a.Output) == 0 || !json.Valid(a.Output) {
		return nil
	}
	return a.Output
}

// RecordWorkerAnswer durably records a worker's answer for one exact assignment, before whoever waits
// for it is told. It closes the assignment to disconnect requeue; the executor moves the row to
// completed or failed only after the run holds the result.
func (q *Queries) RecordWorkerAnswer(ctx context.Context, answer WorkerAnswer) (WorkerTaskReceipt, error) {
	q = q.boundTo(answer.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordWorkerAnswer")
	defer span.End()

	if answer.Attempt <= 0 {
		return WorkerTaskReceipt{}, nil
	}
	receipt := WorkerTaskReceipt{Stored: true}
	err := q.db.QueryRow(ctx,
		`UPDATE worker_tasks
		 SET status = $1,
		     result_status = $2,
		     result_error = NULLIF($3, ''),
		     result_output = $4,
		     result_duration_ms = $5,
		     result_received_at = NOW(),
		     accepted_at = COALESCE(accepted_at, NOW() - NULLIF($13::bigint, 0) * interval '1 microsecond')
		 WHERE id = $6
		   AND worker_id = $7
		   AND project_id = $8
		   AND run_id = $9
		   AND attempt = $10
		   AND status IN ('assigned', 'accepted')
		   AND ($11::text = '' OR EXISTS (
		       SELECT 1 FROM workers w WHERE w.id = $7 AND w.project_id = $8 AND w.gateway_id = $11::text))
		   AND ($12::bigint = 0 OR COALESCE((call->>'claim')::bigint, $12::bigint) = $12::bigint)
		 RETURNING COALESCE(engine_id, '')`,
		string(domain.WorkerTaskStatusResultReceived),
		answer.Status,
		answer.Error,
		answer.storedOutput(),
		answer.DurationMS,
		answer.TaskID,
		answer.WorkerID,
		answer.ProjectID,
		answer.RunID,
		answer.Attempt,
		answer.GatewayID,
		answer.Claim,
		answer.AckedFor.Microseconds(),
	).Scan(&receipt.EngineID)
	if errors.Is(err, pgx.ErrNoRows) {
		return WorkerTaskReceipt{}, nil
	}
	if err != nil {
		return WorkerTaskReceipt{}, fmt.Errorf("record worker answer: %w", err)
	}
	return receipt, nil
}

// RecordLateWorkerAnswer records the answer to a call that was ended without one, once the run of the
// call has ended. It returns the task it recorded, and false for a call that has an answer, is still open,
// is not the worker's or belongs to a run that goes on. Whoever ended the call does not wait for the
// answer, so ClaimRecoverableWorkerTaskResults finds it when the caller does not apply it. It never moves
// the run, which has ended (specs/workerresult).
func (q *Queries) RecordLateWorkerAnswer(ctx context.Context, answer WorkerAnswer) (task domain.WorkerTask, recorded bool, err error) {
	q = q.boundTo(answer.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordLateWorkerAnswer")
	defer span.End()

	if answer.Attempt <= 0 {
		return domain.WorkerTask{}, false, nil
	}
	task = domain.WorkerTask{
		ID: answer.TaskID, WorkerID: answer.WorkerID, RunID: answer.RunID, ProjectID: answer.ProjectID,
		Attempt: answer.Attempt, Status: domain.WorkerTaskStatusResultReceived,
	}
	err = q.db.QueryRow(ctx,
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		`UPDATE worker_tasks t
		 SET status = 'result_received',
		     result_status = $1,
		     result_error = NULLIF($2, ''),
		     result_output = $3,
		     result_duration_ms = $4,
		     result_received_at = NOW(),
		     finished_at = NULL
		 WHERE t.id = $5
		   AND t.worker_id = $6
		   AND t.project_id = $7
		   AND t.run_id = $8
		   AND t.attempt = $9
		   AND t.status = 'failed' AND t.result_received_at IS NULL
		   AND EXISTS (
		       SELECT 1 FROM runs r WHERE r.id = $8 AND r.project_id = $7 AND r.state NOT IN `+runUnfinishedStates+`)
		   AND ($10::text = '' OR EXISTS (
		       SELECT 1 FROM workers w WHERE w.id = $6 AND w.project_id = $7 AND w.gateway_id = $10::text))
		   AND ($11::bigint = 0 OR COALESCE((t.call->>'claim')::bigint, $11::bigint) = $11::bigint)
		 RETURNING t.call`,
		answer.Status, answer.Error, answer.storedOutput(), answer.DurationMS,
		answer.TaskID, answer.WorkerID, answer.ProjectID, answer.RunID, answer.Attempt, answer.GatewayID, answer.Claim,
	).Scan(&task.Call)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.WorkerTask{}, false, nil
	}
	if err != nil {
		return domain.WorkerTask{}, false, fmt.Errorf("record late worker answer: %w", err)
	}
	return task, true, nil
}

// workerTaskFinalizingLease is how long a recovery claim holds a task before another claim may
// take it. It is longer than a finalization takes and short enough that a stranded task does not
// wait on the next incident.
var workerTaskFinalizingLease = 5 * time.Minute

// ClaimRecoverableWorkerTaskResults claims durable worker results that reached
// the stream boundary but were never finalized, usually because the API process
// crashed after the handoff.
//
// A task a claim moved to finalizing stays claimed for workerTaskFinalizingLease. A claim whose
// client gave up after the server committed, or a node that died holding its tasks, leaves them
// finalizing with no one to finish them, so a task finalizing past the lease is claimed again
// and its lease starts over. A claimant that outlives its lease finalizes a task another node
// also claimed; finalizing a run twice is a move from a state the run has left, which is refused.
//
// It claims every answer, whatever became of the run: one whose run has moved on, has ended or is
// gone has to be closed too, or it keeps the row of its worker for ever. Whether an answer still moves
// the run is for the finalizer to say, which knows the claim the task was given for
// (specs/workerresult).
//
// Sweeps on several nodes may pick the same tasks without a lock. Each locks
// its picks in id order, checks them again once the lock is held, and moves
// only the ones still waiting to finalizing (specs/rowclaim). The update adds
// no checks of its own: the locks last until it ends, and extra conditions
// push the planner off the primary key.
//
//nolint:maintidx // One claim statement and one destination per column.
func (q *Queries) ClaimRecoverableWorkerTaskResults(ctx context.Context, waited time.Duration, limit int) ([]domain.WorkerTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimRecoverableWorkerTaskResults")
	defer span.End()

	if limit <= 0 {
		limit = 100
	}
	rows, err := q.db.Query(ctx,
		`WITH picked AS MATERIALIZED (
			SELECT wt.id
			FROM worker_tasks wt
			WHERE wt.finished_at IS NULL
			  AND wt.result_status IS NOT NULL
			  AND wt.result_received_at IS NOT NULL
			  AND wt.result_received_at < now() - $2::bigint * interval '1 millisecond'
			  AND (wt.status = $1 OR (wt.status = $4 AND COALESCE(wt.finalizing_at, wt.result_received_at) < now() - $5::bigint * interval '1 millisecond'))
			ORDER BY wt.result_received_at ASC
			LIMIT $3
		),
		target AS MATERIALIZED (
			SELECT l.id
			FROM (SELECT id FROM picked ORDER BY id) p
			CROSS JOIN LATERAL (
				SELECT wt.id
				FROM worker_tasks wt
				WHERE wt.id = p.id
				  AND wt.result_status IS NOT NULL
				  AND wt.result_received_at IS NOT NULL
				  AND wt.result_received_at < now() - $2::bigint * interval '1 millisecond'
				  AND (wt.status = $1 OR (wt.status = $4 AND COALESCE(wt.finalizing_at, wt.result_received_at) < now() - $5::bigint * interval '1 millisecond'))
				FOR UPDATE OF wt
			) l
		)
		UPDATE worker_tasks wt
		SET status = $4, finalizing_at = now()
		FROM target
		WHERE wt.id = target.id
		RETURNING wt.id, wt.worker_id, wt.run_id, wt.project_id, wt.attempt, wt.status,
		          wt.assigned_at, wt.accepted_at, wt.finished_at, wt.call,
		          wt.result_status, wt.result_output, wt.result_error, wt.result_duration_ms, wt.result_received_at`,
		string(domain.WorkerTaskStatusResultReceived),
		waited.Milliseconds(),
		limit,
		string(domain.WorkerTaskStatusFinalizing),
		workerTaskFinalizingLease.Milliseconds(),
	)
	if err != nil {
		return nil, fmt.Errorf("claim recoverable worker task results: %w", err)
	}
	defer rows.Close()

	var tasks []domain.WorkerTask
	for rows.Next() {
		var task domain.WorkerTask
		var status string
		var resultStatus, resultError *string
		var resultOutput []byte
		var resultDurationMS *int64
		var resultReceivedAt *time.Time
		if err := rows.Scan(
			&task.ID, &task.WorkerID, &task.RunID, &task.ProjectID, &task.Attempt, &status,
			&task.AssignedAt, &task.AcceptedAt, &task.FinishedAt, &task.Call,
			&resultStatus, &resultOutput, &resultError, &resultDurationMS, &resultReceivedAt,
		); err != nil {
			return nil, fmt.Errorf("claim recoverable worker task results scan: %w", err)
		}
		task.Status = domain.WorkerTaskStatus(status)
		task.Result = buildWorkerTaskResult(resultStatus, resultOutput, resultError, resultDurationMS, resultReceivedAt)
		tasks = append(tasks, task)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim recoverable worker task results rows: %w", err)
	}
	return tasks, nil
}

// ResetWorkerTaskFinalizingToResultReceived releases a recovery claim after a
// transient finalizer failure so a later sweep can retry.
func (q *Queries) ResetWorkerTaskFinalizingToResultReceived(ctx context.Context, taskID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResetWorkerTaskFinalizingToResultReceived")
	defer span.End()

	_, err := q.db.Exec(ctx,
		`UPDATE worker_tasks
		 SET status = $1, finalizing_at = NULL
		 WHERE id = $2
		   AND status = $3`,
		string(domain.WorkerTaskStatusResultReceived),
		taskID,
		string(domain.WorkerTaskStatusFinalizing),
	)
	if err != nil {
		return fmt.Errorf("reset worker task finalizing to result received: %w", err)
	}
	return nil
}

// MarkOpenWorkerTaskResultReceivedByRunID closes the latest open assignment
// for a worker/run pair to disconnect requeue as soon as its TaskResult reaches
// the API stream boundary.
func (q *Queries) MarkOpenWorkerTaskResultReceivedByRunID(ctx context.Context, workerID, projectID, runID string) (bool, error) {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MarkOpenWorkerTaskResultReceivedByRunID")
	defer span.End()

	tag, err := q.db.Exec(ctx,
		`WITH target AS (
			SELECT id
			FROM worker_tasks
			WHERE worker_id = $1
			  AND project_id = $2
			  AND run_id = $3
			  AND finished_at IS NULL AND status IN ('assigned', 'accepted')
			ORDER BY assigned_at DESC
			LIMIT 1
		)
		UPDATE worker_tasks
		SET status = $4
		WHERE id IN (SELECT id FROM target)`,
		workerID, projectID, runID, string(domain.WorkerTaskStatusResultReceived),
	)
	if err != nil {
		return false, fmt.Errorf("mark open worker task result received by run id: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// GetWorkerTask fetches a task by ID.
func (q *Queries) GetWorkerTask(ctx context.Context, taskID string) (*domain.WorkerTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkerTask")
	defer span.End()

	var t domain.WorkerTask
	var status string
	var resultStatus, resultError *string
	var resultOutput []byte
	var resultDurationMS *int64
	var resultReceivedAt *time.Time
	err := q.db.QueryRow(ctx,
		`SELECT id, worker_id, run_id, project_id, attempt, status, assigned_at, accepted_at, finished_at, call,
		        result_status, result_output, result_error, result_duration_ms, result_received_at
		 FROM worker_tasks WHERE id = $1`,
		taskID,
	).Scan(
		&t.ID, &t.WorkerID, &t.RunID, &t.ProjectID, &t.Attempt, &status, &t.AssignedAt, &t.AcceptedAt, &t.FinishedAt, &t.Call,
		&resultStatus, &resultOutput, &resultError, &resultDurationMS, &resultReceivedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWorkerTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get worker task: %w", err)
	}
	t.Status = domain.WorkerTaskStatus(status)
	t.Result = buildWorkerTaskResult(resultStatus, resultOutput, resultError, resultDurationMS, resultReceivedAt)
	return &t, nil
}

// GetOpenWorkerTaskByAssignment fetches the active task row that exactly
// matches a worker result's assignment identity.
func (q *Queries) GetOpenWorkerTaskByAssignment(ctx context.Context, taskID, workerID, projectID, runID string, attempt int) (*domain.WorkerTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetOpenWorkerTaskByAssignment")
	defer span.End()

	if attempt <= 0 {
		return nil, nil //nolint:nilnil // nil task is the store contract for "no active assignment"
	}
	var t domain.WorkerTask
	var status string
	err := q.db.QueryRow(ctx,
		`SELECT id, worker_id, run_id, project_id, attempt, status, assigned_at, accepted_at, finished_at, call
		 FROM worker_tasks
		 WHERE id = $1
		   AND worker_id = $2
		   AND project_id = $3
		   AND run_id = $4
		   AND attempt = $5
		   AND status IN ('assigned', 'accepted')
		 LIMIT 1`,
		taskID, workerID, projectID, runID, attempt,
	).Scan(&t.ID, &t.WorkerID, &t.RunID, &t.ProjectID, &t.Attempt, &status, &t.AssignedAt, &t.AcceptedAt, &t.FinishedAt, &t.Call)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // nil task is the store contract for "no active assignment"
		}
		return nil, fmt.Errorf("get open worker task by assignment: %w", err)
	}
	t.Status = domain.WorkerTaskStatus(status)
	return &t, nil
}

// GetOpenWorkerTaskByRunID fetches the latest non-terminal worker_tasks row
// for a run, scoped to both worker and project. This is the ownership check
// used by worker streams: historical failed/completed assignments must not
// authorize late results or logs after a run has been requeued.
func (q *Queries) GetOpenWorkerTaskByRunID(ctx context.Context, workerID, projectID, runID string) (*domain.WorkerTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetOpenWorkerTaskByRunID")
	defer span.End()

	var t domain.WorkerTask
	var status string
	err := q.db.QueryRow(ctx,
		`SELECT id, worker_id, run_id, project_id, attempt, status, assigned_at, accepted_at, finished_at
		 FROM worker_tasks
		 WHERE worker_id = $1
		   AND project_id = $2
		   AND run_id = $3
		   AND finished_at IS NULL AND status IN ('assigned', 'accepted')
		 ORDER BY assigned_at DESC
		 LIMIT 1`,
		workerID, projectID, runID,
	).Scan(&t.ID, &t.WorkerID, &t.RunID, &t.ProjectID, &t.Attempt, &status, &t.AssignedAt, &t.AcceptedAt, &t.FinishedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // nil task is the store contract for "no active assignment"
		}
		return nil, fmt.Errorf("get open worker task by run id: %w", err)
	}
	t.Status = domain.WorkerTaskStatus(status)
	return &t, nil
}

// ListWorkerTasksPage lists the tasks of one worker the scope can see, newest first. An environment-bound scope
// filters the tasks too, as ListWorkerTasksByWorkerScoped does.
func (q *Queries) ListWorkerTasksPage(ctx context.Context, scope TenantScope, workerID string, status domain.WorkerTaskStatus, limit int, cursor *domain.PageCursor) ([]domain.WorkerTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkerTasksPage")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list worker tasks: %w", err)
	}
	return q.listWorkerTasks(ctx, workerID, projectID, environmentID, status, func(args *sqlArgs) string {
		return keysetAfter(args, cursor, "assigned_at", "id", newestFirst) +
			keysetOrder("assigned_at", "id", newestFirst) + " LIMIT " + args.add(limit)
	})
}

// ListWorkerTasksByWorkerScoped lists the tasks of one worker the scope can see,
// newest first. A worker id can outlive the environment it was first registered
// in, so an environment-bound scope filters the tasks as well as the worker.
func (q *Queries) ListWorkerTasksByWorkerScoped(ctx context.Context, scope TenantScope, workerID string, status domain.WorkerTaskStatus, limit, offset int) ([]domain.WorkerTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkerTasksByWorkerScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list worker tasks by worker: %w", err)
	}
	return q.listWorkerTasks(ctx, workerID, projectID, environmentID, status, func(args *sqlArgs) string {
		return " ORDER BY assigned_at DESC LIMIT " + args.add(limit) + " OFFSET " + args.add(offset)
	})
}

// listWorkerTasks reads one page of tasks. page adds its own clauses.
func (q *Queries) listWorkerTasks(ctx context.Context, workerID, projectID, environmentID string, status domain.WorkerTaskStatus, page func(args *sqlArgs) string) ([]domain.WorkerTask, error) {
	args := sqlArgs{workerID, projectID}
	query := `SELECT id, worker_id, run_id, project_id, attempt, status, assigned_at, accepted_at, finished_at
	          FROM worker_tasks WHERE worker_id = $1 AND project_id = $2` + inEnvironment(&args, "environment_id", environmentID)
	if status != "" {
		query += " AND status = " + args.add(string(status))
	}
	if isOpenTaskStatus(status) {
		query += " AND finished_at IS NULL"
	}
	query += page(&args)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list worker tasks by worker: %w", err)
	}
	defer rows.Close()

	var tasks []domain.WorkerTask
	for rows.Next() {
		var t domain.WorkerTask
		var s string
		if err := rows.Scan(&t.ID, &t.WorkerID, &t.RunID, &t.ProjectID, &t.Attempt, &s, &t.AssignedAt, &t.AcceptedAt, &t.FinishedAt); err != nil {
			return nil, fmt.Errorf("list worker tasks scan: %w", err)
		}
		t.Status = domain.WorkerTaskStatus(s)
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

// RequeueOpenWorkerTasks marks a disconnected worker's open assignments as
// failed and requeues any still-executing runs they owned.
//
// registrations are those the caller speaks for. With any, it requeues nothing once the worker's row names
// another one: the worker has a newer stream, and its open assignments are for that one to settle.
func (q *Queries) RequeueOpenWorkerTasks(ctx context.Context, workerID, projectID, reason string, registrations ...string) (LostWorkerTasks, error) {
	return q.requeueOpenWorkerTasks(ctx, workerID, projectID, "", reason, registrations)
}

// RequeueOpenWorkerTask does the same for one assignment and leaves the
// worker's other assignments alone.
func (q *Queries) RequeueOpenWorkerTask(ctx context.Context, workerID, projectID, taskID, reason string) (int64, error) {
	if taskID == "" {
		return 0, errors.New("requeue open worker task: task id is required")
	}
	lost, err := q.requeueOpenWorkerTasks(ctx, workerID, projectID, taskID, reason, nil)
	return lost.Tasks, err
}

// requeueOpenWorkerTasks requeues every open assignment of the worker, or only
// taskID when it is set. It leaves the ones an engine in another process waits for, which moves
// their runs itself.
func (q *Queries) requeueOpenWorkerTasks(ctx context.Context, workerID, projectID, taskID, reason string, registrations []string) (LostWorkerTasks, error) {
	q = q.boundTo(projectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RequeueOpenWorkerTasks")
	defer span.End()

	query := requeueLostWorkerRunsSQL(`
	SELECT wt.id, wt.run_id, wt.attempt, `+openTaskClaim+`
	FROM worker_tasks wt
	WHERE worker_id = $1
	  AND project_id = $2
	  AND finished_at IS NULL AND status IN ('assigned', 'accepted')
	  AND engine_id IS NULL
	  AND ($4::text = '' OR id = NULLIF($4::text, '')::uuid)
	  AND (COALESCE(cardinality($5::uuid[]), 0) = 0 OR NOT EXISTS (
	      SELECT 1 FROM workers w WHERE w.id = $1 AND w.project_id = $2 AND w.registration_id <> ALL ($5::uuid[])))`, "$3")

	var lost LostWorkerTasks
	if err := q.db.QueryRow(ctx, query, workerID, projectID, reason, taskID, registrations).Scan(&lost.Tasks, &lost.RequeuedRunIDs); err != nil {
		return LostWorkerTasks{}, fmt.Errorf("requeue open worker tasks: %w", err)
	}
	return lost, nil
}

func buildWorkerTaskResult(status *string, output []byte, errText *string, durationMS *int64, receivedAt *time.Time) *domain.WorkerTaskResult {
	if !hasWorkerTaskResultFields(status, output, errText, durationMS, receivedAt) {
		return nil
	}
	result := &domain.WorkerTaskResult{ReceivedAt: receivedAt}
	if status != nil {
		result.Status = *status
	}
	if len(output) > 0 {
		result.Output = json.RawMessage(append([]byte(nil), output...))
	}
	if errText != nil {
		result.Error = *errText
	}
	if durationMS != nil {
		result.DurationMS = *durationMS
	}
	return result
}

func hasWorkerTaskResultFields(status *string, output []byte, errText *string, durationMS *int64, receivedAt *time.Time) bool {
	return status != nil || len(output) > 0 || errText != nil || durationMS != nil || receivedAt != nil
}
