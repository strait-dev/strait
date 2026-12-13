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

// The statements by which an engine sends a run to a worker whose stream ends in a gateway, and
// by which that gateway takes the task. The worker_tasks row is the whole conversation, and every
// step is one statement that checks the row, so two processes never both act on it
// (specs/gatewayroute, internal/workers/README.md).

// encodeWorkerCall is the call column of a task, nil for a task that carries none.
func encodeWorkerCall(call *domain.WorkerCall) (json.RawMessage, error) {
	if call == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(call)
	if err != nil {
		return nil, fmt.Errorf("encode worker call: %w", err)
	}
	return encoded, nil
}

// CreateWorkerTasks is CreateWorkerTask for tasks of several runs, in one statement. It reports for
// each task, in order, whether it was recorded: a run that was canceled since its claim takes none.
// It never waits for a lock: while another transaction holds an attempt of any of the runs it
// records nothing and returns an error, and the caller records each task with CreateWorkerTask,
// which waits.
//
// It takes a system scope because the tasks of one engine belong to many projects. Each task names
// the project of its own run, and the statement finds the run only in that project.
//
//nolint:maintidx // One statement and one array per column of it.
func (q *Queries) CreateWorkerTasks(ctx context.Context, system SystemScope, tasks []*domain.WorkerTask) ([]bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateWorkerTasks")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("create worker tasks: %w", err)
	}
	ids, workerIDs := make([]string, len(tasks)), make([]string, len(tasks))
	runIDs, projectIDs, attempts := make([]string, len(tasks)), make([]string, len(tasks)), make([]int32, len(tasks))
	gateways, engines := make([]string, len(tasks)), make([]string, len(tasks))
	delivered, calls := make([]bool, len(tasks)), make([]string, len(tasks))
	index := make(map[string]int, len(tasks))
	for i, t := range tasks {
		call, err := encodeWorkerCall(t.Call)
		if err != nil {
			return nil, fmt.Errorf("create worker tasks: %w", err)
		}
		ids[i], workerIDs[i], runIDs[i], projectIDs[i] = t.ID, t.WorkerID, t.RunID, t.ProjectID
		attempts[i] = int32(max(t.Attempt, 1)) //nolint:gosec // an attempt number is small
		gateways[i], engines[i], delivered[i], calls[i] = t.GatewayID, t.EngineID, t.Delivered, string(call)
		index[t.ID] = i
	}
	// The statement of CreateWorkerTask, each run checked against its own project. NOWAIT fails it
	// when another transaction holds one of the attempts.
	rows, err := q.db.Query(ctx, `
WITH asked AS MATERIALIZED (
	SELECT t.*, r.environment_id, r.state, r.attempt AS run_attempt
	FROM unnest($1::uuid[], $2::text[], $3::uuid[], $4::uuid[], $5::int[], $6::text[], $7::text[], $8::boolean[], $9::text[])
		AS t(id, worker_id, run_id, project_id, attempt, gateway_id, engine_id, delivered, call)
	JOIN runs r ON r.id = t.run_id
	WHERE (r.project_id = t.project_id) IS TRUE AND r.state <> 'canceled'
),
calling AS MATERIALIZED (
	SELECT a.id, a.claim_generation
	FROM asked t
	JOIN run_attempts a ON a.run_id = t.run_id AND a.attempt_number = t.run_attempt
	WHERE t.state = 'running' AND a.outcome IS NULL
	ORDER BY a.run_id
	FOR NO KEY UPDATE OF a NOWAIT
),
sent AS (
	UPDATE run_attempts a SET target = COALESCE(a.target, '`+string(CallWorker)+`:' || c.claim_generation)
	FROM calling c
	WHERE a.id = c.id
)
INSERT INTO worker_tasks (id, worker_id, run_id, project_id, attempt, status, assigned_at, environment_id,
	gateway_id, engine_id, call, delivered_at)
SELECT t.id, t.worker_id, t.run_id, t.project_id, t.attempt, 'assigned', now(), t.environment_id,
	NULLIF(t.gateway_id, ''), NULLIF(t.engine_id, ''), NULLIF(t.call, '')::jsonb, CASE WHEN t.delivered THEN now() END
FROM asked t
RETURNING id::text`,
		ids, workerIDs, runIDs, projectIDs, attempts, gateways, engines, delivered, calls)
	if err != nil {
		return nil, fmt.Errorf("create worker tasks: %w", err)
	}
	created := make([]bool, len(tasks))
	var id string
	if _, err := pgx.ForEachRow(rows, []any{&id}, func() error {
		created[index[id]] = true
		return nil
	}); err != nil {
		return nil, fmt.Errorf("create worker tasks: %w", err)
	}
	return created, nil
}

// WorkerRoute is a queue an engine looks for a worker in.
type WorkerRoute struct {
	ProjectID string
	// EnvironmentID is the environment of the job. A worker of the whole project serves every one.
	EnvironmentID string
	Queue         string
}

// RoutableWorker is a worker of a route that a gateway delivers to.
type RoutableWorker struct {
	WorkerID  string
	ProjectID string
	GatewayID string
	// JobSlugs are the jobs the worker said it runs, empty for every job.
	JobSlugs   []string
	SlotsTotal int
	// OpenTasks counts the tasks it has not answered, without those the asking engine sent.
	OpenTasks int
}

// openTasksOf counts the open tasks of worker w, without those of the engine named by the
// placeholder engine.
func openTasksOf(engine string) string {
	return `(SELECT count(*) FROM worker_tasks t
		WHERE t.worker_id = w.id AND t.project_id = w.project_id AND t.status IN ('assigned', 'accepted')
		  AND t.engine_id IS DISTINCT FROM ` + engine + `)`
}

// routableWorker is true for a worker another process can send a task to: a gateway delivers for
// it and renews its lease.
const routableWorker = `w.status = 'active' AND w.gateway_id IS NOT NULL AND w.stream_lease_expires_at > now()`

// ListRoutableWorkers returns, for each route in order, the workers an engine in another process
// can send a task of that route to. It takes a system scope because one claimed batch holds the
// runs of many projects; each route names its own.
func (q *Queries) ListRoutableWorkers(ctx context.Context, system SystemScope, engineID string, routes []WorkerRoute) ([][]RoutableWorker, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRoutableWorkers")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list routable workers: %w", err)
	}
	projects, environments, queues := make([]string, len(routes)), make([]string, len(routes)), make([]string, len(routes))
	for i, r := range routes {
		projects[i], environments[i], queues[i] = r.ProjectID, r.EnvironmentID, r.Queue
	}
	rows, err := q.db.Query(ctx, `
		SELECT r.ord, w.id, w.project_id::text, w.gateway_id, w.job_slugs, w.slots_total, `+openTasksOf("$4::text")+`
		FROM unnest($1::uuid[], $2::text[], $3::text[]) WITH ORDINALITY AS r(project_id, environment_id, queue, ord)
		JOIN workers w ON w.project_id = r.project_id AND r.queue = ANY (w.queues)
		 AND (w.environment_id IS NULL OR w.environment_id = NULLIF(r.environment_id, '')::uuid)
		WHERE `+routableWorker,
		projects, environments, queues, engineID)
	if err != nil {
		return nil, fmt.Errorf("list routable workers: %w", err)
	}
	found := make([][]RoutableWorker, len(routes))
	var ord int64
	var w RoutableWorker
	if _, err := pgx.ForEachRow(rows, []any{&ord, &w.WorkerID, &w.ProjectID, &w.GatewayID, &w.JobSlugs, &w.SlotsTotal, &w.OpenTasks}, func() error {
		found[ord-1] = append(found[ord-1], w)
		w.JobSlugs = nil
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list routable workers: %w", err)
	}
	return found, nil
}

// ListRoutableQueues returns the queues an engine in another process may claim worker runs from:
// those with a free slot on a worker a gateway delivers to, and how many slots are free in all.
func (q *Queries) ListRoutableQueues(ctx context.Context, system SystemScope) (domain.WorkerQueueAvailability, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRoutableQueues")
	defer span.End()

	var available domain.WorkerQueueAvailability
	if err := bindSystemScope(system); err != nil {
		return available, fmt.Errorf("list routable queues: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		WITH live AS MATERIALIZED (
			SELECT w.project_id, w.environment_id, w.queues, w.slots_total - `+openTasksOf("''")+` AS free
			FROM workers w
			WHERE `+routableWorker+`
		)
		SELECT DISTINCT l.project_id::text, COALESCE(l.environment_id::text, ''), q.name,
		       (SELECT COALESCE(sum(free), 0) FROM live WHERE free > 0)::bigint
		FROM live l CROSS JOIN LATERAL unnest(l.queues) AS q(name)
		WHERE l.free > 0`)
	if err != nil {
		return available, fmt.Errorf("list routable queues: %w", err)
	}
	var ref domain.WorkerQueueRef
	var free int64
	if _, err := pgx.ForEachRow(rows, []any{&ref.ProjectID, &ref.EnvironmentID, &ref.QueueName, &free}, func() error {
		available.Queues = append(available.Queues, ref)
		available.SlotsAvailable = int(free)
		return nil
	}); err != nil {
		return domain.WorkerQueueAvailability{}, fmt.Errorf("list routable queues: %w", err)
	}
	return available, nil
}

// AwaitedTask is what an engine reads of a task it waits for.
type AwaitedTask struct {
	ID        string
	Status    domain.WorkerTaskStatus
	Delivered bool
	Declined  bool
	// Result is the worker's answer, nil until it gave one.
	Result *domain.WorkerTaskResult
	// LeaseEnded is true once nobody renews the lease of the worker.
	LeaseEnded bool
	// Moved is true when the worker's stream ends in another gateway than the task is addressed to.
	Moved bool
	// Age is how long ago the task was written.
	Age time.Duration
}

// ListAwaitedTasks reads the tasks an engine waits for. With closedOnly it returns only those that
// need nothing more from a worker, which is what a wake is about. The rest say whether the worker
// and its gateway are still there.
func (q *Queries) ListAwaitedTasks(ctx context.Context, system SystemScope, taskIDs []string, closedOnly bool) ([]AwaitedTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListAwaitedTasks")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list awaited tasks: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT t.id::text, t.status, t.delivered_at IS NOT NULL, t.declined_at IS NOT NULL,
		       t.result_status, t.result_output, t.result_error, t.result_duration_ms, t.result_received_at,
		       COALESCE(w.stream_lease_expires_at <= now() OR w.status = 'offline', true),
		       w.gateway_id IS DISTINCT FROM t.gateway_id,
		       (extract(epoch FROM now() - t.assigned_at) * 1000)::bigint
		FROM worker_tasks t
		LEFT JOIN workers w ON w.id = t.worker_id AND w.project_id = t.project_id
		WHERE t.id = ANY ($1::uuid[]) AND ($2::boolean IS FALSE OR t.status NOT IN ('assigned', 'accepted'))`,
		taskIDs, closedOnly)
	if err != nil {
		return nil, fmt.Errorf("list awaited tasks: %w", err)
	}
	defer rows.Close()
	var tasks []AwaitedTask
	for rows.Next() {
		var t AwaitedTask
		var status string
		var resultStatus, resultError *string
		var output []byte
		var durationMS *int64
		var receivedAt *time.Time
		var ageMS int64
		if err := rows.Scan(&t.ID, &status, &t.Delivered, &t.Declined,
			&resultStatus, &output, &resultError, &durationMS, &receivedAt, &t.LeaseEnded, &t.Moved, &ageMS); err != nil {
			return nil, fmt.Errorf("list awaited tasks: scan: %w", err)
		}
		t.Status = domain.WorkerTaskStatus(status)
		t.Age = time.Duration(ageMS) * time.Millisecond
		if resultStatus != nil {
			t.Result = buildWorkerTaskResult(resultStatus, output, resultError, durationMS, receivedAt)
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list awaited tasks: %w", err)
	}
	return tasks, nil
}

// WithdrawWorkerTask takes back a task no gateway has claimed. It and the claim exclude each other:
// a task it took back is never sent. It reports false when a gateway was first.
func (q *Queries) WithdrawWorkerTask(ctx context.Context, scope ProjectScope, taskID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.WithdrawWorkerTask")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("withdraw worker task: %w", err)
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE worker_tasks SET status = 'failed', finished_at = now()
		WHERE id = $1 AND project_id = $2 AND status = 'assigned' AND delivered_at IS NULL`, taskID, projectID)
	if err != nil {
		return false, fmt.Errorf("withdraw worker task: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// WithdrawUnsentTask takes back a task of a stream in this process that the stream will not send any
// more. It reports false when the task was closed first, by the end of the stream, which has moved
// the run already.
func (q *Queries) WithdrawUnsentTask(ctx context.Context, scope ProjectScope, taskID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.WithdrawUnsentTask")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("withdraw unsent task: %w", err)
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE worker_tasks SET status = 'failed', finished_at = now()
		WHERE id = $1 AND project_id = $2 AND status = 'assigned' AND engine_id IS NULL`, taskID, projectID)
	if err != nil {
		return false, fmt.Errorf("withdraw unsent task: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// CloseLostWorkerTask closes a task that was sent to a worker whose lease ended, so an answer that
// still arrives is refused. It reports false when the task was closed first or the worker is back.
func (q *Queries) CloseLostWorkerTask(ctx context.Context, scope ProjectScope, taskID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CloseLostWorkerTask")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("close lost worker task: %w", err)
	}
	tag, err := q.db.Exec(ctx, `
		UPDATE worker_tasks t SET status = 'failed', finished_at = now()
		WHERE t.id = $1 AND t.project_id = $2 AND t.status IN ('assigned', 'accepted')
		  AND NOT EXISTS (SELECT 1 FROM workers w WHERE w.id = t.worker_id AND w.project_id = t.project_id
		                  AND w.status <> 'offline' AND w.stream_lease_expires_at > now())`, taskID, projectID)
	if err != nil {
		return false, fmt.Errorf("close lost worker task: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// CanceledTask is what CancelWorkerTask did.
type CanceledTask struct {
	// Delivered is true when a gateway had claimed the task, so the worker may be running it.
	Delivered bool
	// GatewayID is the gateway that has to tell the worker. It is empty when nobody has to.
	GatewayID string
}

// CancelWorkerTask closes a task whose engine stopped waiting. A task a gateway claimed is
// addressed to the gateway the worker is at now, which tells the worker. A task that was closed
// first is left as it is, and one that was never written is none.
func (q *Queries) CancelWorkerTask(ctx context.Context, scope ProjectScope, taskID string) (CanceledTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelWorkerTask")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return CanceledTask{}, fmt.Errorf("cancel worker task: %w", err)
	}
	var canceled CanceledTask
	err = q.db.QueryRow(ctx, `
		WITH closed AS (
			UPDATE worker_tasks t SET
				status = 'failed', finished_at = now(),
				cancel_requested_at = CASE WHEN t.delivered_at IS NOT NULL THEN now() END,
				gateway_id = COALESCE((SELECT w.gateway_id FROM workers w WHERE w.id = t.worker_id AND w.project_id = t.project_id), t.gateway_id)
			WHERE t.id = $1 AND t.project_id = $2 AND t.status IN ('assigned', 'accepted')
			RETURNING t.delivered_at IS NOT NULL AS delivered, t.gateway_id
		)
		SELECT COALESCE((SELECT delivered FROM closed), t.delivered_at IS NOT NULL AND t.declined_at IS NULL),
		       COALESCE((SELECT gateway_id FROM closed WHERE delivered), '')
		FROM worker_tasks t WHERE t.id = $1 AND t.project_id = $2`,
		taskID, projectID).Scan(&canceled.Delivered, &canceled.GatewayID)
	if errors.Is(err, pgx.ErrNoRows) {
		return CanceledTask{}, nil
	}
	if err != nil {
		return CanceledTask{}, fmt.Errorf("cancel worker task: %w", err)
	}
	return canceled, nil
}

// GatewayTask is a task a gateway claimed, with what it needs to build the assignment.
type GatewayTask struct {
	ID        string
	WorkerID  string
	RunID     string
	ProjectID string
	Attempt   int
	// EngineID is the engine to wake once the task has an answer.
	EngineID string
	Call     domain.WorkerCall
	Payload  json.RawMessage
	// SigningSecret is the sealed signing secret of the job, as of the version the run is pinned to.
	SigningSecret string
}

// ClaimGatewayTasks takes up to limit tasks that wait for a gateway, oldest first, and marks them
// delivered, so no other claim returns them and their engine no longer takes them back. The caller
// has to send each one or decline it.
func (q *Queries) ClaimGatewayTasks(ctx context.Context, system SystemScope, gatewayID string, limit int) ([]GatewayTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimGatewayTasks")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("claim gateway tasks: %w", err)
	}
	// No SKIP LOCKED: it reads without a lock, locks what it picked in id order, and checks each row
	// again under its lock (specs/rowclaim). A worker that has moved to another gateway leaves its
	// rows unclaimed, for their engine to take back.
	rows, err := q.db.Query(ctx, `
WITH picked AS MATERIALIZED (
	SELECT t.id
	FROM worker_tasks t
	JOIN workers w ON w.id = t.worker_id AND w.project_id = t.project_id AND w.gateway_id = t.gateway_id
	WHERE t.gateway_id = $1 AND t.engine_id IS NOT NULL AND t.status = 'assigned' AND t.delivered_at IS NULL
	ORDER BY t.id
	LIMIT $2
),
target AS MATERIALIZED (
	SELECT l.id
	FROM (SELECT id FROM picked ORDER BY id) p
	CROSS JOIN LATERAL (
		SELECT t.id FROM worker_tasks t
		WHERE t.id = p.id AND t.gateway_id = $1 AND t.status = 'assigned' AND t.delivered_at IS NULL
		FOR UPDATE OF t
	) l
),
claimed AS (
	UPDATE worker_tasks t SET delivered_at = now()
	FROM target
	WHERE t.id = target.id
	RETURNING t.id, t.worker_id, t.run_id, t.project_id, t.attempt, t.engine_id, t.call
)
SELECT c.id::text, c.worker_id, c.run_id::text, c.project_id::text, c.attempt, c.engine_id, c.call, r.payload,
       COALESCE(CASE WHEN j.version = (c.call ->> 'job_version')::int THEN j.endpoint_signing_secret
                     ELSE (SELECT v.endpoint_signing_secret FROM job_versions v
                           WHERE v.job_id = r.definition_id AND v.version = (c.call ->> 'job_version')::int) END, '')
FROM claimed c
JOIN runs r ON r.id = c.run_id
LEFT JOIN jobs j ON j.id = r.definition_id
ORDER BY c.id`, gatewayID, limit)
	if err != nil {
		return nil, fmt.Errorf("claim gateway tasks: %w", err)
	}
	defer rows.Close()
	var tasks []GatewayTask
	for rows.Next() {
		var t GatewayTask
		if err := rows.Scan(&t.ID, &t.WorkerID, &t.RunID, &t.ProjectID, &t.Attempt, &t.EngineID, &t.Call, &t.Payload, &t.SigningSecret); err != nil {
			return nil, fmt.Errorf("claim gateway tasks: scan: %w", err)
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim gateway tasks: %w", err)
	}
	return tasks, nil
}

// DeclineGatewayTasks closes tasks a gateway claimed and did not send. Their engine looks for
// another worker, so it must never be called for a task that may have reached one. It returns the
// engines to wake.
func (q *Queries) DeclineGatewayTasks(ctx context.Context, system SystemScope, gatewayID string, taskIDs []string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeclineGatewayTasks")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("decline gateway tasks: %w", err)
	}
	var engines []string
	if err := q.db.QueryRow(ctx, `
		WITH target AS MATERIALIZED (
			SELECT l.id
			FROM (SELECT id FROM unnest($2::uuid[]) AS asked(id) ORDER BY id) p
			CROSS JOIN LATERAL (
				SELECT t.id FROM worker_tasks t
				WHERE t.id = p.id AND t.gateway_id = $1 AND t.engine_id IS NOT NULL AND t.status = 'assigned'
				FOR UPDATE OF t
			) l
		),
		declined AS (
			UPDATE worker_tasks t SET status = 'failed', declined_at = now(), finished_at = now()
			FROM target
			WHERE t.id = target.id
			RETURNING t.engine_id
		)
		SELECT ARRAY(SELECT DISTINCT engine_id FROM declined)`, gatewayID, taskIDs).Scan(&engines); err != nil {
		return nil, fmt.Errorf("decline gateway tasks: %w", err)
	}
	return engines, nil
}

// DeclineUnclaimedGatewayTasks closes every task addressed to a gateway that it has not claimed, for a
// gateway that shuts down. It never claims them first: a worker that connects elsewhere between a claim
// and a decline would have the task closed as lost (specs/gatewaydrain). It returns the engines to wake.
func (q *Queries) DeclineUnclaimedGatewayTasks(ctx context.Context, system SystemScope, gatewayID string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeclineUnclaimedGatewayTasks")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("decline unclaimed gateway tasks: %w", err)
	}
	var engines []string
	if err := q.db.QueryRow(ctx, `
		WITH target AS MATERIALIZED (
			SELECT l.id
			FROM (
				SELECT id FROM worker_tasks
				WHERE gateway_id = $1 AND engine_id IS NOT NULL AND status = 'assigned' AND delivered_at IS NULL
				ORDER BY id
			) p
			CROSS JOIN LATERAL (
				SELECT t.id FROM worker_tasks t
				WHERE t.id = p.id AND t.gateway_id = $1 AND t.status = 'assigned' AND t.delivered_at IS NULL
				FOR UPDATE OF t
			) l
		),
		declined AS (
			UPDATE worker_tasks t SET status = 'failed', declined_at = now(), finished_at = now()
			FROM target
			WHERE t.id = target.id
			RETURNING t.engine_id
		)
		SELECT ARRAY(SELECT DISTINCT engine_id FROM declined)`, gatewayID).Scan(&engines); err != nil {
		return nil, fmt.Errorf("decline unclaimed gateway tasks: %w", err)
	}
	return engines, nil
}

// GatewayCancel is a cancel a gateway has to pass on to a worker.
type GatewayCancel struct {
	TaskID    string
	WorkerID  string
	RunID     string
	ProjectID string
}

// ListGatewayCancels returns the cancels a gateway has not passed on, oldest first.
func (q *Queries) ListGatewayCancels(ctx context.Context, system SystemScope, gatewayID string, limit int) ([]GatewayCancel, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListGatewayCancels")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list gateway cancels: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT id::text, worker_id, run_id::text, project_id::text FROM worker_tasks
		WHERE gateway_id = $1 AND engine_id IS NOT NULL AND cancel_requested_at IS NOT NULL
		ORDER BY cancel_requested_at LIMIT $2`, gatewayID, limit)
	if err != nil {
		return nil, fmt.Errorf("list gateway cancels: %w", err)
	}
	cancels, err := pgx.CollectRows(rows, pgx.RowToStructByPos[GatewayCancel])
	if err != nil {
		return nil, fmt.Errorf("list gateway cancels: %w", err)
	}
	return cancels, nil
}

// FinishGatewayCancels records that the workers of these tasks were told, or are gone.
func (q *Queries) FinishGatewayCancels(ctx context.Context, system SystemScope, gatewayID string, taskIDs []string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FinishGatewayCancels")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("finish gateway cancels: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		WITH target AS MATERIALIZED (
			SELECT l.id
			FROM (SELECT id FROM unnest($2::uuid[]) AS asked(id) ORDER BY id) p
			CROSS JOIN LATERAL (
				SELECT t.id FROM worker_tasks t WHERE t.id = p.id AND t.gateway_id = $1 FOR UPDATE OF t
			) l
		)
		UPDATE worker_tasks t SET cancel_requested_at = NULL
		FROM target
		WHERE t.id = target.id`, gatewayID, taskIDs); err != nil {
		return fmt.Errorf("finish gateway cancels: %w", err)
	}
	return nil
}

// ClaimedTask is a task a gateway claimed and whose worker has not acknowledged it.
type ClaimedTask struct {
	ID        string
	WorkerID  string
	ProjectID string
}

// ListClaimedGatewayTasks returns the tasks this gateway claimed that are open and not acknowledged. A
// claim whose answer was lost leaves some the gateway does not know of.
func (q *Queries) ListClaimedGatewayTasks(ctx context.Context, system SystemScope, gatewayID string) ([]ClaimedTask, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListClaimedGatewayTasks")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list claimed gateway tasks: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT id::text, worker_id, project_id::text FROM worker_tasks
		WHERE gateway_id = $1 AND engine_id IS NOT NULL AND status = 'assigned' AND delivered_at IS NOT NULL`, gatewayID)
	if err != nil {
		return nil, fmt.Errorf("list claimed gateway tasks: %w", err)
	}
	tasks, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ClaimedTask])
	if err != nil {
		return nil, fmt.Errorf("list claimed gateway tasks: %w", err)
	}
	return tasks, nil
}
