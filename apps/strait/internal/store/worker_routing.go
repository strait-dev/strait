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
	//
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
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

// RoutableWorker is a worker that a gateway delivers to.
type RoutableWorker struct {
	WorkerID  string
	ProjectID string
	// EnvironmentID is the only environment the worker serves, empty for every one of its project.
	EnvironmentID string
	GatewayID     string
	Queues        []string
	// JobSlugs are the jobs the worker said it runs, empty for every job.
	JobSlugs []string
	// CodeVersion is the build the worker runs and WorkflowSlugs the workflows of it that it serves.
	CodeVersion   string
	WorkflowSlugs []string
	SlotsTotal    int
	// SlotsCarried are the slots taken by calls of earlier streams that are no open task.
	SlotsCarried int
	// OpenTasks counts the tasks of other engines than the asking one that it has not answered.
	OpenTasks int
}

// WorkerChoice is the worker an engine means to send a task of a route to.
type WorkerChoice struct {
	WorkerRoute

	WorkerID string
}

const (
	// routableWorker is true for a worker another process can send a task to: a gateway delivers for
	// it and renews its lease.
	routableWorker = `w.status = 'active' AND w.gateway_id IS NOT NULL AND w.stream_lease_expires_at > now()`
	// othersOpenTask is true for a task that holds a slot of its worker and that another engine than
	// the one called $1 sent. A task without an engine is none: it came over a stream the worker had to
	// an all process before, so while the worker still has it, its slot is one of slots_carried.
	othersOpenTask = `t.finished_at IS NULL AND t.status IN ('assigned', 'accepted') AND t.engine_id <> $1::text`
	// routableWorkerColumns are the fields of RoutableWorker but the last.
	routableWorkerColumns = `w.id, w.project_id::text, COALESCE(w.environment_id::text, ''), w.gateway_id, w.queues, w.job_slugs,
		COALESCE(w.code_version, ''), w.workflow_slugs, w.slots_total, w.slots_carried`
)

// Taken is how many slots are taken as far as the database says, without those of the asking engine.
func (w *RoutableWorker) Taken() int { return w.OpenTasks + w.SlotsCarried }

func (w *RoutableWorker) scan() []any {
	return []any{
		&w.WorkerID, &w.ProjectID, &w.EnvironmentID, &w.GatewayID, &w.Queues, &w.JobSlugs, &w.CodeVersion, &w.WorkflowSlugs,
		&w.SlotsTotal, &w.SlotsCarried, &w.OpenTasks,
	}
}

// ListRoutableWorkers returns every worker an engine in another process can send a task to, of all
// projects. It reads the whole fleet and every open task, so an engine calls it at a bounded rate and
// not for each batch of runs (ConfirmWorkerChoices).
//
// The open tasks come as rows of their own and are matched to their workers here. A join would depend
// on how many of them the planner expects, and a guess of one row makes it compare each worker with
// each group.
func (q *Queries) ListRoutableWorkers(ctx context.Context, system SystemScope, engineID string) ([]RoutableWorker, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRoutableWorkers")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list routable workers: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT `+routableWorkerColumns+`, 0::bigint FROM workers w WHERE `+routableWorker+`
		UNION ALL
		SELECT t.worker_id, t.project_id::text, '', '', NULL, '{}', '', '{}', 0, 0, count(*)
		FROM worker_tasks t WHERE `+othersOpenTask+` GROUP BY t.worker_id, t.project_id`, engineID)
	if err != nil {
		return nil, fmt.Errorf("list routable workers: %w", err)
	}
	type key struct{ project, worker string }
	var found []RoutableWorker
	open := map[key]int{}
	var w RoutableWorker
	if _, err := pgx.ForEachRow(rows, w.scan(), func() error {
		// Only a worker a gateway delivers to is in the first part.
		if w.GatewayID == "" {
			open[key{w.ProjectID, w.WorkerID}] = w.OpenTasks
		} else {
			found = append(found, w)
		}
		w.Queues, w.JobSlugs, w.WorkflowSlugs = nil, nil, nil
		return nil
	}); err != nil {
		return nil, fmt.Errorf("list routable workers: %w", err)
	}
	if len(open) > 0 {
		for i := range found {
			found[i].OpenTasks = open[key{found[i].ProjectID, found[i].WorkerID}]
		}
	}
	return found, nil
}

// ConfirmWorkerChoices reads the chosen workers again, in order. The answer is nil for one that cannot
// be sent a task of its route any more. Its cost depends on the choices and not on the workers there
// are: the subquery is not merged into the join, so each choice is one lookup by key.
//
// It takes a system scope because one claimed batch holds the runs of many projects; each choice names
// its own, and its worker is found in that project, environment and queue only.
func (q *Queries) ConfirmWorkerChoices(ctx context.Context, system SystemScope, engineID string, choices []WorkerChoice) ([]*RoutableWorker, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ConfirmWorkerChoices")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("confirm worker choices: %w", err)
	}
	projects, environments := make([]string, len(choices)), make([]string, len(choices))
	queues, workerIDs := make([]string, len(choices)), make([]string, len(choices))
	for i, c := range choices {
		projects[i], environments[i], queues[i], workerIDs[i] = c.ProjectID, c.EnvironmentID, c.Queue, c.WorkerID
	}
	rows, err := q.db.Query(ctx, `
		SELECT c.ord, w.*
		FROM unnest($2::uuid[], $3::text[], $4::text[], $5::text[]) WITH ORDINALITY AS c(project_id, environment_id, queue, worker_id, ord)
		CROSS JOIN LATERAL (
			SELECT `+routableWorkerColumns+`,
			       (SELECT count(*) FROM worker_tasks t WHERE t.worker_id = w.id AND t.project_id = w.project_id AND `+othersOpenTask+`)
			FROM workers w
			WHERE w.project_id = c.project_id AND w.id = c.worker_id AND c.queue = ANY (w.queues)
			  AND (w.environment_id IS NULL OR w.environment_id = NULLIF(c.environment_id, '')::uuid)
			  AND `+routableWorker+`
			OFFSET 0
		) w`, engineID, projects, environments, queues, workerIDs)
	if err != nil {
		return nil, fmt.Errorf("confirm worker choices: %w", err)
	}
	confirmed := make([]*RoutableWorker, len(choices))
	var ord int64
	var w RoutableWorker
	if _, err := pgx.ForEachRow(rows, append([]any{&ord}, w.scan()...), func() error {
		confirmed[ord-1] = new(w)
		w.Queues, w.JobSlugs, w.WorkflowSlugs = nil, nil, nil
		return nil
	}); err != nil {
		return nil, fmt.Errorf("confirm worker choices: %w", err)
	}
	return confirmed, nil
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
	// Closed is true when it closed the task. One it did not close has an answer, was closed by another
	// process, or was never written.
	Closed bool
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
		SELECT EXISTS (SELECT 1 FROM closed),
		       COALESCE((SELECT delivered FROM closed), t.delivered_at IS NOT NULL AND t.declined_at IS NULL),
		       COALESCE((SELECT gateway_id FROM closed WHERE delivered), '')
		FROM worker_tasks t WHERE t.id = $1 AND t.project_id = $2`,
		taskID, projectID).Scan(&canceled.Closed, &canceled.Delivered, &canceled.GatewayID)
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
	//
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	rows, err := q.db.Query(ctx, `
WITH picked AS MATERIALIZED (
	SELECT t.id
	FROM worker_tasks t
	JOIN workers w ON w.id = t.worker_id AND w.project_id = t.project_id AND w.gateway_id = t.gateway_id
	WHERE t.gateway_id = $1 AND t.engine_id IS NOT NULL AND t.status = 'assigned' AND t.delivered_at IS NULL AND t.finished_at IS NULL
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
				WHERE gateway_id = $1 AND engine_id IS NOT NULL AND status = 'assigned' AND delivered_at IS NULL AND finished_at IS NULL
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

// ListGatewayCancels returns the cancels a gateway has not passed on, oldest first, without those of the
// workers in full, which cannot be told now.
func (q *Queries) ListGatewayCancels(ctx context.Context, system SystemScope, gatewayID string, full []ActiveWorkerRef, limit int) ([]GatewayCancel, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListGatewayCancels")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list gateway cancels: %w", err)
	}
	workerIDs, projectIDs := make([]string, len(full)), make([]string, len(full))
	for i, w := range full {
		workerIDs[i], projectIDs[i] = w.WorkerID, w.ProjectID
	}
	rows, err := q.db.Query(ctx, `
		SELECT t.id::text, t.worker_id, t.run_id::text, t.project_id::text FROM worker_tasks t
		WHERE t.gateway_id = $1 AND t.engine_id IS NOT NULL AND t.cancel_requested_at IS NOT NULL
		  AND NOT EXISTS (SELECT 1 FROM unnest($3::text[], $4::uuid[]) AS busy(worker_id, project_id)
		                  WHERE busy.worker_id = t.worker_id AND busy.project_id = t.project_id)
		ORDER BY t.cancel_requested_at LIMIT $2`, gatewayID, limit, workerIDs, projectIDs)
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
		WHERE gateway_id = $1 AND engine_id IS NOT NULL AND status = 'assigned' AND delivered_at IS NOT NULL AND finished_at IS NULL`, gatewayID)
	if err != nil {
		return nil, fmt.Errorf("list claimed gateway tasks: %w", err)
	}
	tasks, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ClaimedTask])
	if err != nil {
		return nil, fmt.Errorf("list claimed gateway tasks: %w", err)
	}
	return tasks, nil
}

// WorkflowServed is what the workers of a project serve of one workflow, as a run of one code version of it
// asks: whether a connected worker serves that version, whether a worker that served it was seen since a
// cutoff, and which other version connected workers have served since before it.
type WorkflowServed struct {
	// Served is true when a connected worker serves the version.
	Served bool
	// Seen is true when a worker that serves the version, connected or not, was seen after the cutoff.
	Seen bool
	// Any is true when a connected worker serves the workflow in some version.
	Any bool
	// Other is a version of the workflow a connected worker has served since before the cutoff: the current
	// version of the workflow when one does, else the one served longest. Empty when there is none.
	Other string
}

// workflowServedSQL reads the workers of a project that list a workflow. A worker of no environment serves
// every one. A worker is connected while its row is active and its stream lease runs.
const workflowServedSQL = `
WITH listed AS (
	SELECT w.code_version, w.last_seen_at,
	       w.status = 'active' AND COALESCE(w.stream_lease_expires_at > now(), false) AS live,
	       COALESCE(w.code_version_since, w.registered_at) AS since
	FROM workers w
	WHERE w.project_id = $1::uuid AND w.code_version IS NOT NULL AND $3::text = ANY(w.workflow_slugs)
	  AND (w.environment_id IS NULL OR w.environment_id = NULLIF($2::text, '')::uuid)
),
current AS (
	SELECT v.code_version FROM workflows f JOIN workflow_versions v ON v.id = f.current_version_id
	WHERE f.project_id = $1::uuid AND f.slug = $3::text
)
SELECT COALESCE(bool_or(l.live AND l.code_version = $4::text), false),
       COALESCE(bool_or(l.code_version = $4::text AND l.last_seen_at > $5::timestamptz), false),
       COALESCE(bool_or(l.live), false),
       COALESCE((array_agg(l.code_version ORDER BY l.code_version IS NOT DISTINCT FROM (SELECT code_version FROM current) DESC, l.since)
                 FILTER (WHERE l.live AND l.code_version <> $4::text AND l.since <= $5::timestamptz))[1], '')
FROM listed l`

// ServedWorkflowVersions reads what the workers of the scope's project, in environmentID or in every
// environment, serve of the workflow with the slug, for a run of codeVersion; cutoff is the start of the
// time a version must have been served, or not served, to count.
func (q *Queries) ServedWorkflowVersions(ctx context.Context, scope ProjectScope, environmentID, workflow, codeVersion string, cutoff time.Time) (WorkflowServed, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ServedWorkflowVersions")
	defer span.End()

	bound, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowServed{}, fmt.Errorf("served workflow versions: %w", err)
	}
	var served WorkflowServed
	if err := bound.db.QueryRow(ctx, workflowServedSQL, projectID, environmentID, workflow, codeVersion, cutoff).
		Scan(&served.Served, &served.Seen, &served.Any, &served.Other); err != nil {
		return WorkflowServed{}, fmt.Errorf("served workflow versions: %w", err)
	}
	return served, nil
}
