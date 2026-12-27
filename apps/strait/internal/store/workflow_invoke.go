package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// step.invoke starts a job or a workflow as a child run and waits for its end (specs/workflowwait, rule 7). The
// opening fixes the id of the child on the wait, so the run that starts later is that one and no other, also when
// the start runs again after a kill. A timer starts it in a transaction of its own, which checks that the wait
// is still open. The end of the child is told to the parent by a timer the statement that ends the child writes.

// openInvoke decides an invoke at its opening: a target this project does not have and a depth past the limit are
// saved failures the code can catch. Otherwise the wait gets the id of its child and a timer that starts it.
func (p *workflowOpenPlan) openInvoke(ctx context.Context, q *Queries, wait *workflowWaitInsert, spec WorkflowWaitSpec) (*workflowWaitInsert, *workflowWaitMet, error) {
	target := *spec.Invoke
	if p.run.depth+1 > MaxWorkflowInvokeDepth {
		return nil, failedWait(ErrorTypeDepthExceeded, "an invoke may nest at most "+strconv.Itoa(MaxWorkflowInvokeDepth)+" deep"), nil
	}
	found, err := q.getInvokeTarget(ctx, p.projectID, p.run.environmentID, &target)
	if err != nil {
		return nil, nil, err
	}
	if target.movesSecrets {
		return nil, failedWait(ErrorTypeTargetNotFound, "version "+target.Version+" of job "+strconv.Quote(target.Slug)+
			" calls another endpoint than the job does now, and the job has secrets"), nil
	}
	if !found {
		// The same answer for a target of another project, so a run learns nothing about other projects.
		return nil, failedWait(ErrorTypeTargetNotFound, "this project has no "+target.Kind+" "+strconv.Quote(target.Slug)), nil
	}
	// The child runs the version found here, so its input schema is known now: an input it does not accept is
	// refused with the save, as a trigger with that input is. An input by reference was read before the transaction,
	// which never waits on object storage; the reference names its size and hash, so it is the bytes read.
	if target.Kind == InvokeWorkflow && p.open.CheckInput != nil {
		input, checked := target.Input, true
		if target.InputRef != nil {
			input, checked = target.RefInput, target.RefInput != nil
		}
		if checked {
			if err := p.open.CheckInput(target.VersionID, target.inputSchema, input); err != nil {
				return nil, nil, &InvokeInputRefusedError{Field: target.InputField, Err: err}
			}
		}
	}
	encoded, err := json.Marshal(target)
	if err != nil {
		return nil, nil, fmt.Errorf("encode invoke target: %w", err)
	}
	child := uuid.Must(uuid.NewV7()).String()
	wait.child, wait.invoke, wait.inputRef = &child, encoded, target.InputRef
	return wait, nil, nil
}

// takeInvokeInputs makes the run the owner of the input of each invoke the opening writes, before anything is
// written, so the value stays until the child starts and takes it too, however long that takes (specs/bigvalue,
// InvokeInput). The run must have uploaded the value or own it already, in its own project, and the reference must
// have the size and hash that were stored. It reports false, and has written nothing, when one cannot be taken: the
// opening is refused as a save of a result that names such a value is (value_missing). The run and its attempt are
// locked before the values, the order of a save (specs/lockorder).
func (p *workflowOpenPlan) takeInvokeInputs(ctx context.Context, q *Queries) (bool, error) {
	var refs []domain.ValueRef
	for i := range p.waits {
		if p.waits[i].inputRef != nil {
			refs = append(refs, *p.waits[i].inputRef)
		}
	}
	if len(refs) == 0 {
		return true, nil
	}
	run := RunValueOwner(p.projectID, p.open.RunID)
	err := TakeBigValues(ctx, q.db, run, []ValueOwner{run}, refs...)
	if errors.Is(err, ErrBlobNotFound) || errors.Is(err, ErrInvalidValueOwner) {
		return false, nil
	}
	if _, wrong := errors.AsType[*BigValueIntegrityError](err); wrong {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("take the input of an invoke: %w", err)
	}
	return true, nil
}

// failedWait is a wait that failed at its opening with an error of Strait.
func failedWait(errorType, message string) *workflowWaitMet {
	encoded, err := json.Marshal(map[string]any{"type": errorType, "message": message, "retry": false})
	if err != nil {
		encoded = []byte(`{"type":"` + errorType + `","message":"the step failed","retry":false}`)
	}
	return &workflowWaitMet{state: StepStateFailed, errorJSON: encoded}
}

// jobVersionMovesSecrets says that the version v of the job j calls another address than j does now, and that j has
// secrets. A run carries the secrets its job has now, so such a run needs the right to write secrets, which a
// workflow does not have. A worker gets no secrets with a run.
const jobVersionMovesSecrets = `(v.dispatch_mode <> '` + string(domain.ExecutionModeWorker) + `'
	AND (j.dispatch_mode = '` + string(domain.ExecutionModeWorker) + `' OR v.endpoint_url <> j.endpoint_url
		OR COALESCE(v.fallback_endpoint_url, '') <> COALESCE(j.fallback_endpoint_url, ''))
	AND EXISTS (SELECT 1 FROM secrets s WHERE s.project_id = j.project_id AND s.job_id = j.id))`

// getInvokeTarget looks up the job or workflow of an invoke in the project and environment of the run, with the
// version it names, and fills in its ids. A disabled or archived target is not found.
func (q *Queries) getInvokeTarget(ctx context.Context, projectID string, environmentID *string, target *WorkflowInvokeTarget) (bool, error) {
	var (
		definition, version, schema *string
		err                         error
	)
	switch target.Kind {
	case InvokeJob:
		number, ok := jobVersionNumber(target.Version)
		if !ok {
			// A version that is no number names no version of a job.
			return false, nil
		}
		err = q.db.QueryRow(ctx, `
			SELECT j.id::text, v.version_id::text, COALESCE(`+jobVersionMovesSecrets+`, FALSE) FROM jobs j
			LEFT JOIN job_versions v ON v.job_id = j.id AND v.version = $4
			WHERE j.project_id = $1::uuid AND j.slug = $2 AND j.environment_id IS NOT DISTINCT FROM $3::uuid AND j.enabled
			  AND ($4 = 0 OR v.job_id IS NOT NULL)`,
			projectID, target.Slug, environmentID, number).Scan(&definition, &version, &target.movesSecrets)
	case InvokeWorkflow:
		err = q.db.QueryRow(ctx, `
			SELECT w.id::text, v.id::text, v.input_schema::text FROM workflows w
			JOIN workflow_versions v ON v.workflow_id = w.id
				AND (($4 = '' AND v.id = w.current_version_id) OR ($4 <> '' AND v.code_version = $4))
			WHERE w.project_id = $1::uuid AND w.slug = $2 AND w.environment_id IS NOT DISTINCT FROM $3::uuid
			  AND w.enabled AND w.archived_at IS NULL`,
			projectID, target.Slug, environmentID, target.Version).Scan(&definition, &version, &schema)
	default:
		return false, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("find invoke target: %w", err)
	}
	target.DefinitionID = deref(definition)
	target.VersionID = deref(version)
	if schema != nil && *schema != jsonNull {
		target.inputSchema = json.RawMessage(*schema)
	}
	return true, nil
}

// jobVersionNumber reads the version an invoke names for a job: empty is the current one (0), and anything other
// than a positive number names none.
func jobVersionNumber(version string) (int, bool) {
	if version == "" {
		return 0, true
	}
	number, err := strconv.Atoi(version)
	return number, err == nil && number >= 1
}

// WorkflowChildStart is the start of the child of one invoke.
type WorkflowChildStart struct {
	WaitID, ParentRunID, ChildRunID string
	// Started is false when there was nothing to start: the wait is closed, the child exists, or the parent ended.
	Started bool
	// Missing is set when the target is gone since the wait opened; the caller fails the wait.
	Missing bool
	// Limited is set when the project was at a run limit: no child started and the timer of the invoke fires
	// again later.
	Limited bool
	// QuotaExceeded is set when the project was at a run limit after the invoke's own timeout passed; the caller
	// fails the wait with ErrorTypeQuotaExceeded.
	QuotaExceeded bool
	// Refused is set when admit returned ErrWorkflowChildRefused: no child started and none is tried again; the
	// caller fails the wait with ErrorTypeQuotaExceeded.
	Refused bool
}

// LockWorkflowChildAdmission takes the admission locks of the projects of the children a timer batch may start
// (LockProjectsAdmission, in key order), before the batch locks any run: a trigger takes the lock of its project
// before the parent it counts children for, so the batch must too (specs/lockorder, ChildStartAdmitsFirst).
func (q *Queries) LockWorkflowChildAdmission(ctx context.Context, projectIDs []string) error {
	if err := LockProjectsAdmission(ctx, q.db, projectIDs); err != nil {
		return fmt.Errorf("lock the admission of invoked children: %w", err)
	}
	return nil
}

// ErrorTypeQuotaExceeded fails the step of an invoke whose child found its project at its daily or monthly run
// limit, or at a run quota until the invoke's own timeout passed.
const ErrorTypeQuotaExceeded = "strait.quota_exceeded"

// WorkflowChildAdmit holds the limits of a trigger for one child of an invoke of projectID, in tx: the run quotas
// and the daily cost budget. The caller took the project's admission lock first, before it locked any run
// (specs/lockorder, ChildStartAdmitsFirst). It reports false at a limit, and never passes it.
type WorkflowChildAdmit func(ctx context.Context, tx DBTX, projectID string) (bool, error)

// ErrWorkflowChildRefused is what a WorkflowChildAdmit returns for a child that waiting does not help.
var ErrWorkflowChildRefused = errors.New("the child run is refused")

// WorkflowChildMeter counts children that started, all of projectID, on the project's runs meter in tx, the
// transaction that inserted them. When they pass the project's daily or monthly run limit it counts nothing and
// says how many still fit; the caller rolls the children back.
type WorkflowChildMeter func(ctx context.Context, tx DBTX, projectID string, children int64) (*WorkflowChildRefusal, error)

// WorkflowChildRefusal is the run limit that children of invokes passed.
type WorkflowChildRefusal struct {
	// Limit is the key of the limit, such as "runs_per_day", and Max its value.
	Limit string
	Max   int64
	// Room is how many more runs the limit allows now.
	Room    int64
	ResetAt time.Time
}

// The wait of a child at a run limit: its timer fires again after the time the wait has been open, at least
// workflowChildRetryFirst and at most workflowChildRetryLongest, so the tries are 1 s apart, then 2, 4, up to 60 s.
const (
	workflowChildRetryFirst   = time.Second
	workflowChildRetryLongest = time.Minute
)

// workflowChildRetryAt is when the start of a child at a run limit is tried again: the delay doubles with the time
// the wait has been open, from 1 s to 60 s, and never goes past the invoke's own timeout, when the step fails.
func workflowChildRetryAt(openedAt, now time.Time, timeoutAt *time.Time) time.Time {
	delay := min(max(now.Sub(openedAt), workflowChildRetryFirst), workflowChildRetryLongest)
	at := now.Add(delay)
	if timeoutAt != nil && timeoutAt.Before(at) {
		at = *timeoutAt
	}
	return at
}

const workflowInvokeLockSQL = `
SELECT w.run_id::text, w.child_run_id::text, w.invoke::text, w.state, w.child_started_at IS NOT NULL,
	r.state, r.project_id::text, r.environment_id::text, r.lineage_depth, r.deadline_at, w.opened_at, now(),
	COALESCE(r.metadata->>'` + domain.RunMetadataTraceParent + `', ''), COALESCE(r.metadata->>'` + domain.RunMetadataTraceState + `', '')
FROM workflow_run_waits w
JOIN runs r ON r.id = w.run_id AND r.kind = 'workflow'
WHERE w.id = $1::uuid AND w.kind = 'invoke'
FOR NO KEY UPDATE OF r`

// StartWorkflowChild starts the child run of an invoke wait, in the caller's transaction, with no run limit. It
// locks the parent run, so a cancel of the parent either comes first and nothing starts, or comes after and finds
// the child. The child is a new row with the id the opening fixed: a second start finds it and starts nothing.
func (q *Queries) StartWorkflowChild(ctx context.Context, waitID string, deadline WorkflowChildDeadline) (WorkflowChildStart, error) {
	return q.StartWorkflowChildAdmitted(ctx, waitID, deadline, nil)
}

// StartWorkflowChildAdmitted is StartWorkflowChild that asks admit, when set, before it inserts the child. At a
// limit no child starts: the invoke's timer is armed again (workflowChildRetryAt), or, once the invoke's own
// timeout passed, the start reports QuotaExceeded (specs/workflowwait, StartKid; specs/admission, ChildDecide). The
// caller counts the children that started on the runs meter (WorkflowChildMeter).
func (q *Queries) StartWorkflowChildAdmitted(ctx context.Context, waitID string, deadline WorkflowChildDeadline, admit WorkflowChildAdmit) (WorkflowChildStart, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.StartWorkflowChild")
	defer span.End()

	var (
		start                  = WorkflowChildStart{WaitID: waitID}
		invokeText, waitState  string
		started                bool
		parentState, projectID string
		environmentID          *string
		depth                  int32
		parentDeadline         *time.Time
		openedAt, now          time.Time
		traceparent, state     string
	)
	err := q.db.QueryRow(ctx, workflowInvokeLockSQL, waitID).Scan(&start.ParentRunID, &start.ChildRunID, &invokeText,
		&waitState, &started, &parentState, &projectID, &environmentID, &depth, &parentDeadline, &openedAt, &now,
		&traceparent, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return start, nil
	}
	if err != nil {
		return start, fmt.Errorf("start child run: %w", err)
	}
	if started || waitState != WorkflowWaitOpen || domain.RunStateName(parentState).IsFinal() {
		return start, nil
	}
	var target WorkflowInvokeTarget
	if err := json.Unmarshal([]byte(invokeText), &target); err != nil {
		return start, fmt.Errorf("start child run: read the target: %w", err)
	}
	if held, err := q.admitChild(ctx, &start, admit, projectID, target.TimeoutMs, openedAt, now); err != nil || held {
		return start, err
	}
	child := workflowChild{
		id: start.ChildRunID, parent: start.ParentRunID, projectID: projectID, environmentID: environmentID,
		depth: int(depth) + 1, parentDeadline: parentDeadline, target: target, deadlineOf: deadline,
		// The child is in the trace of its parent: the timer that starts it has no trace of its own.
		metadata: WithRunTrace(ContextWithTrace(context.Background(), traceparent, state), nil), //nolint:contextcheck // See above.
	}
	inserted, missing, err := q.insertChild(ctx, child)
	if err != nil || !inserted {
		start.Missing = missing
		return start, err
	}
	if _, err := q.db.Exec(ctx, `UPDATE workflow_run_waits SET child_started_at = now() WHERE id = $1::uuid`, waitID); err != nil {
		return start, fmt.Errorf("start child run: %w", err)
	}
	start.Started = true
	return start, nil
}

// admitChild asks admit, when set, for the child of start. At a limit it holds the child back and reports true.
func (q *Queries) admitChild(ctx context.Context, start *WorkflowChildStart, admit WorkflowChildAdmit, projectID string, timeoutMs int64, openedAt, now time.Time) (bool, error) {
	if admit == nil {
		return false, nil
	}
	admitted, err := admit(ctx, q.db, projectID)
	if errors.Is(err, ErrWorkflowChildRefused) {
		start.Refused = true
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("start child run: admit: %w", err)
	}
	if admitted {
		return false, nil
	}
	return true, q.holdChildAtLimit(ctx, start, projectID, timeoutMs, openedAt, now)
}

// holdChildAtLimit is the start of a child at a run limit: the step fails once the invoke's own timeout passed, and
// otherwise its timer fires again. The run's deadline ends the run with its waits, so it needs no case here.
func (q *Queries) holdChildAtLimit(ctx context.Context, start *WorkflowChildStart, projectID string, timeoutMs int64, openedAt, now time.Time) error {
	var timeoutAt *time.Time
	if timeoutMs > 0 {
		at := openedAt.Add(time.Duration(timeoutMs) * time.Millisecond)
		timeoutAt = &at
	}
	if timeoutAt != nil && !now.Before(*timeoutAt) {
		start.QuotaExceeded = true
		return nil
	}
	start.Limited = true
	return q.RearmWorkflowTimer(ctx, TimerWorkflowInvoke, start.WaitID, projectID, workflowChildRetryAt(openedAt, now, timeoutAt))
}

var errInvokeTargetGone = errors.New("the target of the invoke is gone")

// insertChild inserts the child run of an invoke. It reports missing for a target that is gone since the wait
// opened, and inserts nothing, without an error, when the deadline of the parent passed: the parent's own timer
// ends it and closes the wait with it.
func (q *Queries) insertChild(ctx context.Context, child workflowChild) (inserted, missing bool, err error) {
	switch child.target.Kind {
	case InvokeJob:
		err = q.insertJobChild(ctx, child)
	case InvokeWorkflow:
		err = q.insertWorkflowChild(ctx, child)
	default:
		err = errInvokeTargetGone
	}
	switch {
	case errors.Is(err, errInvokeTargetGone), errors.Is(err, ErrJobNotFound), errors.Is(err, ErrJobVersionNotFound):
		return false, true, nil
	case errors.Is(err, domain.ErrParentDeadlinePassed):
		return false, false, nil
	case err != nil:
		return false, false, fmt.Errorf("start child run: %w", err)
	default:
		return true, false, nil
	}
}

type workflowChild struct {
	id, parent, projectID string
	environmentID         *string
	depth                 int
	parentDeadline        *time.Time
	target                WorkflowInvokeTarget
	deadlineOf            WorkflowChildDeadline
	// metadata holds the trace of the parent, or is nil.
	metadata map[string]string
}

// inputRef is a copy of the reference to the input of the child, or nil for an inline input. The child takes the
// value from its parent, which took it at the opening (specs/bigvalue, TakeOnCopy).
func (c workflowChild) inputRef() *domain.ValueRef {
	if c.target.InputRef == nil {
		return nil
	}
	ref := *c.target.InputRef
	return &ref
}

// WorkflowChildDeadline is the deadline of a child from its parent's deadline, the timeout of the invoke (0 for
// none) and the time of the start (specs/deadline, rule 3). The workflows module owns the rule.
type WorkflowChildDeadline func(parent *time.Time, own time.Duration, now time.Time) *time.Time

// childDeadline is when the child must end: the earlier of the deadline of its parent and the timeout of the
// invoke. Children get the shorter deadline (specs/deadline).
func (c workflowChild) childDeadline(now time.Time) *time.Time {
	if c.deadlineOf != nil {
		return c.deadlineOf(c.parentDeadline, time.Duration(c.target.TimeoutMs)*time.Millisecond, now)
	}
	deadline := c.parentDeadline
	if c.target.TimeoutMs > 0 {
		own := now.Add(time.Duration(c.target.TimeoutMs) * time.Millisecond)
		if deadline == nil || own.Before(*deadline) {
			deadline = &own
		}
	}
	return deadline
}

// insertJobChild creates the job run of an invoke through the insert of every job run, queued and due now, so the
// leader of due runs gives it its ready event. Its deadline is the earlier of the parent's and the invoke's.
func (q *Queries) insertJobChild(ctx context.Context, c workflowChild) error {
	now := time.Now()
	run := &domain.JobRun{
		ID: c.id, JobID: c.target.DefinitionID, ProjectID: c.projectID, Payload: c.target.Input, PayloadRef: c.inputRef(),
		ParentRunID: c.parent, LineageDepth: c.depth, TriggeredBy: domain.TriggerSpawn, NextRetryAt: &now,
		IdempotencyKey: "invoke:" + c.id, Metadata: c.metadata,
	}
	if c.target.Version != "" {
		version, err := strconv.Atoi(c.target.Version)
		if err != nil {
			return errInvokeTargetGone
		}
		// The job can have moved or got a secret since the invoke opened.
		var moves bool
		if err := q.db.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM jobs j JOIN job_versions v ON v.job_id = j.id AND v.version = $3
				WHERE j.id = $1::uuid AND j.project_id = $2::uuid AND `+jobVersionMovesSecrets+`)`,
			c.target.DefinitionID, c.projectID, version).Scan(&moves); err != nil {
			return fmt.Errorf("check the address of the job version: %w", err)
		}
		if moves {
			return errInvokeTargetGone
		}
		run.JobVersion = version
	}
	if c.target.TimeoutMs > 0 {
		// A whole number of seconds, rounded up, so the child never gets less than the invoke asked for.
		run.RunTimeoutSecsOverride = int(max((time.Duration(c.target.TimeoutMs)*time.Millisecond+time.Second-1)/time.Second, 1))
	}
	insert, err := PrepareRunInsert(run)
	if err != nil {
		return err
	}
	return InsertRun(ctx, q.db, run, insert)
}

// insertWorkflowChild creates the workflow run of an invoke on the version the opening found, queued and due now.
// Its deadline is the earliest of its parent's, the invoke's and the run timeout of its own version
// (specs/deadline, rule 3). The effects are those of every new run: its created event, its deadline timer, and the
// count of its parent's children.
func (q *Queries) insertWorkflowChild(ctx context.Context, c workflowChild) error {
	deadline := c.childDeadline(time.Now())
	var inserted bool
	err := q.db.QueryRow(ctx, `
		WITH version AS (
			SELECT w.id AS workflow_id, v.id AS version_id, v.max_attempts, v.queue_name, v.dispatch_mode,
				now() + NULLIF(v.run_timeout_ms, 0) * interval '1 millisecond' AS own_deadline
			FROM workflows w JOIN workflow_versions v ON v.workflow_id = w.id AND v.id = $5::uuid
			WHERE w.id = $4::uuid AND w.project_id = $2::uuid AND w.enabled AND w.archived_at IS NULL
		),
		moved AS (
			INSERT INTO runs (id, project_id, environment_id, kind, definition_id, version_id, state, attempt, max_attempts,
				queue_name, dispatch_mode, payload, parent_run_id, root_run_id, lineage_depth, triggered_by,
				idempotency_key, queued_at, next_retry_at, deadline_at, metadata)
			SELECT $1::uuid, $2::uuid, $3::uuid, 'workflow', v.workflow_id, v.version_id, 'queued', 1, v.max_attempts,
				v.queue_name, v.dispatch_mode, $6::jsonb, $7::uuid,
				COALESCE((SELECT COALESCE(p.root_run_id, p.id) FROM runs p WHERE p.id = $7::uuid AND p.kind = 'workflow'), $7::uuid),
				$8, '`+domain.TriggerSpawn+`', 'invoke:' || $1::text, now(), CURRENT_TIMESTAMP,
				LEAST($9::timestamptz, v.own_deadline), $10::jsonb
			FROM version v
			ON CONFLICT (id) DO NOTHING
			RETURNING `+runInsertMoved+`
		)`+runInsertEffects(runInsertLinked, true)+`
		SELECT EXISTS (SELECT 1 FROM moved)`,
		c.id, c.projectID, c.environmentID, c.target.DefinitionID, c.target.VersionID, jsonText(c.target.Input), c.parent,
		c.depth, deadline, runTraceDocument(c.metadata)).Scan(&inserted)
	if err != nil {
		return err
	}
	if inserted {
		child := &domain.WorkflowRun{ID: c.id, ProjectID: c.projectID, PayloadRef: c.inputRef()}
		return attachWorkflowPayload(ctx, q.db, child, c.parent)
	}
	var exists bool
	if err := q.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1::uuid AND kind = 'workflow')`, c.id).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return errInvokeTargetGone
	}
	return nil
}

// WorkflowChildEnd is how a child run ended, as its parent hears it.
type WorkflowChildEnd struct {
	WaitID, ParentRunID, ChildRunID string
	State                           domain.RunStateName
	Result, ResultRef               json.RawMessage
	Error                           string
	Declared                        json.RawMessage
}

const workflowChildEndSQL = `
SELECT w.id::text, w.run_id::text, c.id::text, c.state, c.result::text, c.result_ref::text, COALESCE(c.error, ''),
	c.declared_error::text
FROM workflow_run_waits w
JOIN runs c ON c.id = w.child_run_id AND c.kind IN ('job', 'workflow')
WHERE (w.project_id, w.child_run_id) IN (SELECT * FROM unnest($1::uuid[], $2::uuid[])) AND w.state = 'open'`

// WorkflowChildRef names a child run in its project.
type WorkflowChildRef struct {
	ProjectID, RunID string
}

// ReadWorkflowChildEnds returns the ends of the children named, whose waits are still open. A child that has not
// ended is left out. The children are read, not locked: no transaction locks a parent and its child.
func (q *Queries) ReadWorkflowChildEnds(ctx context.Context, children []WorkflowChildRef) ([]WorkflowChildEnd, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadWorkflowChildEnds")
	defer span.End()

	projects, ids := make([]string, len(children)), make([]string, len(children))
	for i, c := range children {
		projects[i], ids[i] = c.ProjectID, c.RunID
	}
	rows, err := q.db.Query(ctx, workflowChildEndSQL, projects, ids)
	if err != nil {
		return nil, fmt.Errorf("read child ends: %w", err)
	}
	ends, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (WorkflowChildEnd, error) {
		var (
			end                   WorkflowChildEnd
			state                 string
			result, ref, declared *string
		)
		err := row.Scan(&end.WaitID, &end.ParentRunID, &end.ChildRunID, &state, &result, &ref, &end.Error, &declared)
		end.State, end.Result, end.ResultRef, end.Declared = domain.RunStateName(state), rawOf(result), rawOf(ref), rawOf(declared)
		return end, err
	})
	if err != nil {
		return nil, fmt.Errorf("read child ends: %w", err)
	}
	return slices.DeleteFunc(ends, func(end WorkflowChildEnd) bool { return !end.State.IsFinal() }), nil
}

// WorkflowChildToCancel is a child run whose parent stopped waiting for it.
type WorkflowChildToCancel struct {
	RunID string
	State domain.RunStateName
}

const workflowChildrenToCancelSQL = `
SELECT c.id::text, c.state
FROM workflow_run_waits w
JOIN runs c ON c.id = w.child_run_id AND c.kind IN ('job', 'workflow')
WHERE w.run_id = ANY($1::uuid[]) AND w.kind = 'invoke' AND w.state IN ('canceled', 'expired')
  AND c.state IN ` + runUnfinishedStates + `
ORDER BY c.id
FOR UPDATE OF c`

// LockWorkflowChildrenToCancel locks the children that the closed invokes of the runs still have running, in id
// order, and returns them with the state they have under the lock. A child that is claimed or starts to wait at the
// same time is returned in its new state, so the move that cancels it is not refused (specs/workflowwait,
// CancelLocks). It is called in a transaction that locks no parent.
func (q *Queries) LockWorkflowChildrenToCancel(ctx context.Context, parentRunIDs []string) ([]WorkflowChildToCancel, error) {
	rows, err := q.db.Query(ctx, workflowChildrenToCancelSQL, parentRunIDs)
	if err != nil {
		return nil, fmt.Errorf("lock children to cancel: %w", err)
	}
	children, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (WorkflowChildToCancel, error) {
		var c WorkflowChildToCancel
		var state string
		err := row.Scan(&c.RunID, &state)
		c.State = domain.RunStateName(state)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("lock children to cancel: %w", err)
	}
	return children, nil
}
