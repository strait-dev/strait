package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// TriggerKeyWorkflow scopes a trigger key to a code-first workflow.
const TriggerKeyWorkflow TriggerKeyKind = "workflow"

// ErrWorkflowDisabled means the workflow takes no new run: it is disabled or archived.
var ErrWorkflowDisabled = errors.New("workflow is disabled")

// WorkflowTrigger is a run of a workflow to create.
type WorkflowTrigger struct {
	// WorkflowID or Slug names the workflow. An id is looked up in every environment the scope
	// reaches, a slug in the environment of the scope only, as a registration writes it.
	WorkflowID, Slug string
	// Payload is the input of the run. With PayloadRef it is the document that object storage holds, which
	// CheckInput checks, and the row keeps only the reference.
	Payload json.RawMessage
	// PayloadRef is an input over the inline limit, which the caller stored as a value of the run RunID before
	// the transaction. The run takes it in the transaction that creates it (specs/bigvalue, Take). A trigger that
	// creates no run leaves the value without an owner, and the sweep deletes it.
	PayloadRef *domain.ValueRef
	// RunID is the id of the run to create, set with PayloadRef. Empty makes a new one.
	RunID          string
	IdempotencyKey string
	Priority       int
	ConcurrencyKey string
	TriggeredBy    string
	CreatedBy      string
	// Asked is who asked for the run. See domain.WorkflowRun.
	Asked json.RawMessage
	// StartWithin is the start window: a run that has not started by then ends expired with no
	// call. Zero means none.
	StartWithin time.Duration
	// CheckInput, when set, checks the payload against the input schema of the version the run is
	// pinned to, before anything is written. schema is nil when the version has none. The schema of a version
	// never changes, so a check may keep it compiled by versionID.
	CheckInput func(versionID string, schema json.RawMessage) error
	// Admit, when set, holds the project's run quotas first in the transaction, before any lock of the
	// trigger: it takes the admission lock of the project, as a job trigger does, and refuses the run when
	// the count is at the quota.
	Admit func(ctx context.Context, tx DBTX, projectID string) error
}

// WorkflowRunCreated runs in the transaction that creates a run, after its row is written, so
// what it writes commits with the run or not at all. It is where the ready event is sent.
type WorkflowRunCreated func(ctx context.Context, tx DBTX, run *domain.WorkflowRun) error

// TriggerWorkflow creates a run of a workflow, pinned to its current version, with its
// run.created event and its deadline timer. A repeated idempotency key returns the run the key
// holds, and fresh is false: nothing is written then.
//
// The admission lock of the project (with Admit), the project, the workflow, the key and the run are
// locked and written in that order, the order of every run insert.
func (q *Queries) TriggerWorkflow(ctx context.Context, scope TenantScope, in *WorkflowTrigger, created WorkflowRunCreated) (run *domain.WorkflowRun, fresh bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.TriggerWorkflow")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, false, fmt.Errorf("trigger workflow: %w", err)
	}
	err = q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		run, fresh, err = tq.triggerWorkflowTx(ctx, projectID, environmentID, in, created)
		return err
	})
	if err != nil {
		return nil, false, fmt.Errorf("trigger workflow: %w", err)
	}
	if run == nil {
		// The transaction returns the run it wrote or the run the key holds whenever it succeeds.
		return nil, false, errors.New("trigger workflow: the transaction returned no run")
	}
	return run, fresh, nil
}

// triggerWorkflowTx is the transaction of TriggerWorkflow, on queries its caller bound.
//
//nolint:gocognit,gocyclo,cyclop // The locks, the checks and the insert stay together, so their order reads top to bottom.
func (q *Queries) triggerWorkflowTx(ctx context.Context, projectID, environmentID string, in *WorkflowTrigger, created WorkflowRunCreated) (*domain.WorkflowRun, bool, error) {
	fire, scheduled := scheduleFireOf(ctx, in.IdempotencyKey)
	if scheduled {
		// The run of an earlier try of the fire is there however old its trigger key is, and no limit counts it again.
		earlier, err := q.getWorkflowRunOfFire(ctx, projectID, in.WorkflowID, fire.Key)
		if err != nil || earlier != nil {
			return earlier, false, err
		}
	}
	if in.Admit != nil {
		if err := in.Admit(ctx, q.db, projectID); err != nil {
			return nil, false, err
		}
	}
	target, err := q.lockWorkflowForTrigger(ctx, projectID, environmentID, in)
	if err != nil {
		return nil, false, err
	}
	if scheduled {
		if err := q.holdScheduleFire(ctx, projectID, fire); err != nil {
			return nil, false, err
		}
	}
	if in.CheckInput != nil {
		if err := in.CheckInput(target.versionID, target.inputSchema); err != nil {
			return nil, false, err
		}
	}
	run := target.newRun(projectID, in)
	if scheduled {
		run.ScheduleID, run.ScheduleName = fire.ScheduleID, fire.Name
	}
	if holder, err := q.workflowTriggerKeyHolder(ctx, projectID, target.workflowID, in.IdempotencyKey, run.ID); err != nil || holder != nil {
		return holder, false, err
	}
	if err := insertWorkflowRun(ctx, q.db, run, in.StartWithin, target.runTimeout); err != nil {
		return nil, false, err
	}
	if err := attachWorkflowPayload(ctx, q.db, run, ""); err != nil {
		return nil, false, err
	}
	if created != nil {
		if err := created(ctx, q.db, run); err != nil {
			return nil, false, err
		}
	}
	return run, true, nil
}

// WorkflowTriggerTarget is what a trigger with a large input reads before the upload.
type WorkflowTriggerTarget struct {
	// VersionID is the current version of the workflow, and InputSchema its input schema, nil for none.
	VersionID   string
	InputSchema json.RawMessage
	// Holder is the run the idempotency key of the trigger answers with, or nil when the key is free or the trigger
	// has none.
	Holder *domain.WorkflowRun
}

// WorkflowTriggerTarget reads the current version of the workflow a trigger names, the input schema of that version
// and the run its idempotency key answers with, with the answers of TriggerWorkflow: ErrWorkflowNotFound and
// ErrWorkflowDisabled. It writes nothing and claims no key. A trigger with a large input reads it before the upload,
// so a trigger that is refused anyway, or that only returns an earlier run, stores no value; the transaction of the
// trigger checks all of it again.
func (q *Queries) WorkflowTriggerTarget(ctx context.Context, scope TenantScope, workflowID, slug, key string) (WorkflowTriggerTarget, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.WorkflowTriggerTarget")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowTriggerTarget{}, fmt.Errorf("read workflow trigger target: %w", err)
	}
	var out WorkflowTriggerTarget
	err = q.RunInTx(ctx, func(ctx context.Context, tq *Queries) error {
		target, err := tq.lockWorkflowForTrigger(ctx, projectID, environmentID, &WorkflowTrigger{WorkflowID: workflowID, Slug: slug})
		if err != nil {
			return err
		}
		holder, err := tq.getWorkflowTriggerKeyRun(ctx, projectID, target.workflowID, key)
		if err != nil {
			return err
		}
		out = WorkflowTriggerTarget{VersionID: target.versionID, InputSchema: target.inputSchema, Holder: holder}
		return nil
	})
	if err != nil {
		return WorkflowTriggerTarget{}, fmt.Errorf("read workflow trigger target: %w", err)
	}
	return out, nil
}

// getWorkflowTriggerKeyRun returns the run the key of a workflow answers with, as claimWorkflowTriggerKey would find it,
// or nil when the key is free or empty. It takes no lock: a trigger that claims the key later may still find another
// run, and the claim decides.
func (q *Queries) getWorkflowTriggerKeyRun(ctx context.Context, projectID, workflowID, key string) (*domain.WorkflowRun, error) {
	if key == "" {
		return nil, nil //nolint:nilnil // No key holds no run; the caller tests for nil.
	}
	var holder string
	// run-kinds: workflow. The key is scoped to a workflow, and a key names its run.
	err := q.db.QueryRow(ctx, `
		SELECT k.run_id FROM workflows d
		JOIN trigger_keys k ON k.project_id = d.project_id AND k.scope_kind = $2::text AND k.scope_id = d.id
		  AND k.key = $4::text AND k.environment_id IS NOT DISTINCT FROM d.environment_id
		JOIN runs r ON r.id = k.run_id AND r.project_id = k.project_id
		WHERE d.id = $3::uuid AND d.project_id = $1::uuid
		  AND (k.expires_at > NOW() OR `+triggerKeyHeld+`)`,
		projectID, string(TriggerKeyWorkflow), workflowID, key,
	).Scan(&holder)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // A free key holds no run; the caller tests for nil.
	}
	if err != nil {
		return nil, fmt.Errorf("find trigger key run: %w", err)
	}
	return q.getWorkflowRun(ctx, projectID, "", holder)
}

// workflowTriggerKeyHolder claims the idempotency key of a trigger for runID, and returns the run that already holds
// it, or nil when the key is new or the trigger has none.
func (q *Queries) workflowTriggerKeyHolder(ctx context.Context, projectID, workflowID, key, runID string) (*domain.WorkflowRun, error) {
	if key == "" {
		return nil, nil //nolint:nilnil // No key holds no run; the caller tests for nil.
	}
	holder, err := claimWorkflowTriggerKey(ctx, q.db, projectID, workflowID, key, runID)
	if err != nil || holder == "" {
		return nil, err
	}
	return q.getWorkflowRun(ctx, projectID, "", holder)
}

// workflowForTrigger is what a trigger reads of a workflow and its current version.
type workflowForTrigger struct {
	workflowID, environmentID string
	versionID, codeVersion    string
	maxAttempts               int
	runTimeout                time.Duration
	mode                      domain.ExecutionMode
	queue                     string
	inputSchema               json.RawMessage
}

func (t *workflowForTrigger) newRun(projectID string, in *WorkflowTrigger) *domain.WorkflowRun {
	id := in.RunID
	if id == "" {
		id = uuid.Must(uuid.NewV7()).String()
	}
	payload := in.Payload
	var payloadRef *domain.ValueRef
	if in.PayloadRef != nil {
		ref := *in.PayloadRef
		payload, payloadRef = nil, &ref
	}
	return &domain.WorkflowRun{
		ID: id, ProjectID: projectID, EnvironmentID: t.environmentID, WorkflowID: t.workflowID,
		VersionID: t.versionID, CodeVersion: t.codeVersion, State: domain.RunStateQueued, Attempt: 1,
		MaxAttempts: t.maxAttempts, DispatchMode: t.mode, QueueName: t.queue, Priority: in.Priority,
		ConcurrencyKey: in.ConcurrencyKey, IdempotencyKey: in.IdempotencyKey, Payload: payload, PayloadRef: payloadRef,
		TriggeredBy: in.TriggeredBy, CreatedBy: in.CreatedBy, Asked: in.Asked,
	}
}

// attachWorkflowPayload makes a workflow run that tx just created the owner of the value it has as its input, and
// writes the reference into its row. The value was uploaded for the run itself, or belongs to from: the parent of an
// invoked child. A run with an inline input takes no statement.
func attachWorkflowPayload(ctx context.Context, tx DBTX, run *domain.WorkflowRun, from string) error {
	if run.PayloadRef == nil {
		return nil
	}
	ref := *run.PayloadRef
	return attachRunPayload(ctx, tx, &domain.JobRun{ID: run.ID, ProjectID: run.ProjectID, ParentRunID: from, PayloadRef: &ref})
}

// lockWorkflowForTrigger reads the workflow of a trigger with its current version, and holds the
// workflow and its project against a delete until the transaction ends.
func (q *Queries) lockWorkflowForTrigger(ctx context.Context, projectID, environmentID string, in *WorkflowTrigger) (workflowForTrigger, error) {
	args := sqlArgs{projectID}
	var match string
	switch {
	case in.WorkflowID != "":
		if _, err := uuid.Parse(in.WorkflowID); err != nil {
			return workflowForTrigger{}, ErrWorkflowNotFound
		}
		match = "w.id = " + args.add(in.WorkflowID) + inEnvironment(&args, "w.environment_id", environmentID)
	case in.Slug != "":
		match = "w.slug = " + args.add(in.Slug) + " AND " + exactEnvironment(&args, "w.environment_id", environmentID)
	default:
		return workflowForTrigger{}, ErrWorkflowNotFound
	}
	var t workflowForTrigger
	var enabled, archived bool
	var runTimeoutMS int64
	var inputSchema *string
	err := q.db.QueryRow(ctx, `
		WITH run_project AS MATERIALIZED (
			SELECT deleted_at FROM projects WHERE id = $1::uuid FOR KEY SHARE
		)
		SELECT w.id::text, COALESCE(w.environment_id::text, ''), w.enabled, w.archived_at IS NOT NULL,
			COALESCE(v.id::text, ''), COALESCE(v.code_version, ''), COALESCE(v.max_attempts, 0), COALESCE(v.run_timeout_ms, 0),
			COALESCE(v.dispatch_mode, ''), COALESCE(v.queue_name, ''), v.input_schema::text
		FROM workflows w
		LEFT JOIN workflow_versions v ON v.workflow_id = w.id AND v.id = w.current_version_id
		WHERE w.project_id = $1::uuid AND `+match+` AND `+runProjectLive+`
		FOR KEY SHARE OF w`, args...,
	).Scan(&t.workflowID, &t.environmentID, &enabled, &archived, &t.versionID, &t.codeVersion, &t.maxAttempts, &runTimeoutMS,
		&t.mode, &t.queue, &inputSchema)
	if errors.Is(err, pgx.ErrNoRows) {
		return workflowForTrigger{}, ErrWorkflowNotFound
	}
	if err != nil {
		return workflowForTrigger{}, fmt.Errorf("read workflow: %w", err)
	}
	if !enabled || archived {
		return workflowForTrigger{}, ErrWorkflowDisabled
	}
	if t.versionID == "" {
		return workflowForTrigger{}, ErrWorkflowNotFound
	}
	if err := q.refuseArchivedEnvironment(ctx, t); err != nil {
		return workflowForTrigger{}, err
	}
	t.runTimeout = time.Duration(runTimeoutMS) * time.Millisecond
	if inputSchema != nil {
		t.inputSchema = json.RawMessage(*inputSchema)
	}
	return t, nil
}

// refuseArchivedEnvironment returns ErrEnvironmentArchived when the environment of the workflow is archived. FOR
// SHARE conflicts with the update that archives the environment, so an archive racing the trigger either commits
// first and is seen here, or waits until the run commits.
func (q *Queries) refuseArchivedEnvironment(ctx context.Context, t workflowForTrigger) error {
	if t.environmentID == "" {
		return nil
	}
	var archived bool
	err := q.db.QueryRow(ctx, `SELECT archived_at IS NOT NULL FROM environments WHERE id = $1::uuid FOR SHARE`, t.environmentID).Scan(&archived)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read environment of workflow: %w", err)
	}
	if archived {
		return fmt.Errorf("%w: workflow %s is in it", domain.ErrEnvironmentArchived, t.workflowID)
	}
	return nil
}

// claimWorkflowTriggerKey is ClaimTriggerKey for a workflow: it gives the key to runID, or
// returns the run that holds it.
func claimWorkflowTriggerKey(ctx context.Context, db DBTX, projectID, workflowID, key, runID string) (holder string, err error) {
	var rowID string
	err = db.QueryRow(ctx, triggerKeyClaimSQL("workflows", "d.environment_id"),
		projectID, string(TriggerKeyWorkflow), workflowID, key, runID, TriggerKeyTTL.Microseconds(),
	).Scan(&rowID, &holder)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrWorkflowNotFound
	}
	if err != nil {
		return "", fmt.Errorf("claim trigger key: %w", err)
	}
	if holder == runID {
		return "", nil
	}
	// A new statement, so it sees the holder as committed while the claim waited for the row.
	tag, err := db.Exec(ctx, triggerKeyTakeOverSQL, rowID, runID, TriggerKeyTTL.Microseconds())
	if err != nil {
		return "", fmt.Errorf("claim trigger key: take over: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return "", nil
	}
	return holder, nil
}

// insertWorkflowRunSQL creates a queued workflow run with the run.created event and the deadline
// timer that every run insert writes.
var insertWorkflowRunSQL = `
WITH moved AS (
	INSERT INTO runs (id, project_id, environment_id, kind, definition_id, version_id, state, attempt, max_attempts,
		queue_name, priority, concurrency_key, dispatch_mode, payload, triggered_by, created_by, idempotency_key,
		queued_at, expires_at, deadline_at, replay_of_run_id, tags, metadata, schedule_id, schedule_name)
	VALUES ($1::uuid, $2::uuid, $3::uuid, 'workflow', $4::uuid, $5::uuid, 'queued', 1, $6, $7, $8, $9, $10, $11::jsonb, $12, $13, $14,
		now(), now() + NULLIF($15::bigint, 0) * interval '1 microsecond', now() + NULLIF($16::bigint, 0) * interval '1 microsecond',
		$17::uuid, COALESCE($18::jsonb, '{}'::jsonb), $19::jsonb, $20::uuid, $21)
	RETURNING ` + runInsertMoved + `, expires_at
),` + runCreatedOutboxEffect("$22::jsonb") + `,
` + runTimerEffect() + `
SELECT m.created_at, m.expires_at, m.deadline_at FROM moved m`

func insertWorkflowRun(ctx context.Context, db DBTX, run *domain.WorkflowRun, startWithin, runTimeout time.Duration) error {
	return insertWorkflowRunLinked(ctx, db, run, startWithin, runTimeout, workflowRunLink{})
}

// workflowRunLink is what a run that replays another is stored with: the run it replays, the tags of that run and the
// metadata of the request.
type workflowRunLink struct {
	replayOf string
	tags     json.RawMessage
	metadata map[string]string
}

// insertWorkflowRunLinked is insertWorkflowRun for a run that replays another. The run is stored with the trace of
// ctx, the request that creates it.
func insertWorkflowRunLinked(ctx context.Context, db DBTX, run *domain.WorkflowRun, startWithin, runTimeout time.Duration,
	link workflowRunLink,
) error {
	metadata := WithRunTrace(ctx, link.metadata)
	err := db.QueryRow(ctx, insertWorkflowRunSQL,
		run.ID, run.ProjectID, nilIfEmptyString(run.EnvironmentID), run.WorkflowID, run.VersionID, run.MaxAttempts, run.QueueName,
		run.Priority, nilIfEmptyString(run.ConcurrencyKey), string(run.DispatchMode), dbscan.NilIfEmptyRawMessage(run.Payload),
		run.TriggeredBy, nilIfEmptyString(run.CreatedBy), nilIfEmptyString(run.IdempotencyKey),
		startWithin.Microseconds(), runTimeout.Microseconds(), nilIfEmptyString(link.replayOf), dbscan.NilIfEmptyRawMessage(link.tags),
		runTraceDocument(metadata), nilIfEmptyString(run.ScheduleID), nilIfEmptyString(run.ScheduleName), dbscan.NilIfEmptyRawMessage(run.Asked),
	).Scan(&run.CreatedAt, &run.ExpiresAt, &run.DeadlineAt)
	if err != nil {
		return fmt.Errorf("create workflow run: %w", err)
	}
	run.TraceID = domain.RunTraceID(metadata)
	return nil
}

// GetWorkflowRun returns one workflow run of the scope, or ErrRunNotFound.
func (q *Queries) GetWorkflowRun(ctx context.Context, scope TenantScope, runID string) (*domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowRun")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow run: %w", err)
	}
	if _, err := uuid.Parse(runID); err != nil {
		return nil, ErrRunNotFound
	}
	return q.getWorkflowRun(ctx, projectID, environmentID, runID)
}

func (q *Queries) getWorkflowRun(ctx context.Context, projectID, environmentID, runID string) (*domain.WorkflowRun, error) {
	args := sqlArgs{runID, projectID}
	var run domain.WorkflowRun
	var payload, payloadRef []byte
	var traceparent string
	err := q.db.QueryRow(ctx, `
		SELECT r.id::text, r.project_id::text, COALESCE(r.environment_id::text, ''), r.definition_id::text, r.version_id::text,
			v.code_version, r.state, r.attempt, r.max_attempts, r.dispatch_mode, r.queue_name, r.priority,
			COALESCE(r.concurrency_key, ''), COALESCE(r.idempotency_key, ''), r.payload, r.triggered_by, COALESCE(r.created_by, ''),
			r.expires_at, r.deadline_at, r.created_at, r.payload_ref, COALESCE(r.metadata->>'`+domain.RunMetadataTraceParent+`', ''),
			COALESCE(r.schedule_id::text, ''), COALESCE(r.schedule_name, '')
		FROM runs r
		JOIN workflow_versions v ON v.id = r.version_id AND v.project_id = r.project_id
		WHERE r.id = $1::uuid AND r.project_id = $2::uuid AND r.kind = 'workflow' AND `+liveProject("$2")+
		inEnvironment(&args, "r.environment_id", environmentID), args...,
	).Scan(&run.ID, &run.ProjectID, &run.EnvironmentID, &run.WorkflowID, &run.VersionID, &run.CodeVersion, &run.State,
		&run.Attempt, &run.MaxAttempts, &run.DispatchMode, &run.QueueName, &run.Priority, &run.ConcurrencyKey,
		&run.IdempotencyKey, &payload, &run.TriggeredBy, &run.CreatedBy, &run.ExpiresAt, &run.DeadlineAt, &run.CreatedAt,
		&payloadRef, &traceparent, &run.ScheduleID, &run.ScheduleName)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow run: %w", err)
	}
	run.TraceID = domain.TraceID(traceparent)
	if payload != nil {
		run.Payload = payload
	}
	if payloadRef != nil {
		var ref domain.ValueRef
		if err := json.Unmarshal(payloadRef, &ref); err != nil {
			return nil, fmt.Errorf("get workflow run: read payload_ref: %w", err)
		}
		run.PayloadRef = &ref
	}
	return &run, nil
}

// WorkflowReplayRunCreator returns the WorkflowRunCreator of the trigger: it creates the run that replays a dead
// letter as a trigger creates a run, on the version the replay names, with the input, priority, concurrency key and
// tags of the dead letter, and then calls created in the same transaction, so a replay is counted and queued as any
// other run of the workflow.
func WorkflowReplayRunCreator(created WorkflowRunCreated) WorkflowRunCreator {
	return func(ctx context.Context, tx DBTX, source WorkflowReplaySource) (string, error) {
		version, err := readWorkflowVersionForReplay(ctx, tx, source.ProjectID, source.VersionID)
		if err != nil {
			return "", err
		}
		run := &domain.WorkflowRun{
			ID: uuid.Must(uuid.NewV7()).String(), ProjectID: source.ProjectID, EnvironmentID: source.EnvironmentID,
			WorkflowID: source.WorkflowID, VersionID: source.VersionID, CodeVersion: version.codeVersion,
			State: domain.RunStateQueued, Attempt: 1, MaxAttempts: version.maxAttempts, DispatchMode: version.mode,
			QueueName: version.queue, Priority: source.Priority, ConcurrencyKey: source.ConcurrencyKey,
			Payload: source.Payload, TriggeredBy: domain.TriggerReplay, CreatedBy: source.CreatedBy,
		}
		if source.PayloadRef != nil {
			run.Payload = nil
		}
		link := workflowRunLink{replayOf: source.RunID, tags: source.Tags, metadata: source.Metadata}
		if err := insertWorkflowRunLinked(ctx, tx, run, 0, version.runTimeout, link); err != nil {
			return "", err
		}
		if err := attachReplayPayload(ctx, tx, run, &source); err != nil {
			return "", err
		}
		if created != nil {
			if err := created(ctx, tx, run); err != nil {
				return "", err
			}
		}
		return run.ID, nil
	}
}

// attachReplayPayload gives the replay the payload object of its dead letter, when the payload is one.
func attachReplayPayload(ctx context.Context, tx DBTX, run *domain.WorkflowRun, source *WorkflowReplaySource) error {
	if source.PayloadRef == nil {
		return nil
	}
	ref := *source.PayloadRef
	owner := &domain.JobRun{ID: run.ID, ProjectID: run.ProjectID, ReplayOfRunID: source.RunID, PayloadRef: &ref}
	return attachRunPayload(ctx, tx, owner)
}

// readWorkflowVersionForReplay reads what a new run takes from the version a replay names.
func readWorkflowVersionForReplay(ctx context.Context, db DBTX, projectID, versionID string) (workflowForTrigger, error) {
	var t workflowForTrigger
	var runTimeoutMS int64
	err := db.QueryRow(ctx, `
		SELECT code_version, max_attempts, COALESCE(run_timeout_ms, 0), dispatch_mode, queue_name
		FROM workflow_versions WHERE id = $1::uuid AND project_id = $2::uuid`, versionID, projectID,
	).Scan(&t.codeVersion, &t.maxAttempts, &runTimeoutMS, &t.mode, &t.queue)
	if errors.Is(err, pgx.ErrNoRows) {
		return workflowForTrigger{}, ErrWorkflowNotReplayable
	}
	if err != nil {
		return workflowForTrigger{}, fmt.Errorf("read the version of a replay: %w", err)
	}
	t.runTimeout = time.Duration(runTimeoutMS) * time.Millisecond
	return t, nil
}
