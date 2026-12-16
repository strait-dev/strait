package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// One call of a code-first workflow run: what the engine reads to make it, and the move that ends it. A call has
// no table. It is one claim of the run: ready_generation is its number, the open run_attempts row its lease.

// WorkflowCallRun is what a call of a workflow run is made from.
type WorkflowCallRun struct {
	RunID, ProjectID, EnvironmentID string
	WorkflowID, VersionID           string
	Workflow, CodeVersion           string
	State                           domain.RunStateName
	Attempt, MaxAttempts            int
	Claim                           int64
	IdempotencyKey                  string
	Payload                         json.RawMessage
	PayloadRef                      *domain.ValueRef
	DeadlineAt                      *time.Time
	LineageDepth                    int
	Mode                            domain.ExecutionMode
	EndpointID, Queue, Protocol     string
	// Budget and Timeout are 0 where the version leaves them to the server.
	Budget, Timeout time.Duration
	Retry           json.RawMessage
	VersionGone     domain.VersionGonePolicy
	// WaitsResolved is the number of the last wait of the run that resolved when the call was read. The journal
	// read after it holds all of them.
	WaitsResolved int
	// Cleanup says the run carries out the cleanups of another run (specs/workflowcleanup).
	Cleanup bool
}

// workflowCallRunSQL reads a run that a claim took, with its version and workflow.
const workflowCallRunSQL = `
SELECT ` + workflowCallRunColumns + workflowCallRunFrom + `
WHERE r.id = $1::uuid AND r.kind = 'workflow'`

// workflowCallRunColumns and workflowCallRunFrom are the run, version and workflow a call is made from, as
// callRunScan reads them. workflowCallOpenSQL adds the endpoint.
const workflowCallRunColumns = `r.id::text, r.project_id::text, COALESCE(r.environment_id::text, ''), w.id::text, v.id::text, w.slug, v.code_version,
	r.state, r.attempt, r.max_attempts, r.ready_generation, COALESCE(r.idempotency_key, ''), r.payload, r.payload_ref,
	r.deadline_at, r.lineage_depth, v.dispatch_mode, COALESCE(v.endpoint_id::text, ''), v.queue_name, v.protocol_version,
	COALESCE(v.budget_ms, 0), COALESCE(v.timeout_ms, 0), v.retry::text, w.version_gone_policy,
	COALESCE(a.waits_resolved, 0), r.triggered_by IS NOT DISTINCT FROM 'cleanup'`

// workflowCallRunFrom joins a run to its workflow, its version and its open attempt.
//
// run-kinds: workflow. The run joins its workflow and workflow version, which only a workflow run has.
const workflowCallRunFrom = `
FROM runs r
JOIN workflows w ON w.id = r.definition_id AND w.project_id = r.project_id
JOIN workflow_versions v ON v.id = r.version_id AND v.workflow_id = w.id
LEFT JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt AND a.outcome IS NULL`

// GetWorkflowCallRun returns what a call of the workflow run needs. It is read by the engine, which works for
// every project.
func (q *Queries) GetWorkflowCallRun(ctx context.Context, runID string) (*WorkflowCallRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowCallRun")
	defer span.End()
	ctx = PlatformContext(ctx, PlatformExecutor)

	var scan callRunScan
	err := q.db.QueryRow(ctx, workflowCallRunSQL, runID).Scan(scan.dest()...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow call run: %w", err)
	}
	run, err := scan.run()
	if err != nil {
		return nil, fmt.Errorf("get workflow call run: %w", err)
	}
	return run, nil
}

// callRunScan holds the columns of workflowCallRunSQL as they are scanned.
type callRunScan struct {
	r                    WorkflowCallRun
	state, mode, gone    string
	attempt, maxAttempts int32
	depth, waits         int32
	budgetMs, timeoutMs  int64
	payloadRef, retry    *string
}

func (s *callRunScan) dest() []any {
	r := &s.r
	return []any{
		&r.RunID, &r.ProjectID, &r.EnvironmentID, &r.WorkflowID, &r.VersionID, &r.Workflow, &r.CodeVersion,
		&s.state, &s.attempt, &s.maxAttempts, &r.Claim, &r.IdempotencyKey, &r.Payload, &s.payloadRef, &r.DeadlineAt,
		&s.depth, &s.mode, &r.EndpointID, &r.Queue, &r.Protocol, &s.budgetMs, &s.timeoutMs, &s.retry, &s.gone, &s.waits,
		&r.Cleanup,
	}
}

func (s *callRunScan) run() (*WorkflowCallRun, error) {
	run := s.r
	if s.payloadRef != nil {
		var ref domain.ValueRef
		if err := json.Unmarshal([]byte(*s.payloadRef), &ref); err != nil {
			return nil, fmt.Errorf("payload reference: %w", err)
		}
		run.PayloadRef = &ref
	}
	if s.retry != nil {
		run.Retry = json.RawMessage(*s.retry)
	}
	run.State, run.Mode, run.VersionGone = domain.RunStateName(s.state), domain.ExecutionMode(s.mode), domain.VersionGonePolicy(s.gone)
	run.Attempt, run.MaxAttempts, run.LineageDepth, run.WaitsResolved = int(s.attempt), int(s.maxAttempts), int(s.depth), int(s.waits)
	run.Budget, run.Timeout = time.Duration(s.budgetMs)*time.Millisecond, time.Duration(s.timeoutMs)*time.Millisecond
	return &run, nil
}

// WorkflowCallState is a workflow run as the end of a call finds it, under the lock of the run.
type WorkflowCallState struct {
	State domain.RunStateName
	// Held says the claim of the call still holds the run: it is running on that claim.
	Held                 bool
	Attempt, MaxAttempts int
	PauseRequested       bool
	// Saved says the claim of the call saved a step.
	Saved bool
	// LastSavedAttempt is the highest attempt number on which some claim saved a step, or 0.
	LastSavedAttempt int
	// Steps holds the state of each row the end asked about, by key. A key with no row is missing.
	Steps map[uuid.UUID]JournalStepState
	// Rows is the number of rows of the journal, read only when the end asks for it.
	Rows int
	// VersionGone is the policy of the workflow when the code of the run's version is gone, read under the lock
	// of the run and a share lock of the workflow. It is read only for an end whose first decision was a
	// version_gone move, which is then decided again with it; empty otherwise, and the decider keeps the policy
	// the call read when it started.
	VersionGone domain.VersionGonePolicy
}

// JournalStepState is the state of one row, and when a running one may try again.
type JournalStepState struct {
	State   string
	NextTry *time.Time
}

// WorkflowCallMove is how the end of a call moves its run. To empty moves nothing.
type WorkflowCallMove struct {
	To domain.RunStateName
	// NextAttempt counts the call against the run: the run goes on with the next attempt.
	NextAttempt bool
	// DueAt makes a queued run due later.
	DueAt *time.Time
	// DueIn makes a queued run due this long after now, by the database clock. DueAt wins when both are set.
	DueIn     time.Duration
	Result    json.RawMessage
	ResultRef *domain.ValueRef
	Error     string
	Reason    domain.FailureReason
	Declared  *domain.DeclaredError
	// VersionGone is set when the endpoint answered that the code of the run's version is gone.
	VersionGone *WorkflowVersionGone
}

// WorkflowCallEnd names the call that ends and the steps its end looks at.
type WorkflowCallEnd struct {
	RunID   string
	Attempt int
	Claim   int64
	Steps   []uuid.UUID
	// CountRows asks for the number of rows of the journal, which a completed call is checked against.
	CountRows bool
	// Charge is the cost of a call that was made. The end writes it while the claim still holds the run, and
	// settles the reservation the claim took (specs/budgets, WfCallEnd). Nil charges nothing.
	Charge *WorkflowCallCharge
}

// WorkflowCallCharge is what one call of a workflow run cost.
type WorkflowCallCharge struct {
	AmountMicroUSD int64
	// Mode is the dispatch mode of the call: http or worker.
	Mode string
}

// settleWorkflowCallSQL records the cost of one call of a workflow run in the ledger, keyed by the run and the
// claim that made it, adds it to the day's compute_cost meter, and deletes the reservation of that claim, in the
// transaction that ends the call. The triggers of the ledger and of the reservations count both into the budgets.
// A repeat of the end writes no second row.
const settleWorkflowCallSQL = `
WITH charged AS (
	INSERT INTO billing_cost_events (
		idempotency_key, org_id, project_id, period_date, dispatch_mode,
		compute_cost_microusd, created_at, run_id, job_id, environment_id)
	SELECT 'strait:cost_recorded:' || r.id::text || ':' || $3::bigint, COALESCE(org_ref_of(p.org_id), ''),
	       r.project_id, (now() AT TIME ZONE 'UTC')::date, $4::text, $5::bigint, now(), r.id, NULL, r.environment_id
	FROM runs r
	LEFT JOIN projects p ON p.id = r.project_id
	WHERE r.id = $1::uuid AND r.project_id = $2::uuid AND r.kind = 'workflow'
	ON CONFLICT (idempotency_key) DO NOTHING
	RETURNING project_id, period_date, compute_cost_microusd
),
metered AS (
	INSERT INTO usage_daily (project_id, day, meter, shard, amount)
	SELECT k.project_id, k.period_date, 'compute_cost', ` + usageDailyShard + `, k.compute_cost_microusd
	FROM charged k` + addToUsageDay + `
)
DELETE FROM cost_reservations WHERE run_id = $1::uuid AND project_id = $2::uuid AND claim_generation = $3::bigint`

// settleWorkflowCall charges the call that ends, while its claim holds the run. A call with no charge, or whose
// claim no longer holds the run, writes nothing.
func (q *Queries) settleWorkflowCall(ctx context.Context, projectID string, end WorkflowCallEnd, held bool) error {
	if end.Charge == nil || !held {
		return nil
	}
	if _, err := q.db.Exec(ctx, settleWorkflowCallSQL, end.RunID, projectID, end.Claim, end.Charge.Mode,
		end.Charge.AmountMicroUSD); err != nil {
		return fmt.Errorf("settle workflow call: %w", err)
	}
	return nil
}

// workflowCallLockSQL locks the run of a call that ends, then, while the claim of the call holds it, its open
// attempt, and reads the run. The run is locked before its attempt, as every move locks them. A save locks only the
// attempt, so holding it is what keeps a save of the claim from committing between the read of what the call
// saved and the move (specs/workflowall-tools, EndLocksAttempt).
const workflowCallLockSQL = `
WITH r AS (
	SELECT r.id, r.state, r.ready_generation, r.attempt, r.max_attempts FROM runs r
	WHERE r.id = $1::uuid AND r.project_id = $2::uuid AND r.kind = 'workflow'
	FOR NO KEY UPDATE
),
a AS (
	SELECT COALESCE(a.pause_requested, false) AS pause_requested
	FROM run_attempts a JOIN r ON a.run_id = r.id AND a.attempt_number = r.attempt
	WHERE a.outcome IS NULL AND r.state = 'running' AND r.ready_generation = $3::bigint AND r.attempt = $4
	FOR NO KEY UPDATE OF a
)
SELECT r.state, r.ready_generation, r.attempt, r.max_attempts, COALESCE((SELECT a.pause_requested FROM a), false)
FROM r`

// workflowCallSavedSQL reads what the claim of the call saved, the rows of the journal the end asks about and,
// when $4 asks for it, the number of rows of the journal. It is a statement of its own, after the locks: its
// snapshot holds every save that committed before the end took the attempt, and a wait that resolved while the
// end waited for the run (specs/workflowcall, rule 3). The count is part of it so that the end of a completed call
// costs no round trip of its own for it (BenchmarkWorkflowCallEnd).
const workflowCallSavedSQL = `
SELECT h.saved, h.last_saved, h.journal_rows, s.step_key, s.state, s.next_try_at
FROM (
	SELECT EXISTS (SELECT 1 FROM workflow_run_steps s WHERE s.run_id = $1::uuid AND s.saved_claim = $2::bigint) AS saved,
		COALESCE((SELECT max(p.attempt_number) FROM run_attempts p WHERE p.run_id = $1::uuid AND p.saved_steps), 0)
			AS last_saved,
		CASE WHEN $4::boolean THEN (SELECT count(*) FROM workflow_run_steps c WHERE c.run_id = $1::uuid) ELSE 0 END
			AS journal_rows
) h
LEFT JOIN workflow_run_steps s ON s.run_id = $1::uuid AND s.step_key = ANY($3::uuid[])`

// EndWorkflowCall ends one call of a run of the scope: it locks the run, reads its state, and makes the move
// decide returns, all in one transaction. decide may run more than once, and must have no other effect.
func (q *Queries) EndWorkflowCall(ctx context.Context, scope ProjectScope, end WorkflowCallEnd, decide func(WorkflowCallState) WorkflowCallMove) (WorkflowCallMove, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EndWorkflowCall")
	defer span.End()

	bound, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowCallMove{}, fmt.Errorf("end workflow call: %w", err)
	}
	ctx = WithRunClaim(ctx, end.RunID, end.Claim)
	var move WorkflowCallMove
	err = bound.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		var err error
		move, err = tx.endWorkflowCallInTx(ctx, scope, projectID, end, decide)
		return err
	})
	if err != nil {
		return WorkflowCallMove{}, fmt.Errorf("end workflow call: %w", err)
	}
	return move, nil
}

// endWorkflowCallInTx is the transaction of EndWorkflowCall. A call that no longer holds the run, or a decide that
// moves nothing, moves nothing and still lets the cleanups the end owes go.
func (q *Queries) endWorkflowCallInTx(ctx context.Context, scope ProjectScope, projectID string, end WorkflowCallEnd, decide func(WorkflowCallState) WorkflowCallMove) (WorkflowCallMove, error) {
	state, err := q.lockWorkflowCall(ctx, projectID, end)
	if err != nil {
		return WorkflowCallMove{}, err
	}
	// A call whose claim is gone settles nothing: its reservation stops counting and expires (specs/budgets,
	// WfCallLate).
	if err := q.settleWorkflowCall(ctx, projectID, end, state.Held); err != nil {
		return WorkflowCallMove{}, err
	}
	move := decide(state)
	if move.VersionGone != nil && state.Held {
		// The policy the call read when it started may have changed since: a registration that set move_on after
		// it released no run, as this one was not held yet, so a hold now would last until a person or a later
		// registration lets it go.
		if state.VersionGone, err = q.lockWorkflowVersionGonePolicy(ctx, end.RunID); err != nil {
			return WorkflowCallMove{}, err
		}
		move = decide(state)
	}
	if move.To == "" || !state.Held {
		move.To = ""
		return move, q.releaseCleanupAtCallEnd(ctx, end, state.State)
	}
	if err := takeWorkflowOutput(ctx, q.db, projectID, end, &move); err != nil {
		return WorkflowCallMove{}, err
	}
	if err := q.applyWorkflowVersionGone(ctx, end, &move); err != nil {
		return WorkflowCallMove{}, err
	}
	if err := q.moveWorkflowCall(ctx, scope, end, state, move); err != nil {
		return WorkflowCallMove{}, err
	}
	return move, q.releaseCleanupAtCallEnd(ctx, end, move.To)
}

// takeWorkflowOutput makes the run the owner of the large value its call gives as output, in the transaction of
// the move that writes runs.result_ref (design.md section 8 item 6, specs/bigvalue TakeOnCopy). Only a value the
// run uploaded or already owns, of its own project, is taken. A reference that names anything else ends the run
// failed with no reference, so a run never points at an object a sweep may delete.
func takeWorkflowOutput(ctx context.Context, tx DBTX, projectID string, end WorkflowCallEnd, move *WorkflowCallMove) error {
	if move.ResultRef == nil {
		return nil
	}
	run := RunValueOwner(projectID, end.RunID)
	err := TakeBigValues(ctx, tx, run, []ValueOwner{run}, *move.ResultRef)
	if err == nil {
		return nil
	}
	if !bigValueRefused(err) {
		return fmt.Errorf("take the output of the workflow run: %w", err)
	}
	*move = WorkflowCallMove{
		To: domain.RunStateFailed, Reason: domain.FailureReasonJobError,
		Error: "the output of the call names a value the run cannot use: " + err.Error(),
	}
	return nil
}

// bigValueRefused reports an error of TakeBigValues that is about the reference, not about the database.
func bigValueRefused(err error) bool {
	var unavailable *BigValueUnavailableError
	var integrity *BigValueIntegrityError
	return errors.As(err, &unavailable) || errors.As(err, &integrity) || errors.Is(err, ErrInvalidValueOwner)
}

func (q *Queries) lockWorkflowCall(ctx context.Context, projectID string, end WorkflowCallEnd) (WorkflowCallState, error) {
	var (
		state                WorkflowCallState
		name                 string
		generation           int64
		attempt, maxAttempts int32
	)
	err := q.db.QueryRow(ctx, workflowCallLockSQL, end.RunID, projectID, end.Claim, end.Attempt).Scan(&name, &generation,
		&attempt, &maxAttempts, &state.PauseRequested)
	if errors.Is(err, pgx.ErrNoRows) {
		return WorkflowCallState{}, ErrRunNotFound
	}
	if err != nil {
		return WorkflowCallState{}, err
	}
	state.State = domain.RunStateName(name)
	state.Attempt, state.MaxAttempts = int(attempt), int(maxAttempts)
	state.Held = state.State == domain.RunStateRunning && generation == end.Claim && state.Attempt == end.Attempt
	state.Steps = make(map[uuid.UUID]JournalStepState, len(end.Steps))
	steps := end.Steps
	if steps == nil {
		steps = []uuid.UUID{}
	}
	// The journal is counted only for a call that still holds the run: no save of the call can add a row now.
	rows, err := q.db.Query(ctx, workflowCallSavedSQL, end.RunID, end.Claim, steps, end.CountRows && state.Held)
	if err != nil {
		return WorkflowCallState{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			lastSaved   int32
			journalRows int64
			key         *uuid.UUID
			stepState   *string
			nextTry     *time.Time
		)
		if err := rows.Scan(&state.Saved, &lastSaved, &journalRows, &key, &stepState, &nextTry); err != nil {
			return WorkflowCallState{}, err
		}
		state.LastSavedAttempt, state.Rows = int(lastSaved), int(journalRows)
		if key != nil && stepState != nil {
			state.Steps[*key] = JournalStepState{State: *stepState, NextTry: nextTry}
		}
	}
	return state, rows.Err()
}

func (q *Queries) moveWorkflowCall(ctx context.Context, scope ProjectScope, end WorkflowCallEnd, state WorkflowCallState, move WorkflowCallMove) error {
	fields := map[string]any{}
	if move.NextAttempt {
		fields[fieldAttempt] = state.Attempt + 1
	}
	switch {
	case move.DueAt != nil:
		fields[fieldNextRetryAt] = *move.DueAt
	case move.DueIn > 0:
		fields[fieldNextRetryAt] = move.DueIn
	}
	if move.Result != nil {
		fields[fieldResult] = move.Result
	}
	if move.ResultRef != nil {
		fields[fieldResultRef] = move.ResultRef
	}
	if move.Error != "" {
		fields[fieldError] = storableText(move.Error)
	}
	if move.Reason != domain.FailureReasonNone {
		fields[fieldFailureReason] = move.Reason
	}
	if move.Declared != nil {
		fields[fieldDeclaredError] = move.Declared
	}
	within, err := bindRunTenant(ctx, scope)
	if err != nil {
		return err
	}
	return q.updateRunStatusForAttempt(ctx, end.RunID, state.State, move.To, fields, end.Attempt, within)
}

// workflowRetryPolicySQL reads the retry policy of the version a workflow run runs on.
const workflowRetryPolicySQL = `
SELECT v.retry::text FROM runs r JOIN workflow_versions v ON v.id = r.version_id
WHERE r.id = $1::uuid AND r.kind = 'workflow'`

// GetWorkflowRetryPolicy returns the retry policy of the workflow version of a run, or nil for the default. It is
// read by the save of a failed try, for the run its claim names.
func (q *Queries) GetWorkflowRetryPolicy(ctx context.Context, runID string) (json.RawMessage, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowRetryPolicy")
	defer span.End()
	ctx = PlatformContext(ctx, PlatformExecutor)

	var retry *string
	err := q.db.QueryRow(ctx, workflowRetryPolicySQL, runID).Scan(&retry)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow retry policy: %w", err)
	}
	if retry == nil {
		return nil, nil
	}
	return json.RawMessage(*retry), nil
}

// storableText is text a text column can hold: a NUL byte or a byte that is no UTF-8 is dropped. The error of a
// call quotes what the endpoint answered, which may hold either; Postgres refuses both, and the end of the call
// would fail on every try, so the run would be called again for ever and never reach its dead letter.
func storableText(text string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(text, ""), "\x00", "")
}
