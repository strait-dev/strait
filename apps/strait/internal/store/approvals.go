package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The kinds of timer an approval has. The approvals module fires them.
const (
	// TimerApprovalExpiry ends an approval nobody answered. The subject is the
	// approval.
	TimerApprovalExpiry TimerKind = "approval_expiry"
	// TimerApprovalEscalation tells the escalation list of an approval that still
	// waits. The subject is the approval.
	TimerApprovalEscalation TimerKind = "approval_escalation"
)

// ErrApprovalMissing means the scope holds no approval with the id.
var ErrApprovalMissing = errors.New("approval not found")

// Approval is one request for a person's answer. An id or a text the row does not
// have is empty, and so is a time.
type Approval struct {
	ID            string
	ProjectID     string
	EnvironmentID string
	RunID         string
	// ActionID and StepRunID name what waits. Exactly one is set.
	ActionID  string
	StepRunID string
	RouteID   string
	State     string
	Approvers []string
	// EscalateTo may decide once EscalatedAt is set.
	EscalateTo []string
	// ChannelIDs are the channels that are told: nil for every channel of the
	// environment, empty for none.
	ChannelIDs []string
	// TimeoutOutcome is what the expiry does: reject or approve.
	TimeoutOutcome string
	ExpiresAt      *time.Time
	EscalateAt     *time.Time
	EscalatedAt    *time.Time
	RequestedBy    string
	OnBehalfOf     string
	Summary        string
	ReasonCode     string
	RequestedAt    time.Time
	DecidedAt      *time.Time
}

// ApprovalRequest is an approval to create. Its times count from the database's
// clock.
type ApprovalRequest struct {
	EnvironmentID string
	RunID         string
	ActionID      string
	StepRunID     string
	RouteID       string
	Approvers     []string
	EscalateTo    []string
	ChannelIDs    []string
	// ExpireAfter is zero for an approval that waits for as long as it takes.
	ExpireAfter    time.Duration
	TimeoutOutcome string
	EscalateAfter  time.Duration
	RequestedBy    string
	OnBehalfOf     string
	Summary        string
}

// approvalColumns are the columns of Approval, read from the row named a.
const approvalColumns = `a.id::text, a.project_id::text, COALESCE(a.environment_id::text, ''), a.run_id::text,
	COALESCE(a.action_id::text, ''), COALESCE(a.pipeline_step_run_id::text, ''), COALESCE(a.route_id::text, ''), a.state,
	a.approvers, a.escalate_to, a.channel_ids::text[], a.timeout_outcome, a.expires_at,
	a.escalate_at, a.escalated_at, COALESCE(a.requested_by, ''), COALESCE(a.on_behalf_of, ''), a.summary,
	COALESCE(a.reason_code, ''), a.requested_at, a.decided_at`

// approvalTargets are the destinations of approvalColumns.
func approvalTargets(a *Approval) []any {
	return []any{
		&a.ID, &a.ProjectID, &a.EnvironmentID, &a.RunID, &a.ActionID, &a.StepRunID, &a.RouteID, &a.State,
		&a.Approvers, &a.EscalateTo, &a.ChannelIDs, &a.TimeoutOutcome, &a.ExpiresAt, &a.EscalateAt,
		&a.EscalatedAt, &a.RequestedBy, &a.OnBehalfOf, &a.Summary, &a.ReasonCode, &a.RequestedAt, &a.DecidedAt,
	}
}

func scanApproval(row pgx.CollectableRow) (Approval, error) {
	var a Approval
	err := row.Scan(approvalTargets(&a)...)
	return a, err
}

// approvalEvents is the CTE body that announces the approvals of the CTE named
// rows. The payload holds ids and states only: the outbox reaches customer sinks.
func approvalEvents(topic, rows string) string {
	// run-kinds: all. It reads the trace of the run that the approval names.
	return `INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, trace_context, payload)
		SELECT a.project_id, a.environment_id, '` + topic + `', 'approval', a.id::text,
		       (SELECT ` + runTraceparentSQL("r") + ` FROM runs r WHERE r.id = a.run_id AND r.project_id = a.project_id),
		       jsonb_strip_nulls(jsonb_build_object(
		           'approval_id', a.id, 'project_id', a.project_id, 'run_id', a.run_id, 'action_id', a.action_id,
		           'step_run_id', a.pipeline_step_run_id, 'state', a.state, 'reason_code', a.reason_code,
		           'expires_at', a.expires_at, 'requested_at', a.requested_at, 'decided_at', a.decided_at))
		FROM ` + rows + ` a`
}

const (
	// TopicApprovalCreated announces an approval that waits for an answer.
	TopicApprovalCreated = "approval.created"
	// TopicApprovalStateChanged announces the one end of an approval.
	TopicApprovalStateChanged = "approval.state_changed"
	// TopicApprovalEscalated announces that the escalation list may now decide.
	TopicApprovalEscalated = "approval.escalated"
)

var createApprovalSQL = `
	WITH created AS (
		INSERT INTO approvals (project_id, environment_id, run_id, action_id, pipeline_step_run_id, route_id, approvers,
			escalate_to, channel_ids, timeout_outcome, expires_at, escalate_at, requested_by, on_behalf_of, summary)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $11,
			now() + NULLIF($10::int, 0) * interval '1 second', now() + NULLIF($12::int, 0) * interval '1 second', $13, $14, $15)
		ON CONFLICT (project_id, run_id, pipeline_step_run_id, action_id) DO NOTHING
		RETURNING *
	),
	armed AS (` + timerInsert(`SELECT t.kind, a.id::text, a.project_id, a.environment_id, t.fire_at
		FROM created a,
		     LATERAL (VALUES ('`+string(TimerApprovalExpiry)+`', a.expires_at), ('`+string(TimerApprovalEscalation)+`', a.escalate_at)) AS t(kind, fire_at)
		WHERE t.fire_at IS NOT NULL`) + `),
	event AS (` + approvalEvents(TopicApprovalCreated, "created") + `)
	SELECT ` + approvalColumns + ` FROM created a`

// CreateApproval writes an approval with its timers and its event. It reports
// false, with the approval that exists, when the action or step already has one.
func (q *Queries) CreateApproval(ctx context.Context, scope ProjectScope, r ApprovalRequest) (approval *Approval, created bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateApproval")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, false, fmt.Errorf("create approval: %w", err)
	}
	rows, err := q.db.Query(ctx, createApprovalSQL, projectID, nilIfEmptyString(r.EnvironmentID), r.RunID,
		nilIfEmptyString(r.ActionID), nilIfEmptyString(r.StepRunID), nilIfEmptyString(r.RouteID), textArray(r.Approvers),
		textArray(r.EscalateTo), r.ChannelIDs, int64(r.ExpireAfter/time.Second), r.TimeoutOutcome, int64(r.EscalateAfter/time.Second),
		nilIfEmptyString(r.RequestedBy), nilIfEmptyString(r.OnBehalfOf), r.Summary)
	if err != nil {
		return nil, false, fmt.Errorf("create approval: %w", err)
	}
	made, err := pgx.CollectOneRow(rows, scanApproval)
	if err == nil {
		return &made, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, fmt.Errorf("create approval: %w", err)
	}
	rows, err = q.db.Query(ctx, `SELECT `+approvalColumns+` FROM approvals a
		WHERE a.project_id = $1 AND a.run_id = $2 AND a.pipeline_step_run_id IS NOT DISTINCT FROM $3::uuid
		  AND a.action_id IS NOT DISTINCT FROM $4::uuid`,
		projectID, r.RunID, nilIfEmptyString(r.StepRunID), nilIfEmptyString(r.ActionID))
	if err != nil {
		return nil, false, fmt.Errorf("read existing approval: %w", err)
	}
	first, err := pgx.CollectOneRow(rows, scanApproval)
	if err != nil {
		return nil, false, fmt.Errorf("read existing approval: %w", err)
	}
	return &first, false, nil
}

func nilIfEmptyString(v string) any {
	if v == "" {
		return nil
	}
	return v
}

// textArray keeps a nil list from being written as NULL.
func textArray(v []string) []string {
	if v == nil {
		return []string{}
	}
	return v
}

// GetApprovalIDOfStep returns the id of the approval a step of a run asked for, empty when there is none
// in the scope.
func (q *Queries) GetApprovalIDOfStep(ctx context.Context, scope TenantScope, runID, stepRunID string) (string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetApprovalIDOfStep")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return "", fmt.Errorf("approval of step: %w", err)
	}
	args := sqlArgs{projectID, runID, stepRunID}
	query := `SELECT id::text FROM approvals WHERE project_id = $1 AND run_id = $2 AND pipeline_step_run_id = $3` +
		inEnvironment(&args, "environment_id", environmentID)
	var id string
	err = q.db.QueryRow(ctx, query, args...).Scan(&id)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("approval of step: %w", err)
	}
	return id, nil
}

// IsStepApproved reports whether the approval that a step of a run asked for was given.
func (q *Queries) IsStepApproved(ctx context.Context, scope ProjectScope, runID, stepRunID string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.IsStepApproved")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return false, fmt.Errorf("step approved: %w", err)
	}
	var approved bool
	if err := q.db.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM approvals
			WHERE project_id = $1 AND run_id = $2 AND pipeline_step_run_id = $3 AND state = 'approved')`,
		projectID, runID, stepRunID).Scan(&approved); err != nil {
		return false, fmt.Errorf("step approved: %w", err)
	}
	return approved, nil
}

// ApprovalRun is the run an approval belongs to.
type ApprovalRun struct {
	ProjectID string
	RunID     string
}

// RunsOfApprovals returns the runs of the approvals that still wait, each once.
// It locks nothing: the caller locks the runs, then reads the approvals again.
func (q *Queries) RunsOfApprovals(ctx context.Context, system SystemScope, approvalIDs []string) ([]ApprovalRun, error) {
	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("runs of approvals: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT DISTINCT project_id::text, run_id::text FROM approvals
		WHERE id = ANY($1::uuid[]) AND state = 'pending' ORDER BY 2, 1`, approvalIDs)
	if err != nil {
		return nil, fmt.Errorf("runs of approvals: %w", err)
	}
	runs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ApprovalRun])
	if err != nil {
		return nil, fmt.Errorf("runs of approvals: %w", err)
	}
	return runs, nil
}

// LockRunsOfApprovals locks the pipeline runs until the transaction ends, in id
// order as LockPipelineRuns does, and returns those that have not ended.
func (q *Queries) LockRunsOfApprovals(ctx context.Context, runs []ApprovalRun) ([]ApprovalRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockRunsOfApprovals")
	defer span.End()

	projects, ids := make([]string, len(runs)), make([]string, len(runs))
	for i, run := range runs {
		projects[i], ids[i] = run.ProjectID, run.RunID
	}
	rows, err := q.db.Query(ctx, `
		SELECT r.project_id::text, r.id::text, r.state FROM runs r
		WHERE r.kind = 'pipeline' AND r.id = ANY($2::uuid[])
		  AND (r.project_id::text, r.id) IN (SELECT * FROM unnest($1::text[], $2::uuid[]))
		ORDER BY r.id FOR NO KEY UPDATE OF r`, projects, ids)
	if err != nil {
		return nil, fmt.Errorf("lock runs of approvals: %w", err)
	}
	var open []ApprovalRun
	var run ApprovalRun
	var status domain.PipelineRunStatus
	if _, err := pgx.ForEachRow(rows, []any{&run.ProjectID, &run.RunID, &status}, func() error {
		if !status.IsTerminal() {
			open = append(open, run)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("lock runs of approvals: %w", err)
	}
	return open, nil
}

// LockPendingApprovals locks those of the approvals that still wait, in id order,
// and returns them with the database's clock.
func (q *Queries) LockPendingApprovals(ctx context.Context, system SystemScope, approvalIDs []string) ([]Approval, time.Time, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockPendingApprovals")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, time.Time{}, fmt.Errorf("lock approvals: %w", err)
	}
	rows, err := q.db.Query(ctx, `SELECT clock_timestamp(), `+approvalColumns+` FROM approvals a
		WHERE a.id = ANY($1::uuid[]) AND a.state = 'pending' ORDER BY a.id FOR UPDATE`, approvalIDs)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("lock approvals: %w", err)
	}
	var now time.Time
	pending, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Approval, error) {
		var a Approval
		err := row.Scan(append([]any{&now}, approvalTargets(&a)...)...)
		return a, err
	})
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("lock approvals: %w", err)
	}
	return pending, now, nil
}

// ApprovalEnd ends one approval without a person.
type ApprovalEnd struct {
	ID         string
	State      string
	ReasonCode string
}

// EndApprovals ends those of the approvals that still wait and announces each. It
// returns the ones it ended.
func (q *Queries) EndApprovals(ctx context.Context, system SystemScope, ends []ApprovalEnd) ([]Approval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EndApprovals")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("end approvals: %w", err)
	}
	ids, states, reasons := make([]string, len(ends)), make([]string, len(ends)), make([]string, len(ends))
	for i, end := range ends {
		ids[i], states[i], reasons[i] = end.ID, end.State, end.ReasonCode
	}
	return q.changeApprovals(ctx, "end approvals", `
		WITH changed AS (
			UPDATE approvals a SET state = e.state, reason_code = e.reason_code, decided_at = clock_timestamp()
			FROM unnest($1::uuid[], $2::text[], $3::text[]) AS e(id, state, reason_code)
			WHERE a.id = e.id AND a.state = 'pending'
			RETURNING a.*
		),
		event AS (`+approvalEvents(TopicApprovalStateChanged, "changed")+`)
		SELECT `+approvalColumns+` FROM changed a ORDER BY a.id`, ids, states, reasons)
}

// CancelApprovalsOfRuns cancels the approvals of the runs that still wait and
// announces each. The caller holds the lock of every run.
func (q *Queries) CancelApprovalsOfRuns(ctx context.Context, scope ProjectScope, runIDs []string, reasonCode string) ([]Approval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelApprovalsOfRuns")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("cancel approvals: %w", err)
	}
	return q.changeApprovals(ctx, "cancel approvals", `
		WITH changed AS (
			UPDATE approvals a SET state = 'canceled', reason_code = $3, decided_at = clock_timestamp()
			WHERE a.project_id = $1 AND a.run_id = ANY($2::uuid[]) AND a.state = 'pending'
			RETURNING a.*
		),
		event AS (`+approvalEvents(TopicApprovalStateChanged, "changed")+`)
		SELECT `+approvalColumns+` FROM changed a ORDER BY a.id`, projectID, runIDs, reasonCode)
}

// CancelApprovalOfStep is CancelApprovalsOfRuns for the approval of one step of a run.
func (q *Queries) CancelApprovalOfStep(ctx context.Context, scope ProjectScope, runID, stepRunID, reasonCode string) ([]Approval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CancelApprovalOfStep")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("cancel approval of step: %w", err)
	}
	return q.changeApprovals(ctx, "cancel approval of step", `
		WITH changed AS (
			UPDATE approvals a SET state = 'canceled', reason_code = $4, decided_at = clock_timestamp()
			WHERE a.project_id = $1 AND a.run_id = $2 AND a.pipeline_step_run_id = $3 AND a.state = 'pending'
			RETURNING a.*
		),
		event AS (`+approvalEvents(TopicApprovalStateChanged, "changed")+`)
		SELECT `+approvalColumns+` FROM changed a`, projectID, runID, stepRunID, reasonCode)
}

// deleteApprovalsOf returns expressions that delete the approvals of deleted runs, with the decisions
// on them, for the statement that deletes the runs. deleted names the expression that returns the
// deleted rows, with project_id and id. They add an index lookup for each run and no statement.
//
// The approvals are locked in id order, as a decision and the timer leader do. No decision can be
// added meanwhile: it needs a run that has not ended. A timer of a deleted approval finds nothing when
// it fires. The audit entries of the decisions stay.
func deleteApprovalsOf(deleted string) string {
	return `gone_approvals AS (
	DELETE FROM approvals a USING (
		SELECT b.id FROM approvals b
		JOIN ` + deleted + ` g ON b.project_id = g.project_id AND b.run_id = g.id
		ORDER BY b.id
		FOR UPDATE OF b
	) l
	WHERE a.id = l.id
	RETURNING a.project_id, a.id
),
gone_decisions AS (
	DELETE FROM approval_decisions x USING gone_approvals a WHERE x.project_id = a.project_id AND x.approval_id = a.id
),
`
}

// EscalateApprovals marks those of the approvals that wait and were not escalated
// yet, and announces each that has somebody to escalate to. It returns the ones it
// marked.
func (q *Queries) EscalateApprovals(ctx context.Context, system SystemScope, approvalIDs []string) ([]Approval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EscalateApprovals")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("escalate approvals: %w", err)
	}
	return q.changeApprovals(ctx, "escalate approvals", `
		WITH changed AS (
			UPDATE approvals a SET escalated_at = clock_timestamp()
			WHERE a.id = ANY($1::uuid[]) AND a.state = 'pending' AND a.escalated_at IS NULL
			RETURNING a.*
		),
		event AS (`+approvalEvents(TopicApprovalEscalated, "changed")+` WHERE cardinality(a.escalate_to) > 0)
		SELECT `+approvalColumns+` FROM changed a ORDER BY a.id`, approvalIDs)
}

func (q *Queries) changeApprovals(ctx context.Context, what, query string, args ...any) ([]Approval, error) {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	changed, err := pgx.CollectRows(rows, scanApproval)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return changed, nil
}

// ApprovalNotice is one message about an approval to the channels of its route.
type ApprovalNotice struct {
	ApprovalID string
	EventType  string
	// Payload is the JSON object a channel renders.
	Payload []byte
	// DedupeKey names the notice. A channel gets each name once.
	DedupeKey string
}

// QueueApprovalNotices writes a delivery for each notice and each enabled channel
// that hears of the approval. The deliveries commit with the caller's
// transaction, and the notification worker sends and retries them. Every notice
// is about an approval of the scope.
func (q *Queries) QueueApprovalNotices(ctx context.Context, scope ProjectScope, notices []ApprovalNotice) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.QueueApprovalNotices")
	defer span.End()

	if len(notices) == 0 {
		return nil
	}
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("queue approval notices: %w", err)
	}
	n := len(notices)
	ids, events, payloads, keys := make([]string, n), make([]string, n), make([]string, n), make([]string, n)
	for i := range notices {
		ids[i], events[i], payloads[i], keys[i] = notices[i].ApprovalID, notices[i].EventType, string(notices[i].Payload), notices[i].DedupeKey
	}
	return Defer(ctx, q.db, Deferred{
		SQL: `
		INSERT INTO notification_deliveries (channel_id, project_id, environment_id, event_type, payload, status, max_attempts,
			next_retry_at, dedupe_key)
		SELECT c.id, a.project_id, c.environment_id, n.event_type, n.payload::jsonb, 'pending', 3, now(), n.dedupe_key || ':' || c.id::text
		FROM unnest($2::uuid[], $3::text[], $4::text[], $5::text[]) AS n(approval_id, event_type, payload, dedupe_key)
		JOIN approvals a ON a.id = n.approval_id AND a.project_id = $1
		JOIN notification_channels c ON c.project_id = $1 AND c.enabled
			AND (c.environment_id IS NULL OR c.environment_id = a.environment_id)
			AND (a.channel_ids IS NULL OR c.id = ANY(a.channel_ids))
		ON CONFLICT (dedupe_key) WHERE dedupe_key IS NOT NULL AND dedupe_key <> '' DO NOTHING`,
		Args: []any{projectID, ids, events, payloads, keys},
		Failed: func(err error) error {
			return fmt.Errorf("queue approval notices: %w", err)
		},
	})
}
