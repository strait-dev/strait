package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// ApprovalRolePrefix starts an approver entry that names a project role instead
// of one person.
const ApprovalRolePrefix = "role:"

// ApprovalVoter is the person, key or machine that answers an approval.
type ApprovalVoter struct {
	// ActorID is the id a decision is stored under.
	ActorID string
	// Keys are the approver entries the actor matches beside those of its project
	// roles, which the statements read themselves.
	Keys []string
}

// ApprovalDecision is the answer stored for an approval.
type ApprovalDecision struct {
	ID             string
	ApprovalID     string
	ActorID        string
	ActorType      string
	Decision       string
	ReasonCode     string
	Note           string
	Channel        string
	IdempotencyKey string
	CreatedAt      time.Time
}

// ApprovalCase is what the rules about one answer need to know.
type ApprovalCase struct {
	Approval Approval
	// Eligible says the voter is one of the approvers now.
	Eligible bool
	// Lapsed says the time to answer has passed, whether or not the timer that
	// ends the approval has fired.
	Lapsed bool
	// Decision is the answer that stands, nil when no person gave one.
	Decision *ApprovalDecision
	// AllowSelfApproval and ReasonCodes are the project's settings.
	AllowSelfApproval bool
	ReasonCodes       []string
}

// approvalVoterCTE is the approver entries of the voter: $1 is the project, $2
// the actor and $3 the keys the caller worked out.
const approvalVoterCTE = `voter AS MATERIALIZED (
		SELECT $3::text[] || ARRAY(
			SELECT '` + ApprovalRolePrefix + `' || m.role_id::text FROM project_member_roles m
			WHERE m.project_id = $1 AND m.user_id = $2) AS keys
	)`

const (
	// approvalListsVoter says the approval a names the voter: from the start for
	// an approver, and after the escalation for the escalation list.
	approvalListsVoter = `(a.approvers && (SELECT keys FROM voter)
		OR a.escalated_at IS NOT NULL AND a.escalate_to && (SELECT keys FROM voter))`
	// approvalRouteListsVoter says the route r still names the voter. An approval
	// keeps the approvers it started with, but a person removed from its route
	// cannot decide from that moment.
	approvalRouteListsVoter = `(r.approvers && (SELECT keys FROM voter) OR r.escalate_to && (SELECT keys FROM voter))`

	approvalVoterIsEligible = `(` + approvalListsVoter + ` AND (a.route_id IS NULL OR EXISTS (
		SELECT 1 FROM approval_routes r WHERE r.id = a.route_id AND r.project_id = a.project_id AND ` + approvalRouteListsVoter + `)))`

	// approvalLapsed says the time to answer has passed, by the clock and not by
	// the timer, which may be late.
	approvalLapsed = `(a.expires_at IS NOT NULL AND a.expires_at <= clock_timestamp())`
)

// GetApprovalCase reads one approval for the voter's answer. It returns
// ErrApprovalMissing when the scope does not hold the approval.
func (q *Queries) GetApprovalCase(ctx context.Context, scope TenantScope, approvalID string, voter ApprovalVoter) (*ApprovalCase, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetApprovalCase")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get approval: %w", err)
	}
	args := sqlArgs{projectID, voter.ActorID, textArray(voter.Keys), approvalID}
	query := `
		WITH ` + approvalVoterCTE + `
		SELECT ` + approvalVoterIsEligible + `, ` + approvalLapsed + `,
		       COALESCE(s.allow_self_approval, FALSE), COALESCE(s.reason_codes, '{}'),
		       COALESCE(d.id::text, ''), COALESCE(d.decided_by, ''), COALESCE(d.decided_by_type, ''), COALESCE(d.decision, ''),
		       COALESCE(d.reason_code, ''), COALESCE(d.note, ''), COALESCE(d.channel, ''), COALESCE(d.idempotency_key, ''),
		       COALESCE(d.created_at, a.requested_at), ` + approvalColumns + `
		FROM approvals a
		LEFT JOIN approval_settings s ON s.project_id = a.project_id
		LEFT JOIN approval_decisions d ON d.project_id = a.project_id AND d.approval_id = a.id
		WHERE a.id = $4 AND a.project_id = $1` + inEnvironment(&args, "a.environment_id", environmentID) + ` AND ` + liveProject("$1")

	var c ApprovalCase
	var d ApprovalDecision
	err = q.db.QueryRow(ctx, query, args...).Scan(append([]any{
		&c.Eligible, &c.Lapsed, &c.AllowSelfApproval, &c.ReasonCodes,
		&d.ID, &d.ActorID, &d.ActorType, &d.Decision, &d.ReasonCode, &d.Note, &d.Channel, &d.IdempotencyKey, &d.CreatedAt,
	}, approvalTargets(&c.Approval)...)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrApprovalMissing
	}
	if err != nil {
		return nil, fmt.Errorf("get approval: %w", err)
	}
	if d.ID != "" {
		d.ApprovalID = c.Approval.ID
		c.Decision = &d
	}
	return &c, nil
}

// HoldApprovalRights keeps the role of the person and the route from changing until
// the transaction ends. What the next statements read about the right to decide
// is then true when the decision commits: a removal either committed before, and
// they see it, or waits for the decision. It takes these locks after those of the
// run, and a removal holds nothing that a decision waits for with them.
func (q *Queries) HoldApprovalRights(ctx context.Context, scope TenantScope, userID, routeID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.HoldApprovalRights")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("hold approval rights: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		WITH member AS MATERIALIZED (
			SELECT 1 FROM project_member_roles WHERE project_id = $1 AND user_id = $2 FOR SHARE
		),
		route AS MATERIALIZED (
			SELECT 1 FROM approval_routes WHERE project_id = $1 AND id = $3::uuid FOR SHARE
		)
		SELECT (SELECT count(*) FROM member), (SELECT count(*) FROM route)`, projectID, userID, nilIfEmptyString(routeID)); err != nil {
		return fmt.Errorf("hold approval rights: %w", err)
	}
	return nil
}

// DecideApproval stores the voter's answer, moves the approval to state and
// announces it, all in one statement. It reports false, and changes nothing, when
// the approval no longer waits, its time has passed, or the voter is not one of
// its approvers.
func (q *Queries) DecideApproval(
	ctx context.Context, scope TenantScope, voter ApprovalVoter, state string, d ApprovalDecision,
) (*Approval, *ApprovalDecision, bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DecideApproval")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, nil, false, fmt.Errorf("decide approval: %w", err)
	}
	args := sqlArgs{
		projectID, voter.ActorID, textArray(voter.Keys), d.ApprovalID, state, d.ReasonCode,
		d.ActorType, d.Decision, d.Note, d.Channel, d.IdempotencyKey,
	}
	query := `
		WITH ` + approvalVoterCTE + `,
		changed AS (
			UPDATE approvals a SET state = $5, reason_code = $6, decided_at = clock_timestamp()
			WHERE a.id = $4 AND a.project_id = $1` + inEnvironment(&args, "a.environment_id", environmentID) + `
			  AND a.state = 'pending' AND NOT ` + approvalLapsed + ` AND ` + approvalVoterIsEligible + ` AND ` + liveProject("$1") + `
			RETURNING a.*
		),
		decision AS (
			INSERT INTO approval_decisions (project_id, environment_id, approval_id, decided_by, decided_by_type, decision,
				reason_code, note, channel, idempotency_key, created_at)
			SELECT a.project_id, a.environment_id, a.id, $2, $7, $8, $6, $9, $10, $11, a.decided_at FROM changed a
			RETURNING id, created_at
		),
		event AS (` + approvalEvents(TopicApprovalStateChanged, "changed") + `)
		SELECT d.id::text, d.created_at, ` + approvalColumns + ` FROM changed a, decision d`

	var a Approval
	err = q.db.QueryRow(ctx, query, args...).Scan(append([]any{&d.ID, &d.CreatedAt}, approvalTargets(&a)...)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, fmt.Errorf("decide approval: %w", err)
	}
	d.ActorID = voter.ActorID
	return &a, &d, true, nil
}

// ListApprovalsForVoter returns the approvals that wait for the voter's answer,
// newest first. before is the id the last page ended with, or empty.
func (q *Queries) ListApprovalsForVoter(ctx context.Context, scope TenantScope, voter ApprovalVoter, limit int, before string) ([]Approval, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListApprovalsForVoter")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list approvals: %w", err)
	}
	args := sqlArgs{projectID, voter.ActorID, textArray(voter.Keys), limit}
	page := inEnvironment(&args, "a.environment_id", environmentID)
	if before != "" {
		page += " AND a.id < " + args.add(before)
	}
	// The routes that name the voter are read once. An archived route still has
	// approvals that wait.
	rows, err := q.db.Query(ctx, `
		WITH `+approvalVoterCTE+`,
		mine AS MATERIALIZED (
			SELECT ARRAY(SELECT r.id FROM approval_routes r WHERE r.project_id = $1 AND `+approvalRouteListsVoter+`) AS routes
		)
		SELECT `+approvalColumns+`
		FROM approvals a
		WHERE a.project_id = $1 AND a.state = 'pending' AND `+approvalListsVoter+`
		  AND (a.route_id IS NULL OR a.route_id = ANY((SELECT routes FROM mine)::uuid[]))
		  AND NOT `+approvalLapsed+` AND `+liveProject("$1")+page+`
		ORDER BY a.id DESC LIMIT $4`, args...)
	if err != nil {
		return nil, fmt.Errorf("list approvals: %w", err)
	}
	listed, err := pgx.CollectRows(rows, scanApproval)
	if err != nil {
		return nil, fmt.Errorf("list approvals: %w", err)
	}
	return listed, nil
}
