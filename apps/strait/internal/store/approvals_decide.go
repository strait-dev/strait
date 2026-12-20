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

// ApprovalRolePrefix starts an approver entry that names a project role instead
// of one person.
const ApprovalRolePrefix = "role:"

// ApprovalAnyAdmin is the approver entry of every person whose role holds all
// permissions.
const ApprovalAnyAdmin = "any:admin"

// ApprovalVoter is the person, key or machine that answers an approval.
type ApprovalVoter struct {
	// ActorID is the id a decision is stored under.
	ActorID string
	// Keys are the approver entries the actor matches beside those of its project
	// roles, which the statements read themselves.
	Keys []string
	// Permission is what the role of a person must grant for an answer. It is
	// empty for an actor that is no person: its scopes came with the request.
	Permission string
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
	// Permissions are those the role of the voter grants now, nil for none.
	Permissions []string
	// Involved says the voter is an admin, asked for the approval, is the person
	// the run acts for, or answered it.
	Involved bool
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

// approverIsOrgManager says the person $2 is an owner or admin of the
// organization of the project $1. Such a person answers approvals as every admin
// of the project does, whatever project role they also hold: the higher of the
// two wins. It counts only for approvals: everywhere else an organization role
// opens no project. Another organization's managers do not match, because the
// organization is the project's own.
const approverIsOrgManager = `EXISTS (SELECT 1 FROM projects p JOIN org_members o ON o.org_id = p.org_id
		WHERE p.id = $1 AND p.deleted_at IS NULL AND o.user_id = $2
		  AND o.role IN ('` + string(domain.OrgRoleOwner) + `', '` + string(domain.OrgRoleAdmin) + `'))`

// approvalVoterCTE is what the statements know about the voter: $1 is the project,
// $2 the actor, $3 the keys the caller worked out and $4 the permission a person
// needs. It is read with the rows it decides about, so it is as new as they are.
var approvalVoterCTE = memberRoleTreeCTE + `,
	granted AS MATERIALIZED (
		SELECT CASE WHEN $4::text IS NOT NULL AND ` + approverIsOrgManager + `
		            THEN ARRAY['` + domain.PermissionAll + `']
		            ELSE ARRAY(SELECT DISTINCT p FROM role_tree, unnest(permissions) AS p ORDER BY p) END AS permissions
	),
	voter AS MATERIALIZED (
		SELECT g.permissions, '` + domain.PermissionAll + `' = ANY(g.permissions) AS is_admin,
		       $4::text IS NULL OR g.permissions && ARRAY[$4::text, '` + domain.PermissionAll + `'] AS allowed,
		       $3::text[] || ARRAY(
		           SELECT '` + ApprovalRolePrefix + `' || m.role_id::text FROM project_member_roles m
		           WHERE m.project_id = $1 AND m.user_id = $2)
		       || CASE WHEN $4::text IS NOT NULL AND '` + domain.PermissionAll + `' = ANY(g.permissions)
		               THEN ARRAY['` + ApprovalAnyAdmin + `'] ELSE '{}' END AS keys
		FROM granted g
	)`

const (
	// approvalDeciders are the entries that may answer the approval a now: its
	// approvers, and after the escalation its escalation list.
	approvalDeciders = `(a.approvers || CASE WHEN a.escalated_at IS NULL THEN '{}' ELSE a.escalate_to END)`
	// approvalRouteNames are the entries the route r names now. An approval keeps
	// the approvers it started with, but a person removed from its route cannot
	// decide from that moment.
	approvalRouteNames = `(r.approvers || r.escalate_to)`

	// approvalRouteLeftNobody says no one can be both a decider of the approval a
	// and named by its route r: the route was edited until nobody was left. A
	// member counts by id and by role, because the two lists may name one person
	// in different ways.
	approvalRouteLeftNobody = `(NOT ` + approvalDeciders + ` && ` + approvalRouteNames + ` AND NOT EXISTS (
		SELECT 1 FROM project_member_roles m, LATERAL (SELECT ARRAY[m.user_id, '` + ApprovalRolePrefix + `' || m.role_id::text] AS names) AS k
		WHERE m.project_id = a.project_id AND k.names && ` + approvalDeciders + ` AND k.names && ` + approvalRouteNames + `))`

	// approvalStepLeftNobody says that everybody the approval a, which has no route, names has left the project:
	// nobody is a member of it by id or by role, or a manager of its organization. A key or a machine is no
	// member and cannot leave, so one that is named always counts.
	approvalStepLeftNobody = `(NOT EXISTS (
		SELECT 1 FROM project_member_roles m
		WHERE m.project_id = a.project_id AND ARRAY[m.user_id, '` + ApprovalRolePrefix + `' || m.role_id::text] && ` + approvalDeciders + `)
		AND NOT EXISTS (
		SELECT 1 FROM projects p JOIN org_members o ON o.org_id = p.org_id
		WHERE p.id = a.project_id AND o.user_id = ANY(` + approvalDeciders + `)
		  AND o.role IN ('` + string(domain.OrgRoleOwner) + `', '` + string(domain.OrgRoleAdmin) + `'))
		AND NOT EXISTS (
		SELECT 1 FROM unnest(` + approvalDeciders + `) AS entry WHERE entry LIKE 'apikey:%' OR entry LIKE 'oidc:%'))`

	// approvalVoterIsEligible says the voter may answer the approval a. When its
	// route, or its own list, left nobody who can, the admins of the project may.
	approvalVoterIsEligible = `((SELECT allowed FROM voter) AND CASE WHEN a.route_id IS NULL
		THEN ` + approvalDeciders + ` && (SELECT keys FROM voter)
			OR '` + ApprovalAnyAdmin + `' = ANY((SELECT keys FROM voter)::text[]) AND ` + approvalStepLeftNobody + `
		ELSE EXISTS (SELECT 1 FROM approval_routes r WHERE r.id = a.route_id AND r.project_id = a.project_id AND (
			` + approvalDeciders + ` && (SELECT keys FROM voter) AND ` + approvalRouteNames + ` && (SELECT keys FROM voter)
			OR '` + ApprovalAnyAdmin + `' = ANY((SELECT keys FROM voter)::text[]) AND ` + approvalRouteLeftNobody + `))
		END)`

	// approvalVoterMayApprove says the voter $2 did not ask for the approval a and is not the person its run acts
	// for, or the project allows that now.
	approvalVoterMayApprove = `(a.requested_by IS DISTINCT FROM $2 AND a.on_behalf_of IS DISTINCT FROM $2
		OR EXISTS (SELECT 1 FROM approval_settings s WHERE s.project_id = a.project_id AND s.allow_self_approval))`

	// approvalLapsed says the time to answer has passed, by the clock and not by
	// the timer, which may be late.
	approvalLapsed = `(a.expires_at IS NOT NULL AND a.expires_at <= clock_timestamp())`
)

// args are the parameters of approvalVoterCTE. A statement adds its own.
func (v ApprovalVoter) args(projectID string) sqlArgs {
	return sqlArgs{projectID, v.ActorID, textArray(v.Keys), nilIfEmptyString(v.Permission)}
}

// approvalIsInvolved says the voter has to do with the approval a beyond being
// asked: see ApprovalCase.Involved.
const approvalIsInvolved = `COALESCE((SELECT is_admin FROM voter) OR a.requested_by = $2 OR a.on_behalf_of = $2 OR d.decided_by = $2, FALSE)`

var approvalCaseSelect = `
	SELECT (SELECT permissions FROM voter), ` + approvalIsInvolved + `, ` + approvalVoterIsEligible + `, ` + approvalLapsed + `,
	       COALESCE(s.allow_self_approval, FALSE), COALESCE(s.reason_codes, '{}'),
	       COALESCE(d.id::text, ''), COALESCE(d.decided_by, ''), COALESCE(d.decided_by_type, ''), COALESCE(d.decision, ''),
	       COALESCE(d.reason_code, ''), COALESCE(d.note, ''), COALESCE(d.channel, ''), COALESCE(d.idempotency_key, ''),
	       COALESCE(d.created_at, a.requested_at), ` + approvalColumns + `
	FROM approvals a
	LEFT JOIN approval_settings s ON s.project_id = a.project_id
	LEFT JOIN approval_decisions d ON d.project_id = a.project_id AND d.approval_id = a.id
	WHERE a.project_id = $1 AND ` + liveProject("$1")

func scanApprovalCase(row pgx.CollectableRow) (ApprovalCase, error) {
	var c ApprovalCase
	var d ApprovalDecision
	if err := row.Scan(append([]any{
		&c.Permissions, &c.Involved, &c.Eligible, &c.Lapsed, &c.AllowSelfApproval, &c.ReasonCodes,
		&d.ID, &d.ActorID, &d.ActorType, &d.Decision, &d.ReasonCode, &d.Note, &d.Channel, &d.IdempotencyKey, &d.CreatedAt,
	}, approvalTargets(&c.Approval)...)...); err != nil {
		return ApprovalCase{}, err
	}
	if len(c.Permissions) == 0 {
		c.Permissions = nil
	}
	if d.ID != "" {
		d.ApprovalID = c.Approval.ID
		c.Decision = &d
	}
	return c, nil
}

func (q *Queries) readApprovalCases(ctx context.Context, what, where string, args sqlArgs) ([]ApprovalCase, error) {
	rows, err := q.db.Query(ctx, `WITH RECURSIVE `+approvalVoterCTE+approvalCaseSelect+where, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	cases, err := pgx.CollectRows(rows, scanApprovalCase)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return cases, nil
}

// GetApprovalCase reads one approval and what the voter may do about it, in one
// statement. It returns ErrApprovalMissing when the scope does not hold the
// approval.
func (q *Queries) GetApprovalCase(ctx context.Context, scope TenantScope, approvalID string, voter ApprovalVoter) (*ApprovalCase, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetApprovalCase")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get approval: %w", err)
	}
	args := voter.args(projectID)
	where := " AND a.id = " + args.add(approvalID) + inEnvironment(&args, "a.environment_id", environmentID)
	cases, err := q.readApprovalCases(ctx, "get approval", where, args)
	if err != nil {
		return nil, err
	}
	if len(cases) == 0 {
		return nil, ErrApprovalMissing
	}
	return &cases[0], nil
}

// GetApproverPermissionsScoped returns what a person may do about the approvals
// of a project: what their role grants, every permission for an owner or admin of
// the project's organization, whatever their role, and nil for nobody. It
// agrees with what the statements that read an approval decide.
func (q *Queries) GetApproverPermissionsScoped(ctx context.Context, scope ProjectScope, userID string) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetApproverPermissions")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get approver permissions: %w", err)
	}
	var permissions []string
	err = q.db.QueryRow(ctx, `
		WITH RECURSIVE `+approvalVoterCTE+`
		SELECT permissions FROM granted`, projectID, userID, textArray(nil), "").Scan(&permissions)
	if err != nil {
		return nil, fmt.Errorf("get approver permissions: %w", err)
	}
	if len(permissions) == 0 {
		return nil, nil
	}
	return permissions, nil
}

// HoldApprovalRights keeps the role of the person, their place in the project's
// organization, the route and the project's approval settings from changing until the transaction ends. What the
// next statements read about the right to decide is then true when the decision
// commits: a removal either committed before, and they see it, or waits for the
// decision. It takes these locks after those of the run, and in the order a
// removal from the organization deletes them (project roles, then the member), so
// a removal holds nothing that a decision waits for with them.
func (q *Queries) HoldApprovalRights(ctx context.Context, scope TenantScope, userID, routeID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.HoldApprovalRights")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("hold approval rights: %w", err)
	}
	return Defer(ctx, q.db, Deferred{
		SQL: `
		WITH member AS MATERIALIZED (
			SELECT 1 FROM project_member_roles WHERE project_id = $1 AND user_id = $2 FOR SHARE
		),
		route AS MATERIALIZED (
			SELECT 1 FROM approval_routes WHERE project_id = $1 AND id = $3::uuid FOR SHARE
		),
		org AS MATERIALIZED (
			SELECT 1 FROM org_members o JOIN projects p ON p.org_id = o.org_id
			WHERE p.id = $1 AND o.user_id = $2 FOR SHARE OF o
		),
		settings AS MATERIALIZED (
			SELECT 1 FROM approval_settings WHERE project_id = $1 FOR SHARE
		)
		SELECT (SELECT count(*) FROM member), (SELECT count(*) FROM route), (SELECT count(*) FROM org),
		       (SELECT count(*) FROM settings)`,
		Args:   []any{projectID, userID, nilIfEmptyString(routeID)},
		Failed: func(err error) error { return fmt.Errorf("hold approval rights: %w", err) },
	})
}

// DecideApproval stores the voter's answer, moves the approval to state and
// announces it, all in one statement. It reports false, and changes nothing, when
// the approval no longer waits, its time has passed, or the voter is not one of
// its approvers, has lost the permission, or would approve what they asked for.
func (q *Queries) DecideApproval(
	ctx context.Context, scope TenantScope, voter ApprovalVoter, state string, d ApprovalDecision,
) (*Approval, *ApprovalDecision, bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DecideApproval")
	defer span.End()

	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, nil, false, fmt.Errorf("decide approval: %w", err)
	}
	args := append(voter.args(projectID), d.ApprovalID, state, d.ReasonCode,
		d.ActorType, d.Decision, d.Note, d.Channel, d.IdempotencyKey)
	query := `
		WITH RECURSIVE ` + approvalVoterCTE + `,
		changed AS (
			UPDATE approvals a SET state = $6, reason_code = $7, decided_at = clock_timestamp()
			WHERE a.id = $5 AND a.project_id = $1` + inEnvironment(&args, "a.environment_id", environmentID) + `
			  AND a.state = 'pending' AND NOT ` + approvalLapsed + ` AND ` + approvalVoterIsEligible + `
			  AND ($6 <> 'approved' OR ` + approvalVoterMayApprove + `) AND ` + liveProject("$1") + `
			RETURNING a.*
		),
		decision AS (
			INSERT INTO approval_decisions (project_id, environment_id, approval_id, decided_by, decided_by_type, decision,
				reason_code, note, channel, idempotency_key, created_at)
			SELECT a.project_id, a.environment_id, a.id, $2, $8, $9, $7, $10, $11, $12, a.decided_at FROM changed a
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

// ApprovalFilter picks the approvals ListApprovals returns.
type ApprovalFilter struct {
	// State is one state, or empty for every one.
	State string
	// Waiting keeps those the voter can answer now.
	Waiting bool
	// StepsOnly leaves out the approvals of held actions, which take a person.
	StepsOnly bool
	// All is for a voter who may see every approval of the project. Others see
	// those they may answer and those they are involved in.
	All bool
	// Before is the id the last page ended with, or empty.
	Before string
	Limit  int
}

// ListApprovals returns the approvals the voter may see, newest first.
func (q *Queries) ListApprovals(ctx context.Context, scope TenantScope, voter ApprovalVoter, f ApprovalFilter) ([]ApprovalCase, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListApprovals")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list approvals: %w", err)
	}
	args := voter.args(projectID)
	where := inEnvironment(&args, "a.environment_id", environmentID)
	switch {
	case f.Waiting:
		where += ` AND a.state = 'pending' AND NOT ` + approvalLapsed + ` AND ` + approvalVoterIsEligible
	case !f.All:
		where += ` AND (` + approvalIsInvolved + ` OR ` + approvalVoterIsEligible + `)`
	}
	if f.State == "pending" {
		// Written out, so that the index of the pending ones serves every plan.
		where += ` AND a.state = 'pending'`
	} else if f.State != "" {
		where += ` AND a.state = ` + args.add(f.State)
	}
	if f.StepsOnly {
		where += ` AND a.action_id IS NULL`
	}
	if f.Before != "" {
		where += ` AND a.id < ` + args.add(f.Before)
	}
	where += ` ORDER BY a.id DESC LIMIT ` + args.add(f.Limit)
	return q.readApprovalCases(ctx, "list approvals", where, args)
}
