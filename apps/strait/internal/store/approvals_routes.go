package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// ErrApprovalRouteMissing means the project has no live route with the id.
var ErrApprovalRouteMissing = errors.New("approval route not found")

// ApprovalRoute says who answers the approvals of a tool, a risk tier or a tag,
// and how long they have. Exactly one of ToolID, RiskTier and Tag is set.
type ApprovalRoute struct {
	ID string
	// EnvironmentID is empty for a route of every environment.
	EnvironmentID  string
	Name           string
	ToolID         string
	RiskTier       string
	Tag            string
	Priority       int
	Approvers      []string
	EscalateTo     []string
	ChannelIDs     []string
	Timeout        time.Duration
	TimeoutOutcome string
	// EscalateAfter is zero for a route that does not escalate before its timeout.
	EscalateAfter time.Duration
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

const approvalRouteColumns = `id::text, COALESCE(environment_id::text, ''), name, COALESCE(tool_id::text, ''), COALESCE(risk_tier, ''),
	COALESCE(tag, ''), priority, approvers, escalate_to, channel_ids::text[], timeout_secs, timeout_outcome,
	COALESCE(escalate_after_secs, 0), created_at, updated_at`

func scanApprovalRoute(row pgx.CollectableRow) (ApprovalRoute, error) {
	var r ApprovalRoute
	var timeoutSecs, escalateAfterSecs int64
	if err := row.Scan(&r.ID, &r.EnvironmentID, &r.Name, &r.ToolID, &r.RiskTier, &r.Tag, &r.Priority, &r.Approvers, &r.EscalateTo,
		&r.ChannelIDs, &timeoutSecs, &r.TimeoutOutcome, &escalateAfterSecs, &r.CreatedAt, &r.UpdatedAt); err != nil {
		return ApprovalRoute{}, err
	}
	r.Timeout, r.EscalateAfter = time.Duration(timeoutSecs)*time.Second, time.Duration(escalateAfterSecs)*time.Second
	return r, nil
}

// SaveApprovalRoute creates the route when it has no id, and otherwise replaces
// the live route with that id. It returns ErrApprovalRouteMissing when the
// project has none.
func (q *Queries) SaveApprovalRoute(ctx context.Context, scope ProjectScope, r ApprovalRoute) (*ApprovalRoute, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SaveApprovalRoute")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("save approval route: %w", err)
	}
	args := sqlArgs{
		projectID, nilIfEmptyString(r.EnvironmentID), r.Name, nilIfEmptyString(r.ToolID), nilIfEmptyString(r.RiskTier),
		nilIfEmptyString(r.Tag), r.Priority, textArray(r.Approvers), textArray(r.EscalateTo), textArray(r.ChannelIDs),
		int64(r.Timeout / time.Second), r.TimeoutOutcome, int64(r.EscalateAfter / time.Second),
	}
	query := `
		INSERT INTO approval_routes (project_id, environment_id, name, tool_id, risk_tier, tag, priority, approvers, escalate_to,
			channel_ids, timeout_secs, timeout_outcome, escalate_after_secs)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::uuid[], $11, $12, NULLIF($13::int, 0))
		RETURNING ` + approvalRouteColumns
	if r.ID != "" {
		query = `
		UPDATE approval_routes SET environment_id = $2, name = $3, tool_id = $4, risk_tier = $5, tag = $6, priority = $7,
			approvers = $8, escalate_to = $9, channel_ids = $10::uuid[], timeout_secs = $11, timeout_outcome = $12,
			escalate_after_secs = NULLIF($13::int, 0), updated_at = now()
		WHERE project_id = $1 AND archived_at IS NULL AND id = ` + args.add(r.ID) + `
		RETURNING ` + approvalRouteColumns
	}
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("save approval route: %w", err)
	}
	saved, err := pgx.CollectOneRow(rows, scanApprovalRoute)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrApprovalRouteMissing
	}
	if err != nil {
		return nil, fmt.Errorf("save approval route: %w", err)
	}
	return &saved, nil
}

// ArchiveApprovalRoute stops the route from matching new approvals. Those that
// wait on it keep their approvers.
func (q *Queries) ArchiveApprovalRoute(ctx context.Context, scope ProjectScope, routeID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ArchiveApprovalRoute")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("archive approval route: %w", err)
	}
	tag, err := q.db.Exec(ctx, `UPDATE approval_routes SET archived_at = now(), updated_at = now()
		WHERE project_id = $1 AND id = $2 AND archived_at IS NULL`, projectID, routeID)
	if err != nil {
		return fmt.Errorf("archive approval route: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrApprovalRouteMissing
	}
	return nil
}

// GetApprovalRoute returns one live route, or ErrApprovalRouteMissing.
func (q *Queries) GetApprovalRoute(ctx context.Context, scope ProjectScope, routeID string) (*ApprovalRoute, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get approval route: %w", err)
	}
	routes, err := q.readApprovalRoutes(ctx, "get approval route", `SELECT `+approvalRouteColumns+` FROM approval_routes
		WHERE project_id = $1 AND id = $2 AND archived_at IS NULL AND `+liveProject("$1"), projectID, routeID)
	if err != nil {
		return nil, err
	}
	if len(routes) == 0 {
		return nil, ErrApprovalRouteMissing
	}
	return &routes[0], nil
}

// ListApprovalRoutes returns the live routes of the project, oldest first. after
// is the id the last page ended with, or empty.
func (q *Queries) ListApprovalRoutes(ctx context.Context, scope ProjectScope, limit int, after string) ([]ApprovalRoute, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list approval routes: %w", err)
	}
	args := sqlArgs{projectID, limit}
	page := ""
	if after != "" {
		page = " AND id > " + args.add(after)
	}
	return q.readApprovalRoutes(ctx, "list approval routes", `SELECT `+approvalRouteColumns+` FROM approval_routes
		WHERE project_id = $1 AND archived_at IS NULL AND `+liveProject("$1")+page+` ORDER BY id LIMIT $2`, args...)
}

// ApprovalSubject is what the selectors of a route are matched against.
type ApprovalSubject struct {
	EnvironmentID string
	ToolID        string
	RiskTier      string
	Tags          []string
}

// ListMatchingApprovalRoutes returns every live route whose selector matches the
// subject. Which of them wins is the caller's rule.
func (q *Queries) ListMatchingApprovalRoutes(ctx context.Context, scope ProjectScope, s ApprovalSubject) ([]ApprovalRoute, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("match approval routes: %w", err)
	}
	return q.readApprovalRoutes(ctx, "match approval routes", `SELECT `+approvalRouteColumns+` FROM approval_routes
		WHERE project_id = $1 AND archived_at IS NULL
		  AND (environment_id IS NULL OR environment_id = $2::uuid)
		  AND (tool_id = $3::uuid OR risk_tier = $4::text OR tag = ANY($5::text[]))`,
		projectID, nilIfEmptyString(s.EnvironmentID), nilIfEmptyString(s.ToolID), nilIfEmptyString(s.RiskTier), textArray(s.Tags))
}

func (q *Queries) readApprovalRoutes(ctx context.Context, what, query string, args ...any) ([]ApprovalRoute, error) {
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	routes, err := pgx.CollectRows(rows, scanApprovalRoute)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return routes, nil
}

// ApprovalSettings are the choices a project makes about its approvals. The zero
// value is what a project without any has.
type ApprovalSettings struct {
	// AllowSelfApproval lets a person approve what they asked for, or what a run
	// does for them.
	AllowSelfApproval bool
	// ReasonCodes are the project's own codes, beside the built-in ones.
	ReasonCodes []string
}

// GetApprovalSettings returns the settings of the project.
func (q *Queries) GetApprovalSettings(ctx context.Context, scope ProjectScope) (ApprovalSettings, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return ApprovalSettings{}, fmt.Errorf("get approval settings: %w", err)
	}
	var s ApprovalSettings
	err = q.db.QueryRow(ctx, `SELECT allow_self_approval, reason_codes FROM approval_settings WHERE project_id = $1`, projectID).
		Scan(&s.AllowSelfApproval, &s.ReasonCodes)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return ApprovalSettings{}, fmt.Errorf("get approval settings: %w", err)
	}
	return s, nil
}

// SaveApprovalSettings replaces the settings of the project.
func (q *Queries) SaveApprovalSettings(ctx context.Context, scope ProjectScope, s ApprovalSettings) error {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("save approval settings: %w", err)
	}
	if _, err := q.db.Exec(ctx, `
		INSERT INTO approval_settings (project_id, allow_self_approval, reason_codes) VALUES ($1, $2, $3)
		ON CONFLICT (project_id) DO UPDATE SET allow_self_approval = EXCLUDED.allow_self_approval,
			reason_codes = EXCLUDED.reason_codes, updated_at = now()`, projectID, s.AllowSelfApproval, textArray(s.ReasonCodes)); err != nil {
		return fmt.Errorf("save approval settings: %w", err)
	}
	return nil
}
