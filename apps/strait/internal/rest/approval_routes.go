package rest

import (
	"context"
	"slices"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/store"
)

// Changing who decides takes the permission that manages roles and not the one
// that decides: with that one an approver could name themselves for anything, or
// allow themselves to approve what they asked for.

const (
	resourceApprovalRoute    = "approval_route"
	resourceApprovalSettings = "approval_settings"
)

// approvalConfigScope is the scope of the routes and settings. They belong to the
// whole project, so a key bound to one environment is refused.
func (s *Server) approvalConfigScope(ctx context.Context) (store.ProjectScope, error) {
	if s.approvals == nil {
		return store.ProjectScope{}, huma.Error503ServiceUnavailable("approvals are not available")
	}
	if environmentIDFromContext(ctx) != "" {
		return store.ProjectScope{}, huma.Error403Forbidden(
			"approval routes and settings are project-wide; use a key that is not bound to an environment")
	}
	return requestProjectScope(projectIDFromContext(ctx))
}

// ApprovalRouteRequest is a route to create, or the whole new state of one.
type ApprovalRouteRequest struct {
	Name              string   `json:"name" validate:"required" maxLength:"200"`
	EnvironmentID     string   `json:"environment_id,omitempty" doc:"Absent for every environment of the project."`
	ToolID            string   `json:"tool_id,omitempty" doc:"Exactly one of tool_id, risk_tier and tag is set."`
	RiskTier          string   `json:"risk_tier,omitempty" enum:"read,write,critical"`
	Tag               string   `json:"tag,omitempty"`
	Priority          int      `json:"priority,omitempty" doc:"The highest wins among routes that match equally well."`
	Approvers         []string `json:"approvers" validate:"required" doc:"User ids, and role:<role id> for everybody with a role."`
	EscalateTo        []string `json:"escalate_to,omitempty"`
	ChannelIDs        []string `json:"channel_ids,omitempty" doc:"Notification channels that are told. None when empty."`
	TimeoutSecs       int      `json:"timeout_secs,omitempty" minimum:"0" maximum:"2592000" doc:"Seven days when absent."`
	TimeoutOutcome    string   `json:"timeout_outcome,omitempty" enum:"reject,escalate" doc:"reject when absent."`
	EscalateAfterSecs int      `json:"escalate_after_secs,omitempty" minimum:"0"`
}

// maxRouteSecs is above every time the module takes, and small enough to count in
// nanoseconds.
const maxRouteSecs = int(approvals.MaxTimeout/time.Second) + 1

func routeTime(secs int) time.Duration {
	return time.Duration(max(-1, min(secs, maxRouteSecs))) * time.Second
}

func (r *ApprovalRouteRequest) route(id string) approvals.Route {
	return approvals.Route{
		ID: id, EnvironmentID: r.EnvironmentID, Name: r.Name, ToolID: r.ToolID, RiskTier: r.RiskTier, Tag: r.Tag, Priority: r.Priority,
		Approvers: r.Approvers, EscalateTo: r.EscalateTo, ChannelIDs: r.ChannelIDs, Timeout: routeTime(r.TimeoutSecs),
		TimeoutOutcome: r.TimeoutOutcome, EscalateAfter: routeTime(r.EscalateAfterSecs),
	}
}

// ApprovalRouteResponse is one approval route.
type ApprovalRouteResponse struct {
	ID                string    `json:"id"`
	Name              string    `json:"name"`
	EnvironmentID     string    `json:"environment_id,omitempty"`
	ToolID            string    `json:"tool_id,omitempty"`
	RiskTier          string    `json:"risk_tier,omitempty" enum:"read,write,critical"`
	Tag               string    `json:"tag,omitempty"`
	Priority          int       `json:"priority"`
	Approvers         []string  `json:"approvers"`
	EscalateTo        []string  `json:"escalate_to,omitempty"`
	ChannelIDs        []string  `json:"channel_ids,omitempty"`
	TimeoutSecs       int       `json:"timeout_secs"`
	TimeoutOutcome    string    `json:"timeout_outcome" enum:"reject,escalate"`
	EscalateAfterSecs int       `json:"escalate_after_secs,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}

func approvalRouteResponse(r *approvals.Route) ApprovalRouteResponse {
	return ApprovalRouteResponse{
		ID: r.ID, Name: r.Name, EnvironmentID: r.EnvironmentID, ToolID: r.ToolID, RiskTier: r.RiskTier, Tag: r.Tag, Priority: r.Priority,
		Approvers: r.Approvers, EscalateTo: r.EscalateTo, ChannelIDs: r.ChannelIDs, TimeoutSecs: int(r.Timeout / time.Second),
		TimeoutOutcome: r.TimeoutOutcome, EscalateAfterSecs: int(r.EscalateAfter / time.Second), CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
	}
}

// ApprovalRouteOutput is one approval route.
type ApprovalRouteOutput struct{ Body *ApprovalRouteResponse }

// ListApprovalRoutesInput is the typed input for listing approval routes.
type ListApprovalRoutesInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

// ListApprovalRoutesOutput is a page of approval routes, oldest first.
type ListApprovalRoutesOutput struct{ Body Page[ApprovalRouteResponse] }

func (s *Server) handleListApprovalRoutes(ctx context.Context, input *ListApprovalRoutesInput) (*ListApprovalRoutesOutput, error) {
	scope, err := s.approvalConfigScope(ctx)
	if err != nil {
		return nil, err
	}
	limit, _, err := parsePaginationFromStrings(input.Limit, "")
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	routes, err := s.approvals.Routes(ctx, scope, limit+1, input.Cursor)
	if err != nil {
		return nil, approvalError(err, "failed to list approval routes")
	}
	page := Page[ApprovalRouteResponse]{HasMore: len(routes) > limit}
	if page.HasMore {
		routes = routes[:limit]
		page.NextCursor = &routes[limit-1].ID
	}
	page.Data = make([]ApprovalRouteResponse, len(routes))
	for i := range routes {
		page.Data[i] = approvalRouteResponse(&routes[i])
	}
	return &ListApprovalRoutesOutput{Body: page}, nil
}

// ApprovalRouteInput names one approval route.
type ApprovalRouteInput struct {
	RouteID string `path:"approval_route_id"`
}

func (s *Server) handleGetApprovalRoute(ctx context.Context, input *ApprovalRouteInput) (*ApprovalRouteOutput, error) {
	scope, err := s.approvalConfigScope(ctx)
	if err != nil {
		return nil, err
	}
	route, err := s.approvals.Route(ctx, scope, input.RouteID)
	if err != nil {
		return nil, approvalError(err, "failed to get approval route")
	}
	body := approvalRouteResponse(route)
	return &ApprovalRouteOutput{Body: &body}, nil
}

// CreateApprovalRouteInput is the typed input for creating an approval route.
type CreateApprovalRouteInput struct{ Body ApprovalRouteRequest }

func (s *Server) handleCreateApprovalRoute(ctx context.Context, input *CreateApprovalRouteInput) (*ApprovalRouteOutput, error) {
	return s.saveApprovalRoute(ctx, domain.AuditActionApprovalRouteCreated, input.Body.route(""))
}

// ReplaceApprovalRouteInput is the typed input for replacing an approval route.
// UpdateApprovalRouteRequest changes the fields of a route that it names.
type UpdateApprovalRouteRequest struct {
	Name              *string   `json:"name,omitempty" patch:"set" validate:"omitempty,min=1" maxLength:"200"`
	EnvironmentID     *string   `json:"environment_id,omitempty" doc:"null for every environment of the project."`
	ToolID            *string   `json:"tool_id,omitempty" doc:"Exactly one of tool_id, risk_tier and tag is set. null the one that is replaced."`
	RiskTier          *string   `json:"risk_tier,omitempty" enum:"read,write,critical"`
	Tag               *string   `json:"tag,omitempty"`
	Priority          *int      `json:"priority,omitempty" doc:"The highest wins among routes that match equally well."`
	Approvers         *[]string `json:"approvers,omitempty" patch:"set" validate:"omitempty,min=1" doc:"User ids, and role:<role id> for everybody with a role."`
	EscalateTo        *[]string `json:"escalate_to,omitempty"`
	ChannelIDs        *[]string `json:"channel_ids,omitempty" doc:"Notification channels that are told. None when empty."`
	TimeoutSecs       *int      `json:"timeout_secs,omitempty" minimum:"0" maximum:"2592000" doc:"Seven days when null."`
	TimeoutOutcome    *string   `json:"timeout_outcome,omitempty" enum:"reject,escalate" doc:"reject when null."`
	EscalateAfterSecs *int      `json:"escalate_after_secs,omitempty" minimum:"0"`
}

func (r *UpdateApprovalRouteRequest) over(route *approvals.Route) approvals.Route {
	next := *route
	setTo(&next.Name, r.Name)
	setTo(&next.EnvironmentID, r.EnvironmentID)
	setTo(&next.ToolID, r.ToolID)
	setTo(&next.RiskTier, r.RiskTier)
	setTo(&next.Tag, r.Tag)
	setTo(&next.Priority, r.Priority)
	setTo(&next.Approvers, r.Approvers)
	setTo(&next.EscalateTo, r.EscalateTo)
	setTo(&next.ChannelIDs, r.ChannelIDs)
	setTo(&next.TimeoutOutcome, r.TimeoutOutcome)
	if r.TimeoutSecs != nil {
		next.Timeout = routeTime(*r.TimeoutSecs)
	}
	if r.EscalateAfterSecs != nil {
		next.EscalateAfter = routeTime(*r.EscalateAfterSecs)
	}
	return next
}

type UpdateApprovalRouteInput struct {
	RouteID string `path:"approval_route_id"`
	Body    UpdateApprovalRouteRequest
}

func (s *Server) handleUpdateApprovalRoute(ctx context.Context, input *UpdateApprovalRouteInput) (*ApprovalRouteOutput, error) {
	scope, err := s.approvalConfigScope(ctx)
	if err != nil {
		return nil, err
	}
	route, err := s.approvals.Route(ctx, scope, input.RouteID)
	if err != nil {
		return nil, approvalError(err, "failed to get approval route")
	}
	return s.saveApprovalRoute(ctx, domain.AuditActionApprovalRouteUpdated, input.Body.over(route))
}

func (s *Server) saveApprovalRoute(ctx context.Context, action string, route approvals.Route) (*ApprovalRouteOutput, error) {
	scope, err := s.approvalConfigScope(ctx)
	if err != nil {
		return nil, err
	}
	saved, err := s.approvals.SaveRoute(ctx, scope, route)
	if err != nil {
		return nil, approvalError(err, "failed to save approval route")
	}
	body := approvalRouteResponse(saved)
	s.emitAuditEvent(ctx, action, resourceApprovalRoute, saved.ID, map[string]any{
		fieldName: body.Name, "tool_id": body.ToolID, "risk_tier": body.RiskTier, "tag": body.Tag, fieldEnvironmentID: body.EnvironmentID,
		"approvers": body.Approvers, "escalate_to": body.EscalateTo, "timeout_secs": body.TimeoutSecs, "timeout_outcome": body.TimeoutOutcome,
		"escalate_after_secs": body.EscalateAfterSecs,
	})
	return &ApprovalRouteOutput{Body: &body}, nil
}

func (s *Server) handleArchiveApprovalRoute(ctx context.Context, input *ApprovalRouteInput) (*struct{}, error) {
	scope, err := s.approvalConfigScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.approvals.ArchiveRoute(ctx, scope, input.RouteID); err != nil {
		return nil, approvalError(err, "failed to archive approval route")
	}
	s.emitAuditEvent(ctx, domain.AuditActionApprovalRouteArchived, resourceApprovalRoute, input.RouteID, nil)
	return noBody[struct{}]()
}

// ApprovalSettingsBody are the choices a project makes about its approvals.
type ApprovalSettingsBody struct {
	AllowSelfApproval bool     `json:"allow_self_approval" doc:"Lets a person approve what they asked for, or what a run does for them."`
	ReasonCodes       []string `json:"reason_codes" doc:"Codes of the project, beside the built-in ones. They fit both verdicts."`
}

// UpdateApprovalSettingsRequest changes the settings it names.
type UpdateApprovalSettingsRequest struct {
	AllowSelfApproval *bool     `json:"allow_self_approval,omitempty" doc:"Lets a person approve what they asked for, or what a run does for them."`
	ReasonCodes       *[]string `json:"reason_codes,omitempty" doc:"Replaces the codes of the project, beside the built-in ones. They fit both verdicts."`
}

// ApprovalSettingsInput is the typed input for changing the approval settings.
type ApprovalSettingsInput struct{ Body UpdateApprovalSettingsRequest }

// ApprovalSettingsOutput is the typed output of the approval settings.
type ApprovalSettingsOutput struct{ Body *ApprovalSettingsBody }

func approvalSettingsOutput(settings approvals.Settings) *ApprovalSettingsOutput {
	body := ApprovalSettingsBody{AllowSelfApproval: settings.AllowSelfApproval, ReasonCodes: settings.ReasonCodes}
	if body.ReasonCodes == nil {
		body.ReasonCodes = []string{}
	}
	return &ApprovalSettingsOutput{Body: &body}
}

func (s *Server) handleGetApprovalSettings(ctx context.Context, _ *struct{}) (*ApprovalSettingsOutput, error) {
	scope, err := s.approvalConfigScope(ctx)
	if err != nil {
		return nil, err
	}
	settings, err := s.approvals.Settings(ctx, scope)
	if err != nil {
		return nil, internalError("failed to get approval settings", err)
	}
	return approvalSettingsOutput(settings), nil
}

func (s *Server) handleUpdateApprovalSettings(ctx context.Context, input *ApprovalSettingsInput) (*ApprovalSettingsOutput, error) {
	scope, err := s.approvalConfigScope(ctx)
	if err != nil {
		return nil, err
	}
	before, err := s.approvals.Settings(ctx, scope)
	if err != nil {
		return nil, internalError("failed to get approval settings", err)
	}
	after := approvals.Settings{
		AllowSelfApproval: lo.FromPtrOr(input.Body.AllowSelfApproval, before.AllowSelfApproval),
		ReasonCodes:       lo.FromPtrOr(input.Body.ReasonCodes, before.ReasonCodes),
	}
	if err := s.approvals.SaveSettings(ctx, scope, after); err != nil {
		return nil, approvalError(err, "failed to save approval settings")
	}
	changed := []string{}
	if before.AllowSelfApproval != after.AllowSelfApproval {
		changed = append(changed, "allow_self_approval")
	}
	if !slices.Equal(before.ReasonCodes, after.ReasonCodes) {
		changed = append(changed, "reason_codes")
	}
	s.emitAuditEvent(ctx, domain.AuditActionApprovalSettingsReplaced, resourceApprovalSettings, scope.ProjectID(), map[string]any{
		fieldChangedFields: changed, "allow_self_approval": after.AllowSelfApproval, "reason_codes": after.ReasonCodes,
	})
	return approvalSettingsOutput(after), nil
}
