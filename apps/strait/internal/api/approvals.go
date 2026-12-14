package api

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/store"
)

// ApprovalService is the approvals module as the API uses it.
type ApprovalService interface {
	Get(ctx context.Context, scope store.TenantScope, actor access.Actor, approvalID string) (*approvals.View, error)
	List(ctx context.Context, scope store.TenantScope, actor access.Actor, f approvals.Filter) ([]approvals.View, error)
	OfStep(ctx context.Context, scope store.TenantScope, runID, stepRunID string) (string, error)
	Decide(ctx context.Context, scope store.TenantScope, actor access.Actor, answer approvals.Answer) (*approvals.Decided, error)

	Routes(ctx context.Context, scope store.ProjectScope, limit int, after string) ([]approvals.Route, error)
	Route(ctx context.Context, scope store.ProjectScope, routeID string) (*approvals.Route, error)
	SaveRoute(ctx context.Context, scope store.ProjectScope, r approvals.Route) (*approvals.Route, error)
	ArchiveRoute(ctx context.Context, scope store.ProjectScope, routeID string) error
	Settings(ctx context.Context, scope store.ProjectScope) (approvals.Settings, error)
	SaveSettings(ctx context.Context, scope store.ProjectScope, settings approvals.Settings) error
}

var _ ApprovalService = (*approvals.Service)(nil)

const resourceApproval = "approval"

// ApprovalResponse is an approval as the caller sees it.
type ApprovalResponse struct {
	ID            string `json:"id"`
	ProjectID     string `json:"project_id"`
	EnvironmentID string `json:"environment_id,omitempty"`
	RunID         string `json:"run_id"`
	ActionID      string `json:"action_id,omitempty" doc:"The held action that waits. Set for an approval of an action."`
	StepRunID     string `json:"step_run_id,omitempty" doc:"The pipeline step run that waits. Set for an approval of a step."`
	RouteID       string `json:"route_id,omitempty" doc:"The approval route that chose the approvers."`
	State         string `json:"state" enum:"pending,approved,rejected,expired,canceled"`
	// Lapsed is true a moment before the state says expired.
	Lapsed      bool       `json:"lapsed" doc:"The time to answer has passed."`
	Summary     string     `json:"summary"`
	RequestedBy string     `json:"requested_by,omitempty"`
	OnBehalfOf  string     `json:"on_behalf_of,omitempty" doc:"The person the run acts for."`
	Approvers   []string   `json:"approvers" doc:"User ids, and role:<role id> for everybody with a role."`
	EscalateTo  []string   `json:"escalate_to,omitempty" doc:"Who may also answer once the approval escalated."`
	RequestedAt time.Time  `json:"requested_at"`
	ExpiresAt   *time.Time `json:"expires_at,omitempty"`
	EscalateAt  *time.Time `json:"escalate_at,omitempty"`
	EscalatedAt *time.Time `json:"escalated_at,omitempty"`
	DecidedAt   *time.Time `json:"decided_at,omitempty"`
	ReasonCode  string     `json:"reason_code,omitempty"`

	Decision    *ApprovalDecisionResponse `json:"decision,omitempty" doc:"The answer of a person or a key. Absent when the approval expired or was canceled."`
	CanApprove  bool                      `json:"can_approve" doc:"The caller may approve now."`
	CanReject   bool                      `json:"can_reject" doc:"The caller may reject now."`
	ReasonCodes ApprovalReasonCodes       `json:"reason_codes"`
}

// ApprovalDecisionResponse is the answer that ended an approval.
type ApprovalDecisionResponse struct {
	ActorID    string    `json:"actor_id"`
	ActorType  string    `json:"actor_type"`
	Verdict    string    `json:"verdict" enum:"approve,reject"`
	ReasonCode string    `json:"reason_code"`
	Note       string    `json:"note,omitempty"`
	Channel    string    `json:"channel"`
	DecidedAt  time.Time `json:"decided_at"`
}

// ApprovalReasonCodes are the codes an answer to an approval may carry.
type ApprovalReasonCodes struct {
	Approve []string `json:"approve"`
	Reject  []string `json:"reject"`
}

func approvalReasonCodes(own []string) ApprovalReasonCodes {
	return ApprovalReasonCodes{
		Approve: append(approvals.ReasonCodes(approvals.VerdictApprove), own...),
		Reject:  append(approvals.ReasonCodes(approvals.VerdictReject), own...),
	}
}

func approvalResponse(a *approvals.Approval, d *approvals.Decision) ApprovalResponse {
	r := ApprovalResponse{
		ID: a.ID, ProjectID: a.ProjectID, EnvironmentID: a.EnvironmentID, RunID: a.RunID, ActionID: a.ActionID,
		StepRunID: a.StepRunID, RouteID: a.RouteID, State: a.State, Summary: a.Summary, RequestedBy: a.RequestedBy,
		OnBehalfOf: a.OnBehalfOf, Approvers: a.Approvers, EscalateTo: a.EscalateTo, RequestedAt: a.RequestedAt,
		ExpiresAt: a.ExpiresAt, EscalateAt: a.EscalateAt, EscalatedAt: a.EscalatedAt, DecidedAt: a.DecidedAt,
		ReasonCode: a.ReasonCode,
	}
	if d != nil {
		r.Decision = &ApprovalDecisionResponse{
			ActorID: d.ActorID, ActorType: d.ActorType, Verdict: d.Decision, ReasonCode: d.ReasonCode,
			Note: d.Note, Channel: d.Channel, DecidedAt: d.CreatedAt,
		}
	}
	return r
}

func approvalViewResponse(v *approvals.View) ApprovalResponse {
	r := approvalResponse(&v.Approval, v.Decision)
	r.Lapsed, r.CanApprove, r.CanReject = v.Lapsed, v.CanApprove, v.CanReject
	r.ReasonCodes = approvalReasonCodes(v.OwnCodes)
	return r
}

// approvalActor is the caller an approval is judged for. The dashboard calls with
// the internal secret and names the person it acts for. That person is judged by
// the role they hold in the project, as if they had called themselves: the secret
// itself decides nothing.
func approvalActor(ctx context.Context) access.Actor {
	actor := accessActor(ctx)
	if actor.Kind == access.KindInternal && actor.ID != "" && access.Kind(actorTypeFromContext(ctx)) == access.KindUser {
		actor.Kind = access.KindUser
	}
	return actor
}

func (s *Server) approvalRequest(ctx context.Context) (store.TenantScope, error) {
	if s.approvals == nil {
		return nil, huma.Error503ServiceUnavailable("approvals are not available")
	}
	return requestTenantScope(ctx)
}

// approvalError is a refusal of the approvals module as a typed handler returns it.
func approvalError(err error, failed string) error {
	switch {
	// First, because the refusal of somebody who must not know of the approval is
	// also an ErrNotApprover.
	case errors.Is(err, approvals.ErrApprovalNotFound), errors.Is(err, approvals.ErrRouteNotFound):
		return huma.Error404NotFound(err.Error())
	case errors.Is(err, approvals.ErrNotApprover):
		return huma.Error403Forbidden(err.Error())
	case errors.Is(err, approvals.ErrAlreadyDecided), errors.Is(err, approvals.ErrExpired):
		return huma.Error409Conflict(err.Error())
	case errors.Is(err, approvals.ErrInvalidRequest), errors.Is(err, approvals.ErrUnknownReasonCode), errors.Is(err, approvals.ErrInvalidEdit),
		errors.Is(err, approvals.ErrInvalidRoute), errors.Is(err, approvals.ErrInvalidSettings):
		return huma.Error400BadRequest(err.Error())
	}
	if _, denied := errors.AsType[*access.DeniedError](err); denied {
		return accessError(err)
	}
	return internalError(failed, err)
}

// ListApprovalsInput is the typed input for listing approvals.
type ListApprovalsInput struct {
	State   string `query:"state" enum:"pending,approved,rejected,expired,canceled"`
	Waiting bool   `query:"waiting" doc:"Only the approvals that wait for an answer of the caller."`
	Limit   string `query:"limit"`
	Cursor  string `query:"cursor"`
}

// ApprovalPage is a page of approvals.
type ApprovalPage struct {
	Data       []ApprovalResponse `json:"data"`
	NextCursor *string            `json:"next_cursor,omitempty"`
	HasMore    bool               `json:"has_more"`
}

// ListApprovalsOutput is a page of approvals, newest first.
type ListApprovalsOutput struct{ Body ApprovalPage }

func (s *Server) handleListApprovals(ctx context.Context, input *ListApprovalsInput) (*ListApprovalsOutput, error) {
	scope, err := s.approvalRequest(ctx)
	if err != nil {
		return nil, err
	}
	limit, _, err := parsePaginationFromStrings(input.Limit, "")
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	views, err := s.approvals.List(ctx, scope, approvalActor(ctx), approvals.Filter{
		State: input.State, Waiting: input.Waiting, Before: input.Cursor, Limit: limit + 1,
	})
	if err != nil {
		return nil, approvalError(err, "failed to list approvals")
	}
	var page ApprovalPage
	if len(views) > limit {
		page.HasMore = true
		views = views[:limit]
		page.NextCursor = &views[limit-1].Approval.ID
	}
	page.Data = make([]ApprovalResponse, len(views))
	for i := range views {
		page.Data[i] = approvalViewResponse(&views[i])
	}
	return &ListApprovalsOutput{Body: page}, nil
}

// GetApprovalInput names one approval.
type GetApprovalInput struct {
	ApprovalID string `path:"approvalID"`
}

// GetApprovalOutput is one approval.
type GetApprovalOutput struct{ Body *ApprovalResponse }

func (s *Server) handleGetApproval(ctx context.Context, input *GetApprovalInput) (*GetApprovalOutput, error) {
	scope, err := s.approvalRequest(ctx)
	if err != nil {
		return nil, err
	}
	view, err := s.approvals.Get(ctx, scope, approvalActor(ctx), input.ApprovalID)
	if err != nil {
		return nil, approvalError(err, "failed to get approval")
	}
	body := approvalViewResponse(view)
	return &GetApprovalOutput{Body: &body}, nil
}

// DecideApprovalRequest is one answer.
type DecideApprovalRequest struct {
	Verdict    string `json:"verdict" enum:"approve,reject,edit_then_approve" validate:"required" doc:"edit_then_approve is refused: no approval has an input to edit yet."`
	ReasonCode string `json:"reason_code" validate:"required" doc:"One of the reason_codes of the approval for this verdict."`
	Note       string `json:"note,omitempty" maxLength:"2000" doc:"Kept with the decision and left out of the audit log."`
}

// DecideApprovalInput is the typed input for an answer.
type DecideApprovalInput struct {
	ApprovalID        string `path:"approvalID"`
	XIdempotencyKey   string `header:"X-Idempotency-Key"`
	IdempotencyKeyAlt string `header:"Idempotency-Key"`
	Body              DecideApprovalRequest
}

// DecideApprovalResponse is the answer that stands.
type DecideApprovalResponse struct {
	Approval ApprovalResponse `json:"approval"`
	Repeated bool             `json:"repeated" doc:"The caller had given this answer before, and nothing changed."`
}

// DecideApprovalOutput is the answer that stands.
type DecideApprovalOutput struct{ Body *DecideApprovalResponse }

func (s *Server) handleDecideApproval(ctx context.Context, input *DecideApprovalInput) (*DecideApprovalOutput, error) {
	scope, err := s.approvalRequest(ctx)
	if err != nil {
		return nil, err
	}
	decided, err := s.decideApproval(ctx, scope, approvals.Answer{
		ApprovalID: input.ApprovalID, Verdict: approvals.Verdict(input.Body.Verdict), ReasonCode: input.Body.ReasonCode, Note: input.Body.Note,
		IdempotencyKey: cmp.Or(input.XIdempotencyKey, input.IdempotencyKeyAlt),
	})
	if err != nil {
		return nil, err
	}
	return &DecideApprovalOutput{Body: &DecideApprovalResponse{Approval: decidedApproval(decided), Repeated: decided.Repeated}}, nil
}

// decideApproval gives the caller's answer and returns a refusal as a typed handler returns it.
func (s *Server) decideApproval(ctx context.Context, scope store.TenantScope, answer approvals.Answer) (*approvals.Decided, error) {
	decided, err := s.approvals.Decide(ctx, scope, approvalActor(ctx), answer)
	if errors.Is(err, approvals.ErrNotApprover) {
		// The refusal rolls the request's transaction back, so the module cannot keep
		// this entry in it.
		s.emitAuditEventAsync(ctx, domain.AuditActionApprovalDecisionRefused, resourceApproval, answer.ApprovalID,
			map[string]any{"verdict": string(answer.Verdict)})
	}
	if err != nil {
		return nil, approvalError(err, "failed to decide approval")
	}
	// The module wrote the entry of the answer, with the answer.
	markRequestAudited(ctx)
	return decided, nil
}

func decidedApproval(decided *approvals.Decided) ApprovalResponse {
	body := approvalResponse(&decided.Approval, &decided.Decision)
	body.ReasonCodes = approvalReasonCodes(nil)
	return body
}
