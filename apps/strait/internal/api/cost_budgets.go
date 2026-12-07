package api

import (
	"context"
	"errors"
	"log/slog"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"

	"github.com/danielgtaylor/huma/v2"
)

// BudgetService keeps cost budgets and the runs they hold. It is implemented by
// usage.Budgets.
type BudgetService interface {
	SetProjectBudget(ctx context.Context, scope store.ProjectScope, budget domain.CostBudget) (domain.CostBudget, error)
	ListProjectBudgets(ctx context.Context, scope store.ProjectScope) ([]usage.BudgetStatus, error)
	ProjectMonth(ctx context.Context, scope store.ProjectScope) (*domain.CostBudget, int64, error)
	DeleteProjectBudget(ctx context.Context, scope store.ProjectScope, id string) error
	SetOrgBudget(ctx context.Context, scope store.OrgScope, budget domain.CostBudget) (domain.CostBudget, error)
	ListOrgBudgets(ctx context.Context, scope store.OrgScope) ([]domain.CostBudget, error)
	DeleteOrgBudget(ctx context.Context, scope store.OrgScope, id string) error
	OrgTimezone(ctx context.Context, scope store.OrgScope) (string, error)
	SetOrgTimezone(ctx context.Context, scope store.OrgScope, timezone string) error
	ListHolds(ctx context.Context, scope store.ProjectScope) ([]domain.CostHold, error)
	Approve(ctx context.Context, scope store.ProjectScope, runID, approver string, mayApproveOrganization bool) error
	ReportRunCost(ctx context.Context, scope store.ProjectScope, report usage.CostReport) (usage.CostReportResult, error)
}

var _ BudgetService = (*usage.Budgets)(nil)

// budgetProjectScope checks that the caller may act on the project's budgets: its own
// project, or any project of its organization for an organization key. Budgets belong to
// the whole project, so a key bound to one environment is refused.
func (s *Server) budgetProjectScope(ctx context.Context, projectID string) (store.ProjectScope, error) {
	if s.budgetService == nil {
		return store.ProjectScope{}, huma.Error501NotImplemented("usage service not configured")
	}
	if projectID == "" {
		return store.ProjectScope{}, huma.Error400BadRequest("project_id is required")
	}
	if err := s.validateProjectBelongsToCallerOrg(ctx, projectID); err != nil {
		return store.ProjectScope{}, huma.Error403Forbidden("access denied")
	}
	if err := requireProjectBudgetScope(ctx, projectID); err != nil {
		return store.ProjectScope{}, err
	}
	if environmentIDFromContext(ctx) != "" {
		return store.ProjectScope{}, huma.Error403Forbidden("cost budgets are project-wide; use a key that is not bound to an environment")
	}
	return requestProjectScope(projectID)
}

// budgetOrgScope checks that the caller may act on the organization's budgets: the
// internal caller, or a key of that organization that is not bound to an environment. A
// project key or a project member is forbidden, and another organization's key is told
// there is nothing there.
func (s *Server) budgetOrgScope(ctx context.Context, orgID string) (store.OrgScope, error) {
	if s.budgetService == nil {
		return store.OrgScope{}, huma.Error501NotImplemented("usage service not configured")
	}
	if orgID == "" {
		return store.OrgScope{}, huma.Error400BadRequest("org_id is required")
	}
	if !isInternalCaller(ctx) {
		callerOrg := orgIDFromContext(ctx)
		if callerOrg == "" || environmentIDFromContext(ctx) != "" {
			return store.OrgScope{}, huma.Error403Forbidden("organization budgets need an organization key")
		}
		if callerOrg != orgID {
			return store.OrgScope{}, huma.Error404NotFound("organization not found")
		}
	}
	return s.requestOrgScope(ctx, orgID)
}

func budgetAPIError(err error, action string) error {
	var statusErr huma.StatusError
	switch {
	case errors.As(err, &statusErr):
		return err
	case errors.Is(err, usage.ErrBudgetInvalid):
		return huma.Error400BadRequest(err.Error())
	case errors.Is(err, store.ErrCostBudgetNotFound):
		return huma.Error404NotFound("cost budget not found")
	case errors.Is(err, store.ErrCostOrganizationNotFound):
		return huma.Error404NotFound("organization not found")
	case errors.Is(err, store.ErrJobNotFound):
		return huma.Error404NotFound("job not found")
	case errors.Is(err, store.ErrCostHoldNotFound):
		return huma.Error404NotFound("the run is not held by a cost budget")
	case errors.Is(err, usage.ErrBudgetHoldNotPaused), errors.Is(err, store.ErrRunConflict):
		return huma.Error409Conflict("the run is no longer held")
	case errors.Is(err, usage.ErrBudgetApprovalForbidden):
		return huma.Error403Forbidden("an organization budget holds this run; an organization key must approve it")
	case errors.Is(err, store.ErrProjectDeleted):
		return huma.Error404NotFound("project not found")
	default:
		slog.Error("cost budget request failed", "action", action, "error", err)
		return huma.Error500InternalServerError("failed to " + action)
	}
}

// The project-budget route reads and writes the project's monthly budget under the field
// and action names it has always had.
const (
	legacyBudgetReject = "reject"
	legacyBudgetNotify = "notify"
)

func budgetActionFromRequest(action string) domain.CostBudgetAction {
	switch action {
	case legacyBudgetReject:
		return domain.CostBudgetBlock
	case legacyBudgetNotify:
		return domain.CostBudgetWarn
	default:
		return domain.CostBudgetAction(action)
	}
}

func budgetActionForProjectBudget(action domain.CostBudgetAction) string {
	switch action {
	case domain.CostBudgetBlock:
		return legacyBudgetReject
	case domain.CostBudgetHold:
		return string(domain.CostBudgetHold)
	default:
		return legacyBudgetNotify
	}
}

// ProjectBudgetResponse is the monthly budget of a project and what it spent.
type ProjectBudgetResponse struct {
	ProjectID          string  `json:"project_id"`
	MonthlyBudgetMicro int64   `json:"monthly_budget_microusd"`
	BudgetAction       string  `json:"budget_action"`
	CurrentSpendMicro  int64   `json:"current_spend_microusd"`
	PercentUsed        float64 `json:"percent_used"`
}

type GetProjectBudgetInput struct {
	ProjectID string `query:"project_id"`
}
type GetProjectBudgetOutput struct{ Body any }

func (s *Server) handleGetProjectBudget(ctx context.Context, input *GetProjectBudgetInput) (*GetProjectBudgetOutput, error) {
	scope, err := s.budgetProjectScope(ctx, input.ProjectID)
	if err != nil {
		return nil, err
	}
	budget, spent, err := s.budgetService.ProjectMonth(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "get project budget")
	}
	body := ProjectBudgetResponse{
		ProjectID: input.ProjectID, MonthlyBudgetMicro: -1, BudgetAction: legacyBudgetNotify, CurrentSpendMicro: spent,
	}
	if budget != nil {
		body.MonthlyBudgetMicro = budget.LimitMicroUSD
		body.BudgetAction = budgetActionForProjectBudget(budget.OnBreach)
		if budget.LimitMicroUSD > 0 {
			body.PercentUsed = float64(spent) / float64(budget.LimitMicroUSD) * 100
		}
	}
	return &GetProjectBudgetOutput{Body: &body}, nil
}

type updateProjectBudgetRequest struct {
	ProjectID   string `json:"project_id"`
	BudgetMicro int64  `json:"budget_microusd"`
	Action      string `json:"action"`
}
type UpdateProjectBudgetInput struct{ Body updateProjectBudgetRequest }
type UpdateProjectBudgetOutput struct{ Body map[string]string }

func (s *Server) handleUpdateProjectBudget(ctx context.Context, input *UpdateProjectBudgetInput) (*UpdateProjectBudgetOutput, error) {
	req := input.Body
	scope, err := s.budgetProjectScope(ctx, req.ProjectID)
	if err != nil {
		return nil, err
	}
	action := budgetActionFromRequest(req.Action)
	if !action.Valid() {
		return nil, budgetAPIError(usage.NewBudgetInvalid("action must be 'block', 'hold', or 'warn'"), "update project budget")
	}
	if req.BudgetMicro == -1 {
		if err := s.removeMonthlyBudget(ctx, scope); err != nil {
			return nil, budgetAPIError(err, "update project budget")
		}
	} else if _, err := s.budgetService.SetProjectBudget(ctx, scope, domain.CostBudget{
		Scope: domain.CostBudgetProject, Period: domain.CostPeriodMonth, LimitMicroUSD: req.BudgetMicro, OnBreach: action,
	}); err != nil {
		return nil, budgetAPIError(err, "update project budget")
	}
	s.emitAuditEvent(ctx, domain.AuditActionProjectBudgetUpdated, "project", req.ProjectID, map[string]any{
		"budget_microusd": req.BudgetMicro,
		"action":          string(action),
	})
	return &UpdateProjectBudgetOutput{Body: map[string]string{"status": "updated"}}, nil
}

func (s *Server) removeMonthlyBudget(ctx context.Context, scope store.ProjectScope) error {
	budget, _, err := s.budgetService.ProjectMonth(ctx, scope)
	if err != nil || budget == nil {
		return err
	}
	err = s.budgetService.DeleteProjectBudget(ctx, scope, budget.ID)
	if errors.Is(err, store.ErrCostBudgetNotFound) {
		return nil
	}
	return err
}

type ListCostBudgetsInput struct {
	ProjectID string `query:"project_id"`
}
type ListCostBudgetsOutput struct {
	Body struct {
		Budgets []usage.BudgetStatus `json:"budgets"`
	}
}

func (s *Server) handleListCostBudgets(ctx context.Context, input *ListCostBudgetsInput) (*ListCostBudgetsOutput, error) {
	scope, err := s.budgetProjectScope(ctx, input.ProjectID)
	if err != nil {
		return nil, err
	}
	budgets, err := s.budgetService.ListProjectBudgets(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "list cost budgets")
	}
	out := &ListCostBudgetsOutput{}
	out.Body.Budgets = append([]usage.BudgetStatus{}, budgets...)
	return out, nil
}

type putCostBudgetRequest struct {
	ProjectID     string `json:"project_id"`
	Scope         string `json:"scope,omitempty" doc:"project (default) or job"`
	ScopeID       string `json:"scope_id,omitempty" doc:"The job of a job budget"`
	Period        string `json:"period" doc:"run, day, or month"`
	LimitMicroUSD int64  `json:"limit_microusd"`
	OnBreach      string `json:"on_breach" doc:"block, hold, or warn"`
}
type PutCostBudgetInput struct{ Body putCostBudgetRequest }
type CostBudgetOutput struct{ Body domain.CostBudget }

func (s *Server) handlePutCostBudget(ctx context.Context, input *PutCostBudgetInput) (*CostBudgetOutput, error) {
	req := input.Body
	scope, err := s.budgetProjectScope(ctx, req.ProjectID)
	if err != nil {
		return nil, err
	}
	budget, err := s.budgetService.SetProjectBudget(ctx, scope, domain.CostBudget{
		Scope: domain.CostBudgetScope(req.Scope), ScopeID: req.ScopeID, Period: domain.CostBudgetPeriod(req.Period),
		LimitMicroUSD: req.LimitMicroUSD, OnBreach: domain.CostBudgetAction(req.OnBreach),
	})
	if err != nil {
		return nil, budgetAPIError(err, "save cost budget")
	}
	s.forgetDailyBudget(ctx, req.ProjectID)
	s.auditCostBudget(ctx, budget)
	return &CostBudgetOutput{Body: budget}, nil
}

// forgetDailyBudget drops the cached project quota, which carries the limit of the
// project's blocking daily budget, so that a change applies to the next trigger.
func (s *Server) forgetDailyBudget(ctx context.Context, projectID string) {
	if s.quotaCache != nil {
		s.quotaCache.InvalidateContext(ctx, projectID)
	}
}

func (s *Server) auditCostBudget(ctx context.Context, budget domain.CostBudget) {
	s.emitAuditEvent(ctx, domain.AuditActionCostBudgetUpdated, "cost_budget", budget.ID, map[string]any{
		"scope":          string(budget.Scope),
		"period":         string(budget.Period),
		"limit_microusd": budget.LimitMicroUSD,
		"on_breach":      string(budget.OnBreach),
	})
}

type DeleteCostBudgetInput struct {
	BudgetID  string `path:"budgetID"`
	ProjectID string `query:"project_id"`
}

func (s *Server) handleDeleteCostBudget(ctx context.Context, input *DeleteCostBudgetInput) (*struct{}, error) {
	scope, err := s.budgetProjectScope(ctx, input.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.budgetService.DeleteProjectBudget(ctx, scope, input.BudgetID); err != nil {
		return nil, budgetAPIError(err, "delete cost budget")
	}
	s.forgetDailyBudget(ctx, input.ProjectID)
	s.emitAuditEvent(ctx, domain.AuditActionCostBudgetDeleted, "cost_budget", input.BudgetID, map[string]any{
		"scope": "project",
	})
	return nil, nil
}

type ListOrgCostBudgetsInput struct {
	OrgID string `path:"orgID"`
}
type ListOrgCostBudgetsOutput struct {
	Body struct {
		Timezone string              `json:"timezone"`
		Budgets  []domain.CostBudget `json:"budgets"`
	}
}

func (s *Server) handleListOrgCostBudgets(ctx context.Context, input *ListOrgCostBudgetsInput) (*ListOrgCostBudgetsOutput, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	timezone, err := s.budgetService.OrgTimezone(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "list organization cost budgets")
	}
	budgets, err := s.budgetService.ListOrgBudgets(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "list organization cost budgets")
	}
	out := &ListOrgCostBudgetsOutput{}
	out.Body.Timezone = timezone
	out.Body.Budgets = append([]domain.CostBudget{}, budgets...)
	return out, nil
}

type putOrgCostBudgetRequest struct {
	Period        string `json:"period" doc:"run, day, or month"`
	LimitMicroUSD int64  `json:"limit_microusd"`
	OnBreach      string `json:"on_breach" doc:"block, hold, or warn"`
}
type PutOrgCostBudgetInput struct {
	OrgID string `path:"orgID"`
	Body  putOrgCostBudgetRequest
}

func (s *Server) handlePutOrgCostBudget(ctx context.Context, input *PutOrgCostBudgetInput) (*CostBudgetOutput, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	budget, err := s.budgetService.SetOrgBudget(ctx, scope, domain.CostBudget{
		Period: domain.CostBudgetPeriod(input.Body.Period), LimitMicroUSD: input.Body.LimitMicroUSD,
		OnBreach: domain.CostBudgetAction(input.Body.OnBreach),
	})
	if err != nil {
		return nil, budgetAPIError(err, "save organization cost budget")
	}
	s.auditCostBudget(ctx, budget)
	return &CostBudgetOutput{Body: budget}, nil
}

type DeleteOrgCostBudgetInput struct {
	OrgID    string `path:"orgID"`
	BudgetID string `path:"budgetID"`
}

func (s *Server) handleDeleteOrgCostBudget(ctx context.Context, input *DeleteOrgCostBudgetInput) (*struct{}, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := s.budgetService.DeleteOrgBudget(ctx, scope, input.BudgetID); err != nil {
		return nil, budgetAPIError(err, "delete organization cost budget")
	}
	s.emitAuditEvent(ctx, domain.AuditActionCostBudgetDeleted, "cost_budget", input.BudgetID, map[string]any{
		"scope": "organization",
	})
	return nil, nil
}

type orgCostTimezone struct {
	Timezone string `json:"timezone" doc:"IANA timezone name"`
}
type PutOrgCostTimezoneInput struct {
	OrgID string `path:"orgID"`
	Body  orgCostTimezone
}
type OrgCostTimezoneOutput struct{ Body orgCostTimezone }

func (s *Server) handlePutOrgCostTimezone(ctx context.Context, input *PutOrgCostTimezoneInput) (*OrgCostTimezoneOutput, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := s.budgetService.SetOrgTimezone(ctx, scope, input.Body.Timezone); err != nil {
		return nil, budgetAPIError(err, "set organization timezone")
	}
	return &OrgCostTimezoneOutput{Body: input.Body}, nil
}

type ListCostHoldsInput struct {
	ProjectID string `query:"project_id"`
}
type ListCostHoldsOutput struct {
	Body struct {
		Holds []domain.CostHold `json:"holds"`
	}
}

func (s *Server) handleListCostHolds(ctx context.Context, input *ListCostHoldsInput) (*ListCostHoldsOutput, error) {
	scope, err := s.budgetProjectScope(ctx, input.ProjectID)
	if err != nil {
		return nil, err
	}
	holds, err := s.budgetService.ListHolds(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "list held runs")
	}
	out := &ListCostHoldsOutput{}
	out.Body.Holds = append([]domain.CostHold{}, holds...)
	return out, nil
}

type ApproveCostHoldInput struct {
	RunID     string `path:"runID"`
	ProjectID string `query:"project_id"`
}
type ApproveCostHoldOutput struct{ Body map[string]string }

func (s *Server) handleApproveCostHold(ctx context.Context, input *ApproveCostHoldInput) (*ApproveCostHoldOutput, error) {
	scope, err := s.budgetProjectScope(ctx, input.ProjectID)
	if err != nil {
		return nil, err
	}
	mayApproveOrganization := isInternalCaller(ctx)
	if callerOrg := orgIDFromContext(ctx); callerOrg != "" {
		project, err := s.store.GetProject(ctx, scope)
		if err != nil {
			return nil, budgetAPIError(err, "approve held run")
		}
		mayApproveOrganization = project != nil && project.OrgID == callerOrg
	}
	approver := actorFromContext(ctx)
	if approver == "" {
		approver = "internal"
	}
	if err := s.budgetService.Approve(ctx, scope, input.RunID, approver, mayApproveOrganization); err != nil {
		return nil, budgetAPIError(err, "approve held run")
	}
	s.emitAuditEvent(ctx, domain.AuditActionCostHoldApproved, "run", input.RunID, map[string]any{
		"project_id": input.ProjectID,
	})
	return &ApproveCostHoldOutput{Body: map[string]string{"status": "approved"}}, nil
}
