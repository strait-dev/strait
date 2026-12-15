package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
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
	Approve(ctx context.Context, scope store.ProjectScope, runID string, approver usage.BudgetApprover) error
	ReportRunCost(ctx context.Context, scope store.ProjectScope, report usage.CostReport) (usage.CostReportResult, error)
}

var _ BudgetService = (*usage.Budgets)(nil)

const budgetApprovalRefused = "you may not approve a budget holding this run: an organization budget needs an " +
	"organization key or an owner or admin of the organization, and a project budget needs projects:manage in the project"

// projectApproverKey carries whether a person holds projects:manage for the
// approval being served.
type projectApproverKey struct{}

// requireHoldApproval guards the approval of a held run. A person passes the
// project's budgets with projects:manage and the organization's by their
// organization role, so one without the permission still reaches the handler,
// which checks the role. Every other caller needs the permission.
func (s *Server) requireHoldApproval(next http.Handler) http.Handler {
	guarded := s.requirePermission(domain.ScopeProjectsManage)(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if accessActor(r.Context()).Kind != access.KindUser {
			guarded.ServeHTTP(w, r)
			return
		}
		decision := s.authorizePermissionRequest(r, domain.ScopeProjectsManage)
		if !decision.allowed && decision.status != http.StatusForbidden {
			respondError(w, r, decision.status, decision.message)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), projectApproverKey{}, decision.allowed)))
	})
}

// holdApprover says which budgets the caller may pass on a run of scope.
func (s *Server) holdApprover(ctx context.Context, scope store.ProjectScope) (usage.BudgetApprover, error) {
	actor := accessActor(ctx)
	approver := usage.BudgetApprover{ID: actor.ID, Project: true, Organization: isInternalCaller(ctx)}
	if approver.ID == "" {
		approver.ID = wordInternal
	}
	person := actor.Kind == access.KindUser
	if !person && actor.OrgID == "" {
		return approver, nil
	}
	project, err := s.projectStore().GetProject(ctx, scope)
	if err != nil {
		return usage.BudgetApprover{}, budgetAPIError(err, "approve held run")
	}
	if !person {
		approver.Organization = project != nil && project.OrgID == actor.OrgID
		return approver, nil
	}
	return s.personHoldApprover(ctx, actor, approver, project)
}

// personHoldApprover is what a person may approve for: their project, their
// organization when they manage it, and nothing else.
func (s *Server) personHoldApprover(ctx context.Context, actor access.Actor, approver usage.BudgetApprover, project *domain.Project) (usage.BudgetApprover, error) {
	approver.Project, _ = ctx.Value(projectApproverKey{}).(bool)
	if project != nil && project.OrgID != "" {
		err := s.organizations().CanManage(ctx, actor, project.OrgID, domain.ScopeProjectsManage)
		if err != nil && !errors.Is(err, access.ErrForbidden) {
			return usage.BudgetApprover{}, accessError(err)
		}
		approver.Organization = err == nil
	}
	if !approver.Project && !approver.Organization {
		return usage.BudgetApprover{}, huma.Error403Forbidden(budgetApprovalRefused)
	}
	return approver, nil
}

// budgetProjectScope is the scope of the project whose budgets the request names.
func (s *Server) budgetProjectScope(ctx context.Context, projectID string) (store.ProjectScope, error) {
	if s.budgetService == nil {
		return store.ProjectScope{}, huma.Error501NotImplemented("usage service not configured")
	}
	return s.projectPathScope(ctx, access.ProjectBudget, projectID)
}

// requireOrgBudget guards the organization budget routes. A person is admitted
// by their organization role, which budgetOrgScope checks against the
// organization named; every other caller needs the permission.
func (s *Server) requireOrgBudget(permission string) func(http.Handler) http.Handler {
	withPermission := s.requirePermission(permission)
	return func(next http.Handler) http.Handler {
		guarded := withPermission(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if accessActor(r.Context()).Kind == access.KindUser {
				next.ServeHTTP(w, r)
				return
			}
			guarded.ServeHTTP(w, r)
		})
	}
}

// budgetOrgScope checks that the caller may act on the organization's budgets: the
// internal caller, a key of that organization that is not bound to an environment, or a
// person who is its owner or admin. A project key or a plain member is forbidden, and
// anyone outside the organization is told there is nothing there.
func (s *Server) budgetOrgScope(ctx context.Context, orgID, permission string) (store.OrgScope, error) {
	if s.budgetService == nil {
		return store.OrgScope{}, huma.Error501NotImplemented("usage service not configured")
	}
	if orgID == "" {
		return store.OrgScope{}, huma.Error400BadRequest("org_id is required")
	}
	actor := accessActor(ctx)
	person := actor.Kind == access.KindUser
	if err := s.admitOrgBudgetCaller(ctx, actor, orgID, permission); err != nil {
		return store.OrgScope{}, err
	}
	org, err := s.requestOrgScope(ctx, orgID)
	if err != nil {
		return store.OrgScope{}, err
	}
	// A change is recorded in the project the caller acts in, so that project
	// must not be another organization's. A key's project is its own.
	if isInternalCaller(ctx) || person {
		if err := requireCallerProjectInOrg(ctx, org); err != nil {
			return store.OrgScope{}, err
		}
	}
	return org, nil
}

// admitOrgBudgetCaller admits the internal secret, a manager of the
// organization and a key of that organization that is not bound to an
// environment.
func (s *Server) admitOrgBudgetCaller(ctx context.Context, actor access.Actor, orgID, permission string) error {
	switch {
	case isInternalCaller(ctx):
		return nil
	case actor.Kind == access.KindUser:
		return s.requireOrgManager(ctx, actor, orgID, permission)
	}
	callerOrg := orgIDFromContext(ctx)
	if callerOrg == "" || environmentIDFromContext(ctx) != "" {
		return huma.Error403Forbidden("organization budgets need an organization key")
	}
	if callerOrg != orgID {
		return huma.Error404NotFound("organization not found")
	}
	return nil
}

// requireOrgManager admits an owner or admin of the organization. A member who
// is neither is forbidden; to anyone else the organization does not exist.
func (s *Server) requireOrgManager(ctx context.Context, actor access.Actor, orgID, permission string) error {
	refusal := s.organizations().CanManage(ctx, actor, orgID, permission)
	if refusal == nil {
		return nil
	}
	if !errors.Is(refusal, access.ErrForbidden) {
		return accessError(refusal)
	}
	member, err := s.organizations().IsMember(ctx, actor, orgID)
	if err != nil {
		return accessError(err)
	}
	if !member {
		return huma.Error404NotFound("organization not found")
	}
	return accessError(refusal)
}

// auditContextInOrg gives a change to the organization a project to be recorded
// in when the request names none. A request that already names a project keeps
// it so the event is written to that project's chain.
func auditContextInOrg(ctx context.Context, org store.OrgScope) context.Context {
	if projectIDFromContext(ctx) != "" {
		return ctx
	}
	if ids := org.ProjectIDs(); len(ids) > 0 {
		return auditContextWithProject(ctx, ids[0])
	}
	return ctx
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
		return huma.Error403Forbidden(budgetApprovalRefused)
	case errors.Is(err, store.ErrProjectDeleted):
		return huma.Error404NotFound("project not found")
	default:
		return internalError("failed to "+action, err)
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
type (
	UpdateProjectBudgetInput  struct{ Body updateProjectBudgetRequest }
	UpdateProjectBudgetOutput struct{ Body map[string]string }
)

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
	s.emitAuditEvent(auditContextWithProject(ctx, req.ProjectID), domain.AuditActionProjectBudgetUpdated, "project", req.ProjectID, map[string]any{
		"budget_microusd": req.BudgetMicro,
		"action":          string(action),
	})
	return &UpdateProjectBudgetOutput{Body: map[string]string{fieldStatus: "updated"}}, nil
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
type (
	PutCostBudgetInput struct{ Body putCostBudgetRequest }
	CostBudgetOutput   struct{ Body domain.CostBudget }
)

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
	if budget.ProjectID != "" {
		ctx = auditContextWithProject(ctx, budget.ProjectID)
	}
	s.emitAuditEvent(ctx, domain.AuditActionCostBudgetUpdated, "cost_budget", budget.ID, map[string]any{
		fieldScope:       string(budget.Scope),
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
	s.emitAuditEvent(auditContextWithProject(ctx, input.ProjectID), domain.AuditActionCostBudgetDeleted, "cost_budget", input.BudgetID, map[string]any{
		fieldScope: "project",
	})
	return noBody[struct{}]()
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
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.ScopeProjectsRead)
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
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.ScopeProjectsManage)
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
	s.auditCostBudget(auditContextInOrg(ctx, scope), budget)
	return &CostBudgetOutput{Body: budget}, nil
}

type DeleteOrgCostBudgetInput struct {
	OrgID    string `path:"orgID"`
	BudgetID string `path:"budgetID"`
}

func (s *Server) handleDeleteOrgCostBudget(ctx context.Context, input *DeleteOrgCostBudgetInput) (*struct{}, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.ScopeProjectsManage)
	if err != nil {
		return nil, err
	}
	if err := s.budgetService.DeleteOrgBudget(ctx, scope, input.BudgetID); err != nil {
		return nil, budgetAPIError(err, "delete organization cost budget")
	}
	s.emitAuditEvent(auditContextInOrg(ctx, scope), domain.AuditActionCostBudgetDeleted, "cost_budget", input.BudgetID, map[string]any{
		fieldScope: "organization",
	})
	return noBody[struct{}]()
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
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.ScopeProjectsManage)
	if err != nil {
		return nil, err
	}
	if err := s.budgetService.SetOrgTimezone(ctx, scope, input.Body.Timezone); err != nil {
		return nil, budgetAPIError(err, "set organization timezone")
	}
	s.emitAuditEvent(auditContextInOrg(ctx, scope), domain.AuditActionCostBudgetTimezoneUpdated, "organization", input.OrgID, map[string]any{
		"timezone": input.Body.Timezone,
	})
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
	approver, err := s.holdApprover(ctx, scope)
	if err != nil {
		return nil, err
	}
	if err := s.budgetService.Approve(ctx, scope, input.RunID, approver); err != nil {
		return nil, budgetAPIError(err, "approve held run")
	}
	s.emitAuditEvent(auditContextWithProject(ctx, input.ProjectID), domain.AuditActionCostHoldApproved, "run", input.RunID, map[string]any{
		fieldProjectID: input.ProjectID,
	})
	return &ApproveCostHoldOutput{Body: map[string]string{fieldStatus: fieldApproved}}, nil
}
