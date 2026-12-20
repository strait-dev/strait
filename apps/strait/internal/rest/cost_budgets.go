package rest

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"

	"github.com/danielgtaylor/huma/v2"
	"github.com/samber/lo"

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
	"organization key or an owner or admin of the organization, and a project budget needs usage:write in the project"

// projectApproverKey carries whether a person holds usage:write for the
// approval being served.
type projectApproverKey struct{}

// requireHoldApproval guards the approval of a held run. A person passes the
// project's budgets with usage:write and the organization's by their
// organization role, so one without the permission still reaches the handler,
// which checks the role. Every other caller needs the permission.
func (s *Server) requireHoldApproval(next http.Handler) http.Handler {
	guarded := s.requirePermission(domain.PermissionUsageWrite)(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if accessActor(r.Context()).Kind != access.KindUser {
			guarded.ServeHTTP(w, r)
			return
		}
		decision := s.authorizePermissionRequest(r, domain.PermissionUsageWrite)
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
		err := s.organizations().CanManage(ctx, actor, project.OrgID, domain.PermissionUsageWrite)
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

// budgetProjectScope is the scope of the caller's project.
func (s *Server) budgetProjectScope(ctx context.Context) (store.ProjectScope, error) {
	if s.budgetService == nil {
		return store.ProjectScope{}, huma.Error501NotImplemented("usage service not configured")
	}
	return s.projectPathScope(ctx, access.ProjectBudget, projectIDFromContext(ctx))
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
		return store.OrgScope{}, huma.Error400BadRequest("organization_id is required")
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

// auditProjectInOrg is the project whose chain records a change to the organization: the one that the request names,
// or else the first of the organization.
func auditProjectInOrg(ctx context.Context, org store.OrgScope) string {
	if projectID := projectIDFromContext(ctx); projectID != "" {
		return projectID
	}
	return lo.FirstOrEmpty(org.ProjectIDs())
}

func budgetAPIError(err error, action string) error {
	if isA[huma.StatusError](err) {
		return err
	}
	return internalError("failed to "+action, err)
}

// costBudgetFilter narrows a list of budgets to a scope and a period. An empty field takes every budget.
type costBudgetFilter struct {
	Scope  string `query:"scope" doc:"project or job"`
	Period string `query:"period" doc:"run, day, or month"`
}

func (f costBudgetFilter) excludes(budget domain.CostBudget) bool {
	return f.Scope != "" && string(budget.Scope) != f.Scope || f.Period != "" && string(budget.Period) != f.Period
}

type ListCostBudgetsInput struct {
	Scope  string `query:"scope" doc:"project or job"`
	Period string `query:"period" doc:"run, day, or month"`
}
type ListCostBudgetsOutput struct{ Body Page[usage.BudgetStatus] }

func (s *Server) handleListCostBudgets(ctx context.Context, input *ListCostBudgetsInput) (*ListCostBudgetsOutput, error) {
	scope, err := s.budgetProjectScope(ctx)
	if err != nil {
		return nil, err
	}
	budgets, err := s.budgetService.ListProjectBudgets(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "list cost budgets")
	}
	filter := costBudgetFilter{Scope: input.Scope, Period: input.Period}
	return &ListCostBudgetsOutput{Body: wholeList(slices.DeleteFunc(slices.Clone(budgets), func(budget usage.BudgetStatus) bool {
		return filter.excludes(budget.CostBudget)
	}))}, nil
}

// projectBudget finds one budget of the project.
func (s *Server) projectBudget(ctx context.Context, scope store.ProjectScope, id string) (usage.BudgetStatus, error) {
	budgets, err := s.budgetService.ListProjectBudgets(ctx, scope)
	if err != nil {
		return usage.BudgetStatus{}, budgetAPIError(err, "get cost budget")
	}
	budget, found := lo.Find(budgets, func(budget usage.BudgetStatus) bool { return budget.ID == id })
	if !found {
		return usage.BudgetStatus{}, budgetAPIError(store.ErrCostBudgetNotFound, "get cost budget")
	}
	return budget, nil
}

type GetCostBudgetInput struct {
	BudgetID string `path:"cost_budget_id"`
}
type GetCostBudgetOutput struct{ Body usage.BudgetStatus }

func (s *Server) handleGetCostBudget(ctx context.Context, input *GetCostBudgetInput) (*GetCostBudgetOutput, error) {
	scope, err := s.budgetProjectScope(ctx)
	if err != nil {
		return nil, err
	}
	budget, err := s.projectBudget(ctx, scope, input.BudgetID)
	if err != nil {
		return nil, err
	}
	return &GetCostBudgetOutput{Body: budget}, nil
}

type createCostBudgetRequest struct {
	Scope         string `json:"scope,omitempty" doc:"project (default) or job"`
	ScopeID       string `json:"scope_id,omitempty" doc:"The job of a job budget"`
	Period        string `json:"period" doc:"run, day, or month"`
	LimitMicroUSD int64  `json:"limit_microusd"`
	OnBreach      string `json:"on_breach" doc:"block, hold, or warn"`
}
type (
	CreateCostBudgetInput struct{ Body createCostBudgetRequest }
	CostBudgetOutput      struct{ Body domain.CostBudget }
)

// errCostBudgetExists refuses a second budget of one scope and period.
var errCostBudgetExists = huma.Error409Conflict("a cost budget of this scope and period exists: change that one")

func (s *Server) handleCreateCostBudget(ctx context.Context, input *CreateCostBudgetInput) (*CostBudgetOutput, error) {
	req := input.Body
	scope, err := s.budgetProjectScope(ctx)
	if err != nil {
		return nil, err
	}
	budget := domain.CostBudget{
		Scope: cmp.Or(domain.CostBudgetScope(req.Scope), domain.CostBudgetProject), ScopeID: req.ScopeID,
		Period: domain.CostBudgetPeriod(req.Period), LimitMicroUSD: req.LimitMicroUSD, OnBreach: domain.CostBudgetAction(req.OnBreach),
	}
	budgets, err := s.budgetService.ListProjectBudgets(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "save cost budget")
	}
	if slices.ContainsFunc(budgets, func(other usage.BudgetStatus) bool { return sameBudget(other.CostBudget, budget) }) {
		return nil, errCostBudgetExists
	}
	return s.saveCostBudget(ctx, scope, budget)
}

func sameBudget(a, b domain.CostBudget) bool {
	return a.Scope == b.Scope && a.ScopeID == b.ScopeID && a.Period == b.Period
}

func (s *Server) saveCostBudget(ctx context.Context, scope store.ProjectScope, budget domain.CostBudget) (*CostBudgetOutput, error) {
	var saved domain.CostBudget
	err := changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		var err error
		saved, err = s.budgetService.SetProjectBudget(ctx, scope, budget)
		return []auditEntry{costBudgetEntry(&saved)}, err
	})
	if err != nil {
		return nil, budgetAPIError(err, "save cost budget")
	}
	s.forgetDailyBudget(ctx, scope.ProjectID())
	return &CostBudgetOutput{Body: saved}, nil
}

// updateCostBudgetRequest changes the fields it names. The scope and the period are what the budget is.
type updateCostBudgetRequest struct {
	LimitMicroUSD *int64  `json:"limit_microusd,omitempty" patch:"set"`
	OnBreach      *string `json:"on_breach,omitempty" patch:"set" doc:"block, hold, or warn"`
}

func (r updateCostBudgetRequest) apply(budget domain.CostBudget) domain.CostBudget {
	budget.LimitMicroUSD = lo.FromPtrOr(r.LimitMicroUSD, budget.LimitMicroUSD)
	if r.OnBreach != nil {
		budget.OnBreach = domain.CostBudgetAction(*r.OnBreach)
	}
	return budget
}

type UpdateCostBudgetInput struct {
	BudgetID string `path:"cost_budget_id"`
	Body     updateCostBudgetRequest
}

func (s *Server) handleUpdateCostBudget(ctx context.Context, input *UpdateCostBudgetInput) (*CostBudgetOutput, error) {
	scope, err := s.budgetProjectScope(ctx)
	if err != nil {
		return nil, err
	}
	budget, err := s.projectBudget(ctx, scope, input.BudgetID)
	if err != nil {
		return nil, err
	}
	return s.saveCostBudget(ctx, scope, input.Body.apply(budget.CostBudget))
}

// forgetDailyBudget drops the cached project quota, which carries the limit of the
// project's blocking daily budget, so that a change applies to the next trigger.
func (s *Server) forgetDailyBudget(ctx context.Context, projectID string) {
	if s.quotaCache != nil {
		s.quotaCache.InvalidateContext(ctx, projectID)
	}
}

func costBudgetEntry(budget *domain.CostBudget) auditEntry {
	return auditEntry{
		action: domain.AuditActionCostBudgetUpdated, resource: resourceCostBudget, id: &budget.ID, project: budget.ProjectID,
		details: map[string]any{
			fieldScope:       string(budget.Scope),
			"period":         string(budget.Period),
			"limit_microusd": budget.LimitMicroUSD,
			"on_breach":      string(budget.OnBreach),
		},
	}
}

type DeleteCostBudgetInput struct {
	BudgetID string `path:"cost_budget_id"`
}

func (s *Server) handleDeleteCostBudget(ctx context.Context, input *DeleteCostBudgetInput) (*struct{}, error) {
	scope, err := s.budgetProjectScope(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.budgetService.DeleteProjectBudget(ctx, scope, input.BudgetID); err != nil {
		return nil, budgetAPIError(err, "delete cost budget")
	}
	s.forgetDailyBudget(ctx, scope.ProjectID())
	s.emitAuditEvent(ctx, domain.AuditActionCostBudgetDeleted, "cost_budget", input.BudgetID, map[string]any{
		fieldScope: resourceProject,
	})
	return noBody[struct{}]()
}

type ListOrgCostBudgetsInput struct {
	OrgID  string `path:"organization_id"`
	Period string `query:"period" doc:"run, day, or month"`
}
type ListOrgCostBudgetsOutput struct{ Body Page[domain.CostBudget] }

func (s *Server) handleListOrgCostBudgets(ctx context.Context, input *ListOrgCostBudgetsInput) (*ListOrgCostBudgetsOutput, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.PermissionUsageRead)
	if err != nil {
		return nil, err
	}
	budgets, err := s.budgetService.ListOrgBudgets(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "list organization cost budgets")
	}
	return &ListOrgCostBudgetsOutput{Body: wholeList(slices.DeleteFunc(slices.Clone(budgets), costBudgetFilter{Period: input.Period}.excludes))}, nil
}

// orgBudget finds one budget of the organization.
func (s *Server) orgBudget(ctx context.Context, scope store.OrgScope, id string) (domain.CostBudget, error) {
	budgets, err := s.budgetService.ListOrgBudgets(ctx, scope)
	if err != nil {
		return domain.CostBudget{}, budgetAPIError(err, "get organization cost budget")
	}
	budget, found := lo.Find(budgets, func(budget domain.CostBudget) bool { return budget.ID == id })
	if !found {
		return domain.CostBudget{}, budgetAPIError(store.ErrCostBudgetNotFound, "get organization cost budget")
	}
	return budget, nil
}

type GetOrgCostBudgetInput struct {
	OrgID    string `path:"organization_id"`
	BudgetID string `path:"cost_budget_id"`
}

func (s *Server) handleGetOrgCostBudget(ctx context.Context, input *GetOrgCostBudgetInput) (*CostBudgetOutput, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.PermissionUsageRead)
	if err != nil {
		return nil, err
	}
	budget, err := s.orgBudget(ctx, scope, input.BudgetID)
	if err != nil {
		return nil, err
	}
	return &CostBudgetOutput{Body: budget}, nil
}

type createOrgCostBudgetRequest struct {
	Period        string `json:"period" doc:"run, day, or month"`
	LimitMicroUSD int64  `json:"limit_microusd"`
	OnBreach      string `json:"on_breach" doc:"block, hold, or warn"`
}
type CreateOrgCostBudgetInput struct {
	OrgID string `path:"organization_id"`
	Body  createOrgCostBudgetRequest
}

func (s *Server) handleCreateOrgCostBudget(ctx context.Context, input *CreateOrgCostBudgetInput) (*CostBudgetOutput, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.PermissionUsageWrite)
	if err != nil {
		return nil, err
	}
	budget := domain.CostBudget{
		Period: domain.CostBudgetPeriod(input.Body.Period), LimitMicroUSD: input.Body.LimitMicroUSD,
		OnBreach: domain.CostBudgetAction(input.Body.OnBreach),
	}
	budgets, err := s.budgetService.ListOrgBudgets(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "save organization cost budget")
	}
	if slices.ContainsFunc(budgets, func(other domain.CostBudget) bool { return other.Period == budget.Period }) {
		return nil, errCostBudgetExists
	}
	return s.saveOrgCostBudget(ctx, scope, budget)
}

func (s *Server) saveOrgCostBudget(ctx context.Context, scope store.OrgScope, budget domain.CostBudget) (*CostBudgetOutput, error) {
	var saved domain.CostBudget
	err := changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		var err error
		saved, err = s.budgetService.SetOrgBudget(ctx, scope, budget)
		entry := costBudgetEntry(&saved)
		entry.project = auditProjectInOrg(ctx, scope)
		return []auditEntry{entry}, err
	})
	if err != nil {
		return nil, budgetAPIError(err, "save organization cost budget")
	}
	return &CostBudgetOutput{Body: saved}, nil
}

type UpdateOrgCostBudgetInput struct {
	OrgID    string `path:"organization_id"`
	BudgetID string `path:"cost_budget_id"`
	Body     updateCostBudgetRequest
}

func (s *Server) handleUpdateOrgCostBudget(ctx context.Context, input *UpdateOrgCostBudgetInput) (*CostBudgetOutput, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.PermissionUsageWrite)
	if err != nil {
		return nil, err
	}
	budget, err := s.orgBudget(ctx, scope, input.BudgetID)
	if err != nil {
		return nil, err
	}
	return s.saveOrgCostBudget(ctx, scope, input.Body.apply(budget))
}

type DeleteOrgCostBudgetInput struct {
	OrgID    string `path:"organization_id"`
	BudgetID string `path:"cost_budget_id"`
}

func (s *Server) handleDeleteOrgCostBudget(ctx context.Context, input *DeleteOrgCostBudgetInput) (*struct{}, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.PermissionUsageWrite)
	if err != nil {
		return nil, err
	}
	err = changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		return []auditEntry{{
			action: domain.AuditActionCostBudgetDeleted, resource: resourceCostBudget, id: &input.BudgetID,
			project: auditProjectInOrg(ctx, scope), details: map[string]any{fieldScope: string(domain.CostBudgetOrganization)},
		}}, s.budgetService.DeleteOrgBudget(ctx, scope, input.BudgetID)
	})
	if err != nil {
		return nil, budgetAPIError(err, "delete organization cost budget")
	}
	return noBody[struct{}]()
}

type orgCostTimezone struct {
	Timezone string `json:"timezone" doc:"IANA timezone name"`
}
type GetOrgCostTimezoneInput struct {
	OrgID string `path:"organization_id"`
}
type PutOrgCostTimezoneInput struct {
	OrgID string `path:"organization_id"`
	Body  orgCostTimezone
}
type OrgCostTimezoneOutput struct{ Body orgCostTimezone }

func (s *Server) handleGetOrgCostTimezone(ctx context.Context, input *GetOrgCostTimezoneInput) (*OrgCostTimezoneOutput, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.PermissionUsageRead)
	if err != nil {
		return nil, err
	}
	timezone, err := s.budgetService.OrgTimezone(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "get organization timezone")
	}
	return &OrgCostTimezoneOutput{Body: orgCostTimezone{Timezone: timezone}}, nil
}

func (s *Server) handlePutOrgCostTimezone(ctx context.Context, input *PutOrgCostTimezoneInput) (*OrgCostTimezoneOutput, error) {
	scope, err := s.budgetOrgScope(ctx, input.OrgID, domain.PermissionUsageWrite)
	if err != nil {
		return nil, err
	}
	err = changeRecorded(ctx, s, func(ctx context.Context) ([]auditEntry, error) {
		return []auditEntry{{
			action: domain.AuditActionCostBudgetTimezoneUpdated, resource: "organization", id: &input.OrgID,
			project: auditProjectInOrg(ctx, scope), details: map[string]any{"timezone": input.Body.Timezone},
		}}, s.budgetService.SetOrgTimezone(ctx, scope, input.Body.Timezone)
	})
	if err != nil {
		return nil, budgetAPIError(err, "set organization timezone")
	}
	return &OrgCostTimezoneOutput{Body: input.Body}, nil
}

type (
	ListCostHoldsInput  struct{}
	ListCostHoldsOutput struct{ Body Page[domain.CostHold] }
)

func (s *Server) handleListCostHolds(ctx context.Context, _ *ListCostHoldsInput) (*ListCostHoldsOutput, error) {
	scope, err := s.budgetProjectScope(ctx)
	if err != nil {
		return nil, err
	}
	holds, err := s.budgetService.ListHolds(ctx, scope)
	if err != nil {
		return nil, budgetAPIError(err, "list held runs")
	}
	return &ListCostHoldsOutput{Body: wholeList(holds)}, nil
}

type ApproveCostHoldInput struct {
	RunID string `path:"run_id"`
}
type ApproveCostHoldOutput struct{ Body statusAnswer }

func (s *Server) handleApproveCostHold(ctx context.Context, input *ApproveCostHoldInput) (*ApproveCostHoldOutput, error) {
	scope, err := s.budgetProjectScope(ctx)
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
	s.emitAuditEvent(ctx, domain.AuditActionCostHoldApproved, "run", input.RunID, map[string]any{
		fieldProjectID: scope.ProjectID(),
	})
	return &ApproveCostHoldOutput{Body: statusAnswer{Status: fieldApproved}}, nil
}
