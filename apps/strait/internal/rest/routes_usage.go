package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerUsage(t *Table) {
	Add(t, Op[GetUsageHistoryInput, GetUsageHistoryOutput]{
		ID: "get-usage-history", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/usage-history",
		Summary: "Get usage history", Tag: tagUsage,
		Description: "Returns the daily run cost for an organization over a date range. reported_cost_microusd is what runs reported they spent themselves, kept apart from the run cost. It needs an organization key that is not bound to an environment, a signed-in owner or admin of the organization, or the management secret.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleGetUsageHistory,
	})

	Add(t, Op[GetProjectCostsInput, GetProjectCostsOutput]{
		ID: "get-usage-by-project", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/usage-by-project",
		Summary: "Get project costs", Tag: tagUsage,
		Description: "Returns the run cost of each project in an organization over a date range. reported_cost_microusd is what runs reported they spent themselves, kept apart from the run cost. It needs an organization key that is not bound to an environment, a signed-in owner or admin of the organization, or the management secret.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleGetProjectCosts,
	})

	Add(t, Op[GetAnomalyAlertsInput, GetAnomalyAlertsOutput]{
		ID: "list-usage-anomalies", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/usage-anomalies",
		Summary: "Get anomaly alerts", Tag: tagUsage,
		Description: "Returns cost spike alerts for an organization based on its configured thresholds. An alert of kind spend is about the run cost; one of kind reported_cost is about what runs reported they spent themselves. The two are judged separately and can both be present. It needs an organization key that is not bound to an environment, a signed-in owner or admin of the organization, or the management secret.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleGetAnomalyAlerts,
	})

	Add(t, Op[GetUsageMetersInput, GetUsageMetersOutput]{
		ID: "get-usage-meters", Method: http.MethodGet, Path: "/v2/usage/meters",
		Summary: "Get usage meters", Tag: tagUsage,
		Description: "Returns a project's meter totals and daily amounts over a UTC date range, and where it stands against its configured limits.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError, CodeNotImplemented, CodeServiceUnavailable},
		Handle: s.handleGetUsageMeters,
	})

	Add(t, Op[ExportUsageInput, ExportUsageOutput]{
		ID: "export-usage", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/usage-export",
		Summary: "Export usage data", Tag: tagUsage,
		Description: "Exports the daily run cost of an organization as CSV with the columns date, project, runs, orchestration_cost_usd, total_usd, and reported_cost_usd. reported_cost_usd is what runs reported they spent themselves and is not part of total_usd. It needs an organization key that is not bound to an environment, a signed-in owner or admin of the organization, or the management secret.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageRead),
		Status:  http.StatusOK,
		Answers: []string{mediaTypeCSV},
		Errors:  []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodePayloadTooLarge, CodeInternalError, CodeNotImplemented},
		Handle:  s.handleExportUsage,
	})

	Add(t, Op[ListCostBudgetsInput, ListCostBudgetsOutput]{
		ID: "list-cost-budgets", Method: http.MethodGet, Path: "/v2/cost-budgets",
		Summary: "List cost budgets", Tag: tagUsage,
		Description: "Returns the project's and its jobs' cost budgets with what each has spent in its current period.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleListCostBudgets,
	})

	Add(t, Op[CreateCostBudgetInput, CostBudgetOutput]{
		ID: "create-cost-budget", Method: http.MethodPost, Path: "/v2/cost-budgets",
		Summary: "Create a cost budget", Tag: tagUsage,
		Description: "Creates the project or job budget for a period, or changes its limit and action.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionUsageWrite),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleCreateCostBudget,
	})

	Add(t, Op[GetCostBudgetInput, GetCostBudgetOutput]{
		ID: "get-cost-budget", Method: http.MethodGet, Path: "/v2/cost-budgets/{cost_budget_id}",
		Summary: "Get a cost budget", Tag: tagUsage,
		Description: "Returns one budget of the project or of one of its jobs, with what it has used.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleGetCostBudget,
	})

	Add(t, Op[UpdateCostBudgetInput, CostBudgetOutput]{
		ID: "update-cost-budget", Method: http.MethodPatch, Path: "/v2/cost-budgets/{cost_budget_id}",
		Summary: "Change a cost budget", Tag: tagUsage,
		Description: "Changes the limit of a budget or what happens when it is reached. A field left out stays as it is.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionUsageWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleUpdateCostBudget,
	})

	Add(t, Op[DeleteCostBudgetInput, struct{}]{
		ID: "delete-cost-budget", Method: http.MethodDelete, Path: "/v2/cost-budgets/{cost_budget_id}",
		Summary: "Delete a cost budget", Tag: tagUsage,
		Description: "Removes a project or job budget.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionUsageWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleDeleteCostBudget,
	})

	Add(t, Op[ListCostHoldsInput, ListCostHoldsOutput]{
		ID: "list-cost-holds", Method: http.MethodGet, Path: "/v2/cost-holds",
		Summary: "List held runs", Tag: tagUsage,
		Description: "Returns the project's runs that cost budgets paused for a person.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleListCostHolds,
	})

	Add(t, Op[ApproveCostHoldInput, ApproveCostHoldOutput]{
		ID: "approve-cost-hold", Method: http.MethodPost, Path: "/v2/cost-holds/{run_id}/approve",
		Summary: "Approve a held run", Tag: tagUsage,
		Description: "Lets a held run pass the budgets that hold it and queues it. Budgets that block still apply. A project or job budget needs usage:write in the project; an organization budget needs an organization key or a signed-in owner or admin of the organization.",
		Plane:       PlaneCustomer, Permission: NeedsHoldApproval,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError, CodeNotImplemented},
		Handle: s.handleApproveCostHold,
	})

	Add(t, Op[GetAnomalyConfigInput, GetAnomalyConfigOutput]{
		ID: "get-anomaly-settings", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/anomaly-settings",
		Summary: "Get anomaly detection config", Tag: tagUsage,
		Description: "Returns the cost spike thresholds of an organization and the smallest daily amount that can raise an alert. It needs an organization key that is not bound to an environment, a signed-in owner or admin of the organization, or the management secret.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleGetAnomalyConfig,
	})

	Add(t, Op[UpdateAnomalyConfigInput, GetAnomalyConfigOutput]{
		ID: "update-anomaly-settings", Method: http.MethodPatch, Path: "/v2/organizations/{organization_id}/anomaly-settings",
		Summary: "Update anomaly detection config", Tag: tagUsage,
		Description: "Sets the cost spike thresholds of an organization and, optionally, the smallest daily amount that can raise an alert. It needs an organization key that is not bound to an environment, a signed-in owner or admin of the organization, or the management secret. An X-Project-Id sent by a person or with the management secret must name a project of the organization.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleUpdateAnomalyConfig,
	})
}
