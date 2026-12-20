package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerOrganizations(t *Table) {
	Add(t, Op[ListOrgRunsInput, ListOrgRunsOutput]{
		ID: "list-organization-runs", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/runs",
		Summary: "List runs across organization", Tag: tagOrganizations,
		Description: "Returns runs across all projects in an organization. Requires an organization key that is not bound to an environment, or the management secret.",
		Plane:       PlaneOrganization, Permission: Needs(domain.PermissionRunsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleListOrgRuns,
	})

	Add(t, Op[ListOrgJobsInput, ListOrgJobsOutput]{
		ID: "list-organization-jobs", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/jobs",
		Summary: "List jobs across organization", Tag: tagOrganizations,
		Description: "Returns jobs across all projects in an organization. Requires an organization key that is not bound to an environment, or the management secret.",
		Plane:       PlaneOrganization, Permission: Needs(domain.PermissionJobsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleListOrgJobs,
	})

	Add(t, Op[SyncOrgMembersInput, SyncOrgMembersOutput]{
		ID: "put-organization-members", Method: http.MethodPut, Path: "/v2/instance/organizations/{organization_id}/members",
		Summary: "Sync organization members", Tag: tagOrganizations,
		Description: "Makes the organization's members exactly the given list: adds, changes roles, and removes everyone else with their project roles and policies. Used to backfill and to repair drift. Requires the internal secret. A request that names a project of another organization in X-Project-Id gets 404.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeValidationFailed, CodeInternalError},
		Handle: s.handleSyncOrgMembers,
	})

	Add(t, Op[AddOrgMemberInput, AddOrgMemberOutput]{
		ID: "put-organization-member", Method: http.MethodPut, Path: "/v2/instance/organizations/{organization_id}/members/{user_id}",
		Summary: "Add an organization member", Tag: tagOrganizations,
		Description: "Records that a user belongs to the organization with an organization role, or changes the role of a member. Project roles are assigned only to members. Requires the internal secret.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleAddOrgMember,
	})

	Add(t, Op[OrgMemberInput, struct{}]{
		ID: "remove-organization-member", Method: http.MethodDelete, Path: "/v2/instance/organizations/{organization_id}/members/{user_id}",
		Summary: "Remove an organization member", Tag: tagOrganizations,
		Description: "Removes the user from the organization and from every project role and policy in it. Requires the internal secret.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleRemoveOrgMember,
	})

	Add(t, Op[ListOrgCostBudgetsInput, ListOrgCostBudgetsOutput]{
		ID: "list-organization-cost-budgets", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/cost-budgets",
		Summary: "List organization cost budgets", Tag: tagOrganizations,
		Description: "Returns the budgets that span the organization's projects, and the timezone their periods follow. Requires an organization key, or a signed-in owner or admin of the organization.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleListOrgCostBudgets,
	})

	Add(t, Op[CreateOrgCostBudgetInput, CostBudgetOutput]{
		ID: "create-organization-cost-budget", Method: http.MethodPost, Path: "/v2/organizations/{organization_id}/cost-budgets",
		Summary: "Create an organization cost budget", Tag: tagOrganizations,
		Description: "Creates the organization budget for a period, or changes its limit and action. Requires an organization key, or a signed-in owner or admin of the organization.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageWrite),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleCreateOrgCostBudget,
	})

	Add(t, Op[GetOrgCostBudgetInput, CostBudgetOutput]{
		ID: "get-organization-cost-budget", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
		Summary: "Get an organization cost budget", Tag: tagOrganizations,
		Description: "Returns one budget that spans the projects of the organization.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleGetOrgCostBudget,
	})

	Add(t, Op[UpdateOrgCostBudgetInput, CostBudgetOutput]{
		ID: "update-organization-cost-budget", Method: http.MethodPatch, Path: "/v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
		Summary: "Change an organization cost budget", Tag: tagOrganizations,
		Description: "Changes the limit of a budget or what happens when it is reached. A field left out stays as it is.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleUpdateOrgCostBudget,
	})

	Add(t, Op[DeleteOrgCostBudgetInput, struct{}]{
		ID: "delete-organization-cost-budget", Method: http.MethodDelete, Path: "/v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
		Summary: "Delete an organization cost budget", Tag: tagOrganizations,
		Description: "Removes an organization budget. Requires an organization key, or a signed-in owner or admin of the organization.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleDeleteOrgCostBudget,
	})

	Add(t, Op[GetOrgCostTimezoneInput, OrgCostTimezoneOutput]{
		ID: "get-organization-cost-budget-timezone", Method: http.MethodGet, Path: "/v2/organizations/{organization_id}/cost-budget-timezone",
		Summary: "Get the organization budget timezone", Tag: tagOrganizations,
		Description: "Returns the timezone in which the days and months of the organization budgets start.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handleGetOrgCostTimezone,
	})

	Add(t, Op[PutOrgCostTimezoneInput, OrgCostTimezoneOutput]{
		ID: "update-organization-cost-budget-timezone", Method: http.MethodPatch, Path: "/v2/organizations/{organization_id}/cost-budget-timezone",
		Summary: "Set the organization budget timezone", Tag: tagOrganizations,
		Description: "Sets the timezone in which the days and months of organization budgets begin. Requires an organization key, or a signed-in owner or admin of the organization.",
		Plane:       PlaneOrganization, Permission: NeedsForOrg(domain.PermissionUsageWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError, CodeNotImplemented},
		Handle: s.handlePutOrgCostTimezone,
	})
}
