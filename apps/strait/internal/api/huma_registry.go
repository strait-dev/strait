package api

import (
	"context"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

// The OpenAPI tags that group the operations.
const (
	pathPipelineDraft = "/v1/pipelines/{pipelineID}/draft"

	tagAnalytics         = "Analytics"
	tagAPIKeys           = "API Keys"
	tagSupportGrants     = "Support Grants"
	tagApprovals         = "Approvals"
	tagCanaryDeployments = "Canary Deployments"
	tagDeployments       = "Deployments"
	tagBundles           = "Bundles"
	tagEnvironments      = "Environments"
	tagEventSources      = "Event Sources"
	tagJobGroups         = "Job Groups"
	tagLogDrains         = "Log Drains"
	tagNotifications     = "Notifications"
	tagOrganizations     = "Organizations"
	tagProjects          = "Projects"
	tagWebhooks          = "Webhooks"
	tagPipelineRuns      = "Pipeline Runs"
	tagPipelines         = "Pipelines"
	tagPipelineSteps     = "Pipeline Steps"
)

// registerAllTypedOps registers Huma OpenAPI operations for all TypedHandler
// routes. Each call to RegisterTypedOp extracts the generic Input/Output types
// from the real handler function, so the OpenAPI spec exactly matches the
// actual request/response types -- no separate stub types needed.
//
//nolint:funlen,maintidx // the operation table: one registration call per API operation, with no logic
func registerAllTypedOps(api huma.API, s *Server) {
	// -- CLI Auth --
	RegisterTypedOp(api, OpMeta{
		ID: "request-device-code", Method: http.MethodPost, Path: "/v1/cli/auth/device-code",
		Summary: "Request a device authorization code", Description: "Initiates the device authorization flow by generating a device code and user code.",
		Tags: []string{tagCLIAuth}, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleDeviceCode)

	RegisterTypedOp(api, OpMeta{
		ID: "poll-device-token", Method: http.MethodPost, Path: "/v1/cli/auth/token",
		Summary: "Poll for device token", Description: "Polls for the authorization token after the user approves the device code.",
		Tags: []string{tagCLIAuth}, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleDeviceToken)

	// -- Organizations --
	RegisterTypedOp(api, OpMeta{
		ID: "list-org-runs", Method: http.MethodGet, Path: "/v1/organizations/{orgID}/runs",
		Summary: "List runs across organization", Description: "Returns runs across all projects in an organization. Requires an organization key that is not bound to an environment, or the management secret.",
		Tags: []string{tagOrganizations}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleListOrgRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "list-org-jobs", Method: http.MethodGet, Path: "/v1/organizations/{orgID}/jobs",
		Summary: "List jobs across organization", Description: "Returns jobs across all projects in an organization. Requires an organization key that is not bound to an environment, or the management secret.",
		Tags: []string{tagOrganizations}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleListOrgJobs)

	RegisterTypedOp(api, OpMeta{
		ID: "sync-org-members", Method: http.MethodPut, Path: "/v1/organizations/{orgID}/members",
		Summary: "Sync organization members", Description: "Makes the organization's members exactly the given list: adds, changes roles, and removes everyone else with their project roles and policies. Used to backfill and to repair drift. Requires the internal secret. A request that names a project of another organization in X-Project-Id gets 404.",
		Tags: []string{tagOrganizations}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 422, 500},
	}, s.handleSyncOrgMembers)

	RegisterTypedOp(api, OpMeta{
		ID: "add-org-member", Method: http.MethodPut, Path: "/v1/organizations/{orgID}/members/{userID}",
		Summary: "Add an organization member", Description: "Records that a user belongs to the organization with an organization role, or changes the role of a member. Project roles are assigned only to members. Requires the internal secret.",
		Tags: []string{tagOrganizations}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleAddOrgMember)

	RegisterTypedOp(api, OpMeta{
		ID: "remove-org-member", Method: http.MethodDelete, Path: "/v1/organizations/{orgID}/members/{userID}",
		Summary: "Remove an organization member", Description: "Removes the user from the organization and from every project role and policy in it. Requires the internal secret.",
		Tags: []string{tagOrganizations}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleRemoveOrgMember)

	// -- Secrets --
	RegisterTypedOp(api, OpMeta{
		ID: "create-secret", Method: http.MethodPost, Path: "/v1/secrets",
		Summary: "Create a secret", Description: "Creates a new encrypted secret for use in job payloads. Without a job_id it is an environment variable, which needs jobs:write as well as secrets:write.",
		Tags: []string{tagSecrets}, Security: bearerSecurity, Errors: []int{400, 401, 403, 409, 429, 500, 503},
	}, s.handleCreateSecret)

	RegisterTypedOp(api, OpMeta{
		ID: "list-secrets", Method: http.MethodGet, Path: "/v1/secrets",
		Summary: "List secrets", Description: "Returns all secrets in the current project. Values are redacted.",
		Tags: []string{tagSecrets}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListSecrets)

	RegisterTypedOp(api, OpMeta{
		ID: "get-secret", Method: http.MethodGet, Path: routeSecretsSecretID,
		Summary: "Get a secret", Description: "Returns metadata for a single secret. The encrypted and decrypted values are never included.",
		Tags: []string{tagSecrets}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetSecret)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-secret", Method: http.MethodDelete, Path: routeSecretsSecretID,
		Summary: "Delete a secret", Description: "Permanently deletes a secret. An environment variable needs jobs:write as well as secrets:write.",
		Tags: []string{tagSecrets}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleDeleteSecret)

	RegisterTypedOp(api, OpMeta{
		ID: "update-secret", Method: http.MethodPatch, Path: routeSecretsSecretID,
		Summary: "Replace a secret value", Description: "Seals a new value for an existing secret. The value is never returned. An environment variable needs jobs:write as well as secrets:write.",
		Tags: []string{tagSecrets}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 429, 500, 503},
	}, s.handleUpdateSecret)

	// -- Usage cost, budgets, and anomalies --
	RegisterTypedOp(api, OpMeta{
		ID: "get-usage-history", Method: http.MethodGet, Path: "/v1/usage/history",
		Summary: "Get usage history", Description: "Returns the daily run cost for an organization over a date range. reported_cost_microusd is what runs reported they spent themselves, kept apart from the run cost. It needs an organization key that is not bound to an environment, or the management secret.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 501},
	}, s.handleGetUsageHistory)

	RegisterTypedOp(api, OpMeta{
		ID: "get-project-costs", Method: http.MethodGet, Path: "/v1/usage/projects",
		Summary: "Get project costs", Description: "Returns the run cost of each project in an organization over a date range. reported_cost_microusd is what runs reported they spent themselves, kept apart from the run cost. It needs an organization key that is not bound to an environment, or the management secret.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 501},
	}, s.handleGetProjectCosts)

	RegisterTypedOp(api, OpMeta{
		ID: "get-anomaly-alerts", Method: http.MethodGet, Path: "/v1/usage/anomalies",
		Summary: "Get anomaly alerts", Description: "Returns cost spike alerts for an organization based on its configured thresholds. An alert of kind spend is about the run cost; one of kind reported_cost is about what runs reported they spent themselves. The two are judged separately and can both be present. It needs an organization key that is not bound to an environment, or the management secret.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 501},
	}, s.handleGetAnomalyAlerts)

	RegisterTypedOp(api, OpMeta{
		ID: "export-usage", Method: http.MethodGet, Path: "/v1/usage/export",
		Summary: "Export usage data", Description: "Exports the daily run cost of an organization as CSV with the columns date, project, runs, orchestration_cost_usd, total_usd, and reported_cost_usd. reported_cost_usd is what runs reported they spent themselves and is not part of total_usd. It needs an organization key that is not bound to an environment, or the management secret.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 413, 500, 501},
	}, s.handleExportUsage)

	RegisterTypedOp(api, OpMeta{
		ID: "get-usage-meters", Method: http.MethodGet, Path: "/v1/usage/meters",
		Summary: "Get usage meters", Description: "Returns a project's meter totals and daily amounts over a UTC date range, and where it stands against its configured limits.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 501, 503},
	}, s.handleGetUsageMeters)

	RegisterTypedOp(api, OpMeta{
		ID: "get-project-budget", Method: http.MethodGet, Path: "/v1/project-budget",
		Summary: "Get project budget", Description: "Returns the project's monthly cost budget and this month's spend. The month begins in the project's timezone. monthly_budget_microusd is -1 when there is no budget. budget_action is reject, notify, or hold. Breaking change: a budget stored as block now reads back as reject.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 501},
	}, s.handleGetProjectBudget)

	RegisterTypedOp(api, OpMeta{
		ID: "update-project-budget", Method: http.MethodPut, Path: "/v1/project-budget",
		Summary: "Update project budget", Description: "Sets or removes the project's monthly cost budget. The action is block, hold, or warn; reject and notify are accepted as block and warn. Breaking changes: only a budget_microusd of -1 removes the budget, and any other negative value is rejected with 400; a budget_microusd of 0 allows nothing, so with reject it refuses every run; block reads back as reject.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 501},
	}, s.handleUpdateProjectBudget)

	registerCostBudgetOps(api, s)
	registerWorkflowOps(api, s)

	RegisterTypedOp(api, OpMeta{
		ID: "get-anomaly-config", Method: http.MethodGet, Path: "/v1/anomaly-config",
		Summary: "Get anomaly detection config", Description: "Returns the cost spike thresholds of an organization and the smallest daily amount that can raise an alert. It needs an organization key that is not bound to an environment, or the management secret.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 501},
	}, s.handleGetAnomalyConfig)

	RegisterTypedOp(api, OpMeta{
		ID: "update-anomaly-config", Method: http.MethodPut, Path: "/v1/anomaly-config",
		Summary: "Update anomaly detection config", Description: "Sets the cost spike thresholds of an organization and, optionally, the smallest daily amount that can raise an alert. It needs an organization key that is not bound to an environment, or the management secret. An X-Project-Id sent with the management secret must name a project of the organization.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 501},
	}, s.handleUpdateAnomalyConfig)

	// -- Projects --
	RegisterTypedOp(api, OpMeta{
		ID: "create-project", Method: http.MethodPost, Path: "/v1/projects",
		Summary: "Create a project", Description: "Creates a new project within an organization.",
		Tags: []string{tagProjects}, Security: []map[string][]string{{"internalSecret": {}}}, Errors: []int{400, 401, 403, 409, 429, 500},
	}, s.handleCreateProject)

	RegisterTypedOp(api, OpMeta{
		ID: "list-projects", Method: http.MethodGet, Path: "/v1/projects",
		Summary: "List projects", Description: "Returns the projects of an organization. Requires projects:read on an organization key that is not bound to an environment, or the management secret.",
		Tags: []string{tagProjects}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleListProjects)

	RegisterTypedOp(api, OpMeta{
		ID: "get-project", Method: http.MethodGet, Path: "/v1/projects/{projectID}",
		Summary: "Get a project", Description: "Returns a project. A key reads its own project; an organization key that is not bound to an environment also reads the others of its organization.",
		Tags: []string{tagProjects}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleGetProject)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-project", Method: http.MethodDelete, Path: "/v1/projects/{projectID}",
		Summary: "Delete a project", Description: "Deletes a project. It can be created again with the same slug for 30 days. A project with active runs or a suspended project is refused.",
		Tags: []string{tagProjects}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleDeleteProject)

	RegisterTypedOp(api, OpMeta{
		ID: "suspend-project", Method: http.MethodPut, Path: "/v1/projects/{projectID}/suspension",
		Summary: "Suspend a project", Description: "Refuses changes and new work in the project until it is resumed. Requires the internal secret.",
		Tags: []string{tagProjects}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleSuspendProject)

	RegisterTypedOp(api, OpMeta{
		ID: "resume-project", Method: http.MethodDelete, Path: "/v1/projects/{projectID}/suspension",
		Summary: "Resume a suspended project", Description: "Lifts a suspension. Requires the internal secret.",
		Tags: []string{tagProjects}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleResumeProject)

	RegisterTypedOp(api, OpMeta{
		ID: "get-project-settings", Method: http.MethodGet, Path: "/v1/projects/{projectID}/settings",
		Summary: "Get project settings", Description: "Returns the current settings for a project.",
		Tags: []string{tagProjects}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleGetProjectSettings)

	RegisterTypedOp(api, OpMeta{
		ID: "update-project-settings", Method: http.MethodPut, Path: "/v1/projects/{projectID}/settings",
		Summary: "Update project settings", Description: "Updates the settings for a project. It needs projects:manage.",
		Tags: []string{tagProjects}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleUpdateProjectSettings)

	// -- Jobs --
	RegisterTypedOp(api, OpMeta{
		ID: "create-job", Method: http.MethodPost, Path: "/v1/jobs",
		Summary: "Create a job", Description: "Creates a new job with the specified endpoint and configuration.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateJob)

	RegisterTypedOp(api, OpMeta{
		ID: "list-jobs", Method: http.MethodGet, Path: "/v1/jobs",
		Summary: "List jobs", Description: "Returns a paginated list of jobs in the current project.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListJobs)

	RegisterTypedOp(api, OpMeta{
		ID: "batch-create-jobs", Method: http.MethodPost, Path: "/v1/jobs/batch",
		Summary: "Batch create jobs", Description: "Creates multiple jobs in a single request.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleBatchCreateJobs)

	RegisterTypedOp(api, OpMeta{
		ID: "batch-enable-jobs", Method: http.MethodPost, Path: "/v1/jobs/batch-enable",
		Summary: "Batch enable jobs", Description: "Enables multiple jobs in a single request.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleBatchEnableJobs)

	RegisterTypedOp(api, OpMeta{
		ID: "batch-disable-jobs", Method: http.MethodPost, Path: "/v1/jobs/batch-disable",
		Summary: "Batch disable jobs", Description: "Disables multiple jobs in a single request.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleBatchDisableJobs)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job", Method: http.MethodGet, Path: routeJobsJobID,
		Summary: "Get a job", Description: "Returns details of a specific job.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetJob)

	RegisterTypedOp(api, OpMeta{
		ID: "update-job", Method: http.MethodPatch, Path: routeJobsJobID,
		Summary: "Update a job", Description: "Updates an existing job's configuration.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleUpdateJob)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-job", Method: http.MethodDelete, Path: routeJobsJobID,
		Summary: "Delete a job", Description: "Permanently deletes a job and all its associated data.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleDeleteJob)

	RegisterTypedOp(api, OpMeta{
		ID: "trigger-job", Method: http.MethodPost, Path: "/v1/jobs/{jobID}/trigger",
		Summary: "Trigger a job", Description: "Triggers immediate execution of a job. With object storage, a payload over 256 KB and up to 10 MB is stored as a large value and the run holds payload_ref; a larger one answers 413.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 413, 429, 500, 503},
	}, s.handleTriggerJob)

	RegisterTypedOp(api, OpMeta{
		ID: "bulk-trigger-job", Method: http.MethodPost, Path: "/v1/jobs/{jobID}/trigger/bulk",
		Summary: "Bulk trigger a job", Description: "Triggers multiple executions of a job with different payloads. With object storage, each payload over 256 KB is stored as a large value. The whole request keeps the size limit of every request, 1 MB by default.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 413, 429, 500, 503},
	}, s.handleBulkTriggerJob)

	RegisterTypedOp(api, OpMeta{
		ID: "create-job-dependency", Method: http.MethodPost, Path: "/v1/jobs/{jobID}/dependencies",
		Summary: "Create a job dependency", Description: "Creates a dependency relationship between two jobs.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 429, 500},
	}, s.handleCreateJobDependency)

	RegisterTypedOp(api, OpMeta{
		ID: "list-job-dependencies", Method: http.MethodGet, Path: "/v1/jobs/{jobID}/dependencies",
		Summary: "List job dependencies", Description: "Returns all dependencies for a specific job.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListJobDependencies)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-job-dependency", Method: http.MethodDelete, Path: "/v1/jobs/{jobID}/dependencies/{depID}",
		Summary: "Delete a job dependency", Description: "Removes a dependency relationship between two jobs.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleDeleteJobDependency)

	RegisterTypedOp(api, OpMeta{
		ID: "list-job-versions", Method: http.MethodGet, Path: "/v1/jobs/{jobID}/versions",
		Summary: "List job versions", Description: "Returns all versions of a job definition showing configuration history.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListJobVersions)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job-version", Method: http.MethodGet, Path: "/v1/jobs/{jobID}/versions/{versionID}",
		Summary: "Get a job version", Description: "Returns details of a specific job version.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetJobVersion)

	RegisterTypedOp(api, OpMeta{
		ID: "clone-job", Method: http.MethodPost, Path: "/v1/jobs/{jobID}/clone",
		Summary: "Clone a job", Description: "Creates a copy of an existing job with a new name.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleCloneJob)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job-health", Method: http.MethodGet, Path: "/v1/jobs/{jobID}/health",
		Summary: "Get job health", Description: "Returns health metrics for a job including success rate and latency.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetJobHealth)

	RegisterTypedOp(api, OpMeta{
		ID: "pause-job", Method: http.MethodPost, Path: "/v1/jobs/{jobID}/pause",
		Summary: "Pause a job", Description: "Pauses a job, preventing new runs from being dequeued while preserving queue state.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handlePauseJob)

	RegisterTypedOp(api, OpMeta{
		ID: "resume-job", Method: http.MethodPost, Path: "/v1/jobs/{jobID}/resume",
		Summary: "Resume a job", Description: "Resumes a paused job, allowing queued runs to be dequeued immediately.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleResumeJob)

	RegisterTypedOp(api, OpMeta{
		ID: "set-job-endpoint", Method: http.MethodPost, Path: "/v1/jobs/{jobID}/endpoint",
		Summary: "Set job endpoint", Description: "Sets the HTTP endpoint URL for a job and generates a fresh HMAC signing secret. SSRF-safe: private/loopback addresses are rejected at registration time.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleSetJobEndpoint)

	RegisterTypedOp(api, OpMeta{
		ID: "verify-job-endpoint", Method: http.MethodPost, Path: "/v1/jobs/{jobID}/endpoint/verify",
		Summary: "Verify job endpoint", Description: "Sends a signed HMAC test ping to the job's configured endpoint URL and returns the outcome.",
		Tags: []string{tagJobs}, Security: bearerSecurity, Errors: []int{400, 401, 404, 429, 500},
	}, s.handleVerifyJobEndpoint)

	// -- Job Groups --
	RegisterTypedOp(api, OpMeta{
		ID: "create-job-group", Method: http.MethodPost, Path: "/v1/job-groups",
		Summary: "Create a job group", Description: "Creates a new group for organizing related jobs.",
		Tags: []string{tagJobGroups}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateJobGroup)

	RegisterTypedOp(api, OpMeta{
		ID: "list-job-groups", Method: http.MethodGet, Path: "/v1/job-groups",
		Summary: "List job groups", Description: "Returns all job groups in the current project.",
		Tags: []string{tagJobGroups}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListJobGroups)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job-group", Method: http.MethodGet, Path: routeJobGroupsGroupID,
		Summary: "Get a job group", Description: "Returns details of a specific job group.",
		Tags: []string{tagJobGroups}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetJobGroup)

	RegisterTypedOp(api, OpMeta{
		ID: "update-job-group", Method: http.MethodPatch, Path: routeJobGroupsGroupID,
		Summary: "Update a job group", Description: "Updates an existing job group's name or configuration.",
		Tags: []string{tagJobGroups}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleUpdateJobGroup)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-job-group", Method: http.MethodDelete, Path: routeJobGroupsGroupID,
		Summary: "Delete a job group", Description: "Permanently deletes a job group. Jobs in the group are not deleted.",
		Tags: []string{tagJobGroups}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleDeleteJobGroup)

	RegisterTypedOp(api, OpMeta{
		ID: "list-jobs-by-group", Method: http.MethodGet, Path: "/v1/job-groups/{groupID}/jobs",
		Summary: "List jobs in a group", Description: "Returns all jobs belonging to a specific job group.",
		Tags: []string{tagJobGroups}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListJobsByGroup)

	RegisterTypedOp(api, OpMeta{
		ID: "pause-all-jobs-by-group", Method: http.MethodPost, Path: "/v1/job-groups/{groupID}/pause-all",
		Summary: "Pause all jobs in a group", Description: "Pauses all jobs belonging to a specific job group.",
		Tags: []string{tagJobGroups}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handlePauseAllJobsByGroup)

	RegisterTypedOp(api, OpMeta{
		ID: "resume-all-jobs-by-group", Method: http.MethodPost, Path: "/v1/job-groups/{groupID}/resume-all",
		Summary: "Resume all jobs in a group", Description: "Resumes all paused jobs belonging to a specific job group.",
		Tags: []string{tagJobGroups}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleResumeAllJobsByGroup)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job-group-stats", Method: http.MethodGet, Path: "/v1/job-groups/{groupID}/stats",
		Summary: "Get job group statistics", Description: "Returns aggregate statistics for all jobs in a group.",
		Tags: []string{tagJobGroups}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleGetJobGroupStats)

	// -- Bundles --
	RegisterTypedOp(api, OpMeta{
		ID: "check-bundle", Method: http.MethodPost, Path: "/v1/bundles/check",
		Summary: "Check a bundle", Description: "Compares a bundle with the project and returns what an apply would create, update and leave alone, with a checksum that names the result. Writes nothing. Needs jobs:read, and the read permission of every kind of resource in the bundle. A key bound to one environment is refused.",
		Tags: []string{tagBundles}, Security: bearerSecurity, Errors: []int{400, 401, 403, 409, 413, 422, 429, 500},
	}, s.handleCheckBundle)

	RegisterTypedOp(api, OpMeta{
		ID: "apply-bundle", Method: http.MethodPost, Path: "/v1/bundles/apply",
		Summary: "Apply a bundle", Description: "Writes every change of a bundle, or none when one is refused. Takes the checksum of a check, and answers 409 when the project or the bundle changed since. Nothing is deleted. Needs jobs:write, the read and write permission of every kind of resource in the bundle, and secrets:write to set a variable or to change the endpoint of a job that has secrets. A key bound to one environment is refused. A repeated request with the same Idempotency-Key returns the first answer.",
		Tags: []string{tagBundles}, Security: bearerSecurity, Errors: []int{400, 401, 403, 409, 413, 422, 429, 500, 503},
	}, s.handleApplyBundle)

	// -- Environments --
	RegisterTypedOp(api, OpMeta{
		ID: "create-environment", Method: http.MethodPost, Path: "/v1/environments",
		Summary: "Create an environment", Description: "Creates a new environment for isolating job configurations.",
		Tags: []string{tagEnvironments}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateEnvironment)

	RegisterTypedOp(api, OpMeta{
		ID: "list-environments", Method: http.MethodGet, Path: "/v1/environments",
		Summary: "List environments", Description: "Returns all environments in the current project.",
		Tags: []string{tagEnvironments}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListEnvironments)

	RegisterTypedOp(api, OpMeta{
		ID: "get-environment", Method: http.MethodGet, Path: routeEnvironmentsEnvID,
		Summary: "Get an environment", Description: "Returns details of a specific environment.",
		Tags: []string{tagEnvironments}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetEnvironment)

	RegisterTypedOp(api, OpMeta{
		ID: "update-environment", Method: http.MethodPatch, Path: routeEnvironmentsEnvID,
		Summary: "Update an environment", Description: "Updates an existing environment's configuration.",
		Tags: []string{tagEnvironments}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleUpdateEnvironment)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-environment", Method: http.MethodDelete, Path: routeEnvironmentsEnvID,
		Summary: "Delete an environment", Description: "Permanently deletes an environment.",
		Tags: []string{tagEnvironments}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500},
	}, s.handleDeleteEnvironment)

	RegisterTypedOp(api, OpMeta{
		ID: "get-resolved-variables", Method: http.MethodGet, Path: "/v1/environments/{envID}/variables",
		Summary: "Get resolved variables", Description: "Returns the resolved environment variables with inheritance applied.",
		Tags: []string{tagEnvironments}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleGetResolvedVariables)

	RegisterTypedOp(api, OpMeta{
		ID: "archive-environment", Method: http.MethodPost, Path: "/v1/environments/{envID}/archive",
		Summary: "Archive an environment", Description: "Pauses the jobs of the environment and keeps them paused. Runs that have started finish.",
		Tags: []string{tagEnvironments}, Security: bearerSecurity, Errors: []int{401, 403, 404, 409, 500},
	}, s.handleArchiveEnvironment)

	RegisterTypedOp(api, OpMeta{
		ID: "unarchive-environment", Method: http.MethodPost, Path: "/v1/environments/{envID}/unarchive",
		Summary: "Unarchive an environment", Description: "Brings an archived environment back and resumes the jobs that archiving paused.",
		Tags: []string{tagEnvironments}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500},
	}, s.handleUnarchiveEnvironment)

	// -- Admin DLQ --
	RegisterTypedOp(api, OpMeta{
		ID: "admin-list-dlq", Method: http.MethodGet, Path: "/v1/admin/dlq",
		Summary: "List dead-letter runs (admin)", Description: "Admin-only paginated listing of dead-letter runs with optional job_id and masked filters. Hidden runs are in it only for a caller with dlq:replay, and masked=true answers 403 without it.",
		Tags: []string{tagAdminDLQ}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleAdminListDLQ)

	RegisterTypedOp(api, OpMeta{
		ID: "admin-replay-dlq", Method: http.MethodPost, Path: "/v1/admin/dlq/{run_id}/replay",
		Summary: "Replay a dead-letter run (admin)", Description: "Re-enqueues a dead-letter run via the admin path and records an audit event. Requires the dlq:replay scope.",
		Tags: []string{tagAdminDLQ}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleAdminReplayDLQ)

	RegisterTypedOp(api, OpMeta{
		ID: "admin-unmask-dlq", Method: http.MethodPost, Path: "/v1/admin/dlq/{run_id}/unmask",
		Summary: "Unmask a dead-letter run (admin)", Description: "Clears visible_until on a dead-letter run so it is no longer hidden by the caps or the age limit of the queue. A hidden run answers 404 everywhere else. Requires the dlq:replay scope.",
		Tags: []string{tagAdminDLQ}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleAdminUnmaskDLQ)

	RegisterTypedOp(api, OpMeta{
		ID: "admin-purge-dlq", Method: http.MethodPost, Path: "/v1/admin/dlq/{run_id}/purge",
		Summary: "Purge a dead-letter run (admin)", Description: "Hard-deletes a dead-letter run. Requires the dlq:purge scope.",
		Tags: []string{tagAdminDLQ}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleAdminPurgeDLQ)

	// -- Runs --
	RegisterTypedOp(api, OpMeta{
		ID: "list-runs", Method: http.MethodGet, Path: "/v1/runs",
		Summary: "List runs", Description: "Returns a paginated list of job runs.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "list-dead-letter-runs", Method: http.MethodGet, Path: "/v1/runs/dlq",
		Summary: "List dead-letter queue runs", Description: "Returns runs that have exhausted all retry attempts. Hidden runs are in it only for a caller with dlq:replay.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListDeadLetterRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "bulk-replay-dead-letter-runs", Method: http.MethodPost, Path: "/v1/runs/bulk-dlq-replay",
		Summary: "Bulk replay dead-letter runs", Description: "Replays multiple runs from the dead-letter queue.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleBulkReplayDeadLetterRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "bulk-cancel-runs", Method: http.MethodPost, Path: "/v1/runs/bulk-cancel",
		Summary: "Bulk cancel runs", Description: "Cancels multiple runs matching the provided IDs. A workflow run is not canceled here: its result is failed and names the workflow run route that cancels it.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleBulkCancelRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "bulk-cancel-all-runs", Method: http.MethodPost, Path: "/v1/runs/bulk-cancel-all",
		Summary: "Bulk cancel all active runs", Description: "Cancels the active runs in the current project that match the filter, at most 10,000. has_more is true when the call stopped at that limit: send it again until it is false. Workflow runs are left out: the workflow run route cancels each.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleBulkCancelAll)

	RegisterTypedOp(api, OpMeta{
		ID: "bulk-replay-runs", Method: http.MethodPost, Path: "/v1/runs/bulk-replay",
		Summary: "Bulk replay runs", Description: "Replays multiple runs matching the provided IDs.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleBulkReplayRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "get-run", Method: http.MethodGet, Path: "/v1/runs/{runID}",
		Summary: "Get a run", Description: "Returns details of a specific job run.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleGetRun)

	RegisterTypedOp(api, OpMeta{
		ID: "cancel-run", Method: http.MethodDelete, Path: "/v1/runs/{runID}",
		Summary: "Cancel a run", Description: "Cancels a queued or executing run. A workflow run is refused with 409: cancel it with POST /v1/workflow-runs/{runID}/cancel.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleCancelRun)

	RegisterTypedOp(api, OpMeta{
		ID: "replay-run", Method: http.MethodPost, Path: "/v1/runs/{runID}/replay",
		Summary: "Replay a run", Description: "Creates a new run with the same configuration as the original. A workflow run is refused with 409: replay it with POST /v1/workflows/runs/{runID}/replay.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleReplayRun)

	RegisterTypedOp(api, OpMeta{
		ID: "replay-dead-letter-run", Method: http.MethodPost, Path: "/v1/runs/{runID}/dlq-replay",
		Summary: "Replay a dead-letter run", Description: "Replays a single run from the dead-letter queue. A workflow run is refused with 409: replay it with POST /v1/workflows/runs/{runID}/replay.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleReplayDeadLetterRun)

	RegisterTypedOp(api, OpMeta{
		ID: "list-child-runs", Method: http.MethodGet, Path: "/v1/runs/{runID}/children",
		Summary: "List child runs", Description: "Returns all child runs spawned by the specified run.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListChildRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "list-run-events", Method: http.MethodGet, Path: "/v1/runs/{runID}/events",
		Summary: "List run events", Description: "Returns the event log for a specific run.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListRunEvents)

	RegisterTypedOp(api, OpMeta{
		ID: "list-run-checkpoints", Method: http.MethodGet, Path: "/v1/runs/{runID}/checkpoints",
		Summary: "List run checkpoints", Description: "Returns all checkpoints saved during a run's execution.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListRunCheckpoints)

	RegisterTypedOp(api, OpMeta{
		ID: "list-run-outputs", Method: http.MethodGet, Path: "/v1/runs/{runID}/outputs",
		Summary: "List run outputs", Description: "Returns all structured outputs produced by a run.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListRunOutputs)

	RegisterTypedOp[GetDebugBundleInput, GetDebugBundleOutput](api, OpMeta{
		ID: "get-debug-bundle", Method: http.MethodGet, Path: "/v1/runs/{runID}/debug-bundle",
		Summary: "Get debug bundle", Description: "Returns what is stored of a job, workflow or pipeline run, read in one moment and in time order. A part that does not hold everything is named in truncated. The bundle of a pipeline run also needs pipelines:read. Secrets, query values of URLs, header values, error texts and the hidden fields of the project settings are replaced by hashes. No parameter turns this off. Support staff read it with the key of a support grant, and get hashes of payloads, outputs, keys, tag values and URL paths too, unless the grant allows values.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, nil)

	RegisterTypedOp(api, OpMeta{
		ID: "set-debug-mode", Method: http.MethodPost, Path: "/v1/runs/{runID}/debug",
		Summary: "Set debug mode", Description: "Turns debug mode of a run on or off. A run in debug mode also stores the resource samples its code reports and an event for the start of each attempt. A run that has ended can be changed too: its debug bundle then says that capture started late.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleSetDebugMode)

	RegisterTypedOp(api, OpMeta{
		ID: "list-run-lineage", Method: http.MethodGet, Path: "/v1/runs/{runID}/lineage",
		Summary: "List run lineage", Description: "Returns the parent-child lineage tree for a run.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListRunLineage)

	RegisterTypedOp(api, OpMeta{
		ID: "get-run-dependency-status", Method: http.MethodGet, Path: "/v1/runs/{runID}/dependency-status",
		Summary: "Get run dependency status", Description: "Returns the status of all dependencies for a run.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetRunDependencyStatus)

	RegisterTypedOp(api, OpMeta{
		ID: "reset-idempotency-key", Method: http.MethodDelete, Path: "/v1/runs/{runID}/idempotency-key",
		Summary: "Reset idempotency key", Description: "Clears the idempotency key for a run, allowing re-triggering.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleResetIdempotencyKey)

	RegisterTypedOp(api, OpMeta{
		ID: "reschedule-run", Method: http.MethodPost, Path: "/v1/runs/{runID}/reschedule",
		Summary: "Reschedule a run", Description: "Reschedules a queued run to execute at a different time. The new start and payload are held to what a trigger accepts: a start in the past or more than 30 days ahead, or a payload that breaks the schema of the run's job version, answers 400. A workflow run answers 409.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleRescheduleRun)

	RegisterTypedOp(api, OpMeta{
		ID: "pause-run", Method: http.MethodPost, Path: "/v1/runs/{runID}/pause",
		Summary: "Pause a run", Description: "Pauses an executing run at the next safe checkpoint. A workflow run is refused with 409: pause it with POST /v1/workflow-runs/{runID}/pause.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handlePauseRun)

	RegisterTypedOp(api, OpMeta{
		ID: "resume-run", Method: http.MethodPost, Path: "/v1/runs/{runID}/resume",
		Summary: "Resume a run", Description: "Resumes a paused run from its last checkpoint. A workflow run is refused with 409: resume it with POST /v1/workflow-runs/{runID}/resume.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleResumeRun)

	RegisterTypedOp(api, OpMeta{
		ID: "restart-run", Method: http.MethodPost, Path: "/v1/runs/{runID}/restart",
		Summary: "Restart a run", Description: "Restarts a run from the beginning, discarding current progress. A workflow run answers 409.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleRestartRun)

	RegisterTypedOp(api, OpMeta{
		ID: "list-run-state", Method: http.MethodGet, Path: "/v1/runs/{runID}/state",
		Summary: "List run state", Description: "Returns all key-value pairs in the run's state store.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListRunState)

	RegisterTypedOp(api, OpMeta{
		ID: "list-run-resources", Method: http.MethodGet, Path: "/v1/runs/{runID}/resources",
		Summary: "List run resources", Description: "Returns resource utilization snapshots for a run.",
		Tags: []string{tagRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListRunResources)

	// -- Batch Operations --
	RegisterTypedOp(api, OpMeta{
		ID: "list-batch-operations", Method: http.MethodGet, Path: "/v1/batch-operations",
		Summary: "List batch operations", Description: "Returns a paginated list of batch operations and their progress.",
		Tags: []string{"Batch Operations"}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListBatchOperations)

	RegisterTypedOp(api, OpMeta{
		ID: "get-batch-operation", Method: http.MethodGet, Path: "/v1/batch-operations/{batchID}",
		Summary: "Get a batch operation", Description: "Returns details and progress of a specific batch operation.",
		Tags: []string{"Batch Operations"}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetBatchOperation)

	// -- Workers --
	RegisterTypedOp(api, OpMeta{
		ID: "list-workers", Method: http.MethodGet, Path: "/v1/workers",
		Summary: "List workers", Description: "Returns a paginated list of connected and recently-seen workers for the current project.",
		Tags: []string{tagWorkers}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleListWorkers)

	RegisterTypedOp(api, OpMeta{
		ID: "get-worker", Method: http.MethodGet, Path: "/v1/workers/{workerID}",
		Summary: "Get a worker", Description: "Returns details of a specific worker. Returns 404 for workers in other projects to avoid existence leaks.",
		Tags: []string{tagWorkers}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleGetWorker)

	RegisterTypedOp(api, OpMeta{
		ID: "force-disconnect-worker", Method: http.MethodDelete, Path: "/v1/workers/{workerID}",
		Summary: "Force-disconnect a worker", Description: "Publishes a disconnect signal to the owning replica and waits for worker-plane acknowledgement. Returns 503 with Retry-After if the disconnect is still pending. Returns 404 for workers in other projects.",
		Tags: []string{tagWorkers}, Security: bearerSecurity, Errors: []int{401, 404, 500, 503},
	}, s.handleDeleteWorker)

	RegisterTypedOp(api, OpMeta{
		ID: "list-worker-tasks", Method: http.MethodGet, Path: "/v1/workers/{workerID}/tasks",
		Summary: "List worker tasks", Description: "Returns a paginated list of run tasks assigned to a specific worker.",
		Tags: []string{tagWorkers}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListWorkerTasks)

	// -- Webhooks (legacy top-level routes) --
	RegisterTypedOp(api, OpMeta{
		ID: "list-webhook-deliveries-legacy", Method: http.MethodGet, Path: "/v1/webhook-deliveries",
		Summary: "List webhook deliveries (legacy)", Description: "Returns a paginated list of webhook delivery attempts. Legacy endpoint, prefer /v1/webhooks/deliveries.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListWebhookDeliveries)

	// Registered manually (not via RegisterTypedOp) because the handler's input
	// struct declares both DeliveryID and ID to support two path variants. Using
	// RegisterTypedOp would leak the wrong parameter into each route's spec.
	huma.Register(api, huma.Operation{
		OperationID: "retry-webhook-delivery-legacy",
		Method:      http.MethodPost,
		Path:        "/v1/webhook-deliveries/{deliveryID}/retry",
		Summary:     "Retry a webhook delivery (legacy)",
		Description: "Retries a failed webhook delivery. Legacy endpoint, prefer /v1/webhooks/deliveries/{id}/retry.",
		Tags:        []string{tagWebhooks},
		Security:    bearerSecurity,
		Errors:      []int{400, 401, 404, 409, 500},
	}, func(_ context.Context, _ *struct {
		DeliveryID string `path:"deliveryID" doc:"Webhook delivery ID" example:"whd_01HX8BQNP4"`
	}) (*struct {
		Body *domain.WebhookDelivery
	}, error,
	) {
		return nil, nil //nolint:nilnil // doc-only stub
	})

	// -- Webhooks --
	RegisterTypedOp(api, OpMeta{
		ID: "test-webhook", Method: http.MethodPost, Path: "/v1/webhooks/test",
		Summary: "Test a webhook", Description: "Sends a test payload to a webhook URL to verify connectivity.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleTestWebhook)

	RegisterTypedOp(api, OpMeta{
		ID: "list-webhook-deliveries", Method: http.MethodGet, Path: "/v1/webhooks/deliveries",
		Summary: "List webhook deliveries", Description: "Returns a paginated list of webhook delivery attempts.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListWebhookDeliveries)

	RegisterTypedOp(api, OpMeta{
		ID: "get-webhook-delivery", Method: http.MethodGet, Path: "/v1/webhooks/deliveries/{id}",
		Summary: "Get a webhook delivery", Description: "Returns details of a specific webhook delivery attempt.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetWebhookDelivery)

	huma.Register(api, huma.Operation{
		OperationID: "retry-webhook-delivery",
		Method:      http.MethodPost,
		Path:        "/v1/webhooks/deliveries/{id}/retry",
		Summary:     "Retry a webhook delivery",
		Description: "Retries a failed webhook delivery attempt.",
		Tags:        []string{tagWebhooks},
		Security:    bearerSecurity,
		Errors:      []int{400, 401, 404, 409, 500},
	}, func(_ context.Context, _ *struct {
		ID string `path:"id" doc:"Webhook delivery ID" example:"whd_01HX8BQNP4"`
	}) (*struct {
		Body *domain.WebhookDelivery
	}, error,
	) {
		return nil, nil //nolint:nilnil // doc-only stub
	})

	RegisterTypedOp(api, OpMeta{
		ID: "replay-webhook-delivery", Method: http.MethodPost, Path: "/v1/webhooks/deliveries/{id}/replay",
		Summary: "Replay a webhook delivery", Description: "Replays a webhook delivery with the original payload.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleReplayWebhookDelivery)

	RegisterTypedOp(api, OpMeta{
		ID: "create-webhook-subscription", Method: http.MethodPost, Path: "/v1/webhooks/subscriptions",
		Summary: "Create a webhook subscription", Description: "Creates a new webhook subscription to receive event notifications. The body of a delivery that an event produced carries its public id in event_id (evt_), its number in seq, which orders the events of one object, and the shape of its payload in version, 1 today. New fields can be added without a new version. A project has at most 100 active subscriptions.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateWebhookSubscription)

	RegisterTypedOp(api, OpMeta{
		ID: "list-webhook-subscriptions", Method: http.MethodGet, Path: "/v1/webhooks/subscriptions",
		Summary: "List webhook subscriptions", Description: "Returns all webhook subscriptions in the current project.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListWebhookSubscriptions)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-webhook-subscription", Method: http.MethodDelete, Path: "/v1/webhooks/subscriptions/{id}",
		Summary: "Delete a webhook subscription", Description: "Removes a webhook subscription and cancels its pending deliveries. A request that is already under way may still arrive, signed.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleDeleteWebhookSubscription)

	RegisterTypedOp(api, OpMeta{
		ID: "rotate-webhook-secret", Method: http.MethodPost, Path: "/v1/webhooks/subscriptions/{id}/rotate-secret",
		Summary: "Rotate webhook signing secret", Description: "Rotates the HMAC signing secret for a webhook subscription with a grace period during which both old and new signatures are sent.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleRotateWebhookSecret)

	RegisterTypedOp(api, OpMeta{
		ID: "test-webhook-subscription", Method: http.MethodPost, Path: "/v1/webhooks/subscriptions/{id}/test",
		Summary: "Test a webhook subscription", Description: "Sends a test payload to a saved subscription's stored URL, signed with its signing secret.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 429, 500},
	}, s.handleTestWebhookSubscription)

	RegisterTypedOp(api, OpMeta{
		ID: "get-webhook-url-review", Method: http.MethodGet, Path: "/v1/webhooks/url-review",
		Summary: "Get the webhook URL review", Description: "Returns whether the project reviews new webhook URLs, and the URLs whose deliveries wait for an approval. Requires the webhooks:read scope and a key that is not bound to an environment.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleGetWebhookURLReview)

	RegisterTypedOp(api, OpMeta{
		ID: "set-webhook-url-review", Method: http.MethodPut, Path: "/v1/webhooks/url-review",
		Summary: "Turn the webhook URL review on or off", Description: "With the review on, a delivery to a new or changed webhook URL waits until a project admin approves the URL. It covers the URLs of subscriptions, jobs, waits and pipeline steps. Turning it on approves the URLs in use. Turning it off sends what waits and forgets the approvals. Requires the projects:manage scope and a key that is not bound to an environment.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleSetWebhookURLReview)

	RegisterTypedOp(api, OpMeta{
		ID: "approve-webhook-url", Method: http.MethodPost, Path: "/v1/webhooks/url-review/approvals",
		Summary: "Approve a webhook URL", Description: "Approves a URL that deliveries wait for, and sends them. Requires the projects:manage scope and a key that is not bound to an environment.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleApproveWebhookURL)

	RegisterTypedOp(api, OpMeta{
		ID: "get-delivery-pause", Method: http.MethodGet, Path: pathDeliveryPause,
		Summary: "Get the delivery pause", Description: "Returns whether deliveries to customers are paused for every project. Requires the internal secret and no X-Project-Id.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleGetDeliveryPause)

	RegisterTypedOp(api, OpMeta{
		ID: "pause-deliveries", Method: http.MethodPut, Path: pathDeliveryPause,
		Summary: "Pause every delivery", Description: "Stops deliveries to customers in every project. They wait without using attempts. A request that has left is not called back. Requires the internal secret and no X-Project-Id.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handlePauseDeliveries)

	RegisterTypedOp(api, OpMeta{
		ID: "resume-deliveries", Method: http.MethodDelete, Path: pathDeliveryPause,
		Summary: "Resume deliveries", Description: "Lifts the pause. The deliveries that waited are sent, the oldest first. Requires the internal secret and no X-Project-Id.",
		Tags: []string{tagWebhooks}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleResumeDeliveries)

	// -- Notifications --
	RegisterTypedOp(api, OpMeta{
		ID: "create-notification-channel", Method: http.MethodPost, Path: "/v1/notification-channels",
		Summary: "Create a notification channel", Description: "Creates a new notification channel for receiving alerts about job events.",
		Tags: []string{tagNotifications}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateNotificationChannel)

	RegisterTypedOp(api, OpMeta{
		ID: "list-notification-channels", Method: http.MethodGet, Path: "/v1/notification-channels",
		Summary: "List notification channels", Description: "Returns all notification channels in the current project.",
		Tags: []string{tagNotifications}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListNotificationChannels)

	RegisterTypedOp(api, OpMeta{
		ID: "get-notification-channel", Method: http.MethodGet, Path: routeNotificationChannelsChannelID,
		Summary: "Get a notification channel", Description: "Returns details of a specific notification channel.",
		Tags: []string{tagNotifications}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetNotificationChannel)

	RegisterTypedOp(api, OpMeta{
		ID: "update-notification-channel", Method: http.MethodPatch, Path: routeNotificationChannelsChannelID,
		Summary: "Update a notification channel", Description: "Updates an existing notification channel's configuration.",
		Tags: []string{tagNotifications}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleUpdateNotificationChannel)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-notification-channel", Method: http.MethodDelete, Path: routeNotificationChannelsChannelID,
		Summary: "Delete a notification channel", Description: "Permanently deletes a notification channel.",
		Tags: []string{tagNotifications}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleDeleteNotificationChannel)

	RegisterTypedOp(api, OpMeta{
		ID: "list-notification-deliveries", Method: http.MethodGet, Path: "/v1/notification-deliveries",
		Summary: "List notification deliveries", Description: "Returns a paginated list of notification delivery attempts.",
		Tags: []string{tagNotifications}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListNotificationDeliveries)

	// -- Log Drains --
	RegisterTypedOp(api, OpMeta{
		ID: "list-log-drains", Method: http.MethodGet, Path: "/v1/log-drains",
		Summary: "List log drains", Description: "Returns all log drains configured in the current project.",
		Tags: []string{tagLogDrains}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleListLogDrains)

	RegisterTypedOp(api, OpMeta{
		ID: "create-log-drain", Method: http.MethodPost, Path: "/v1/log-drains",
		Summary: "Create a log drain", Description: "Creates a new log drain to forward job execution logs to an external destination. Each line carries the event that ended its run: its public id in event_id (evt_), its number in seq, which orders the events of one object, and the shape of its payload in version, 1 today. Requires a project-wide API key; a key bound to one environment is refused with 403.",
		Tags: []string{tagLogDrains}, Security: bearerSecurity, Errors: []int{400, 401, 403, 409, 429, 500},
	}, s.handleCreateLogDrain)

	RegisterTypedOp(api, OpMeta{
		ID: "get-log-drain", Method: http.MethodGet, Path: routeLogDrainsDrainID,
		Summary: "Get a log drain", Description: "Returns details of a specific log drain.",
		Tags: []string{tagLogDrains}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetLogDrain)

	RegisterTypedOp(api, OpMeta{
		ID: "update-log-drain", Method: http.MethodPatch, Path: routeLogDrainsDrainID,
		Summary: "Update a log drain", Description: "Updates an existing log drain's configuration. Requires a project-wide API key.",
		Tags: []string{tagLogDrains}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleUpdateLogDrain)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-log-drain", Method: http.MethodDelete, Path: routeLogDrainsDrainID,
		Summary: "Delete a log drain", Description: "Permanently deletes a log drain. Requires a project-wide API key.",
		Tags: []string{tagLogDrains}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleDeleteLogDrain)

	// -- API Keys --
	RegisterTypedOp(api, OpMeta{
		ID: "create-api-key", Method: http.MethodPost, Path: routeAPIKeys,
		Summary: "Create an API key", Description: "Creates a new API key for authenticating with the API.",
		Tags: []string{tagAPIKeys}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateAPIKey)

	RegisterTypedOp(api, OpMeta{
		ID: "list-api-keys", Method: http.MethodGet, Path: routeAPIKeys,
		Summary: "List API keys", Description: "Returns the API keys of the current project, or with org_id the keys of an organization. An organization's keys are listed by one of its keys, by the internal secret, or by a signed-in owner or admin, with or without a role in the project.",
		Tags: []string{tagAPIKeys}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleListAPIKeys)

	RegisterTypedOp(api, OpMeta{
		ID: "rotate-api-key", Method: http.MethodPost, Path: "/v1/api-keys/{keyID}/rotate",
		Summary: "Rotate an API key", Description: "Rotates an API key, generating a new secret while keeping the same ID.",
		Tags: []string{tagAPIKeys}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleRotateAPIKey)

	RegisterTypedOp(api, OpMeta{
		ID: "revoke-api-key", Method: http.MethodDelete, Path: "/v1/api-keys/{keyID}",
		Summary: "Revoke an API key", Description: "Permanently revokes an API key, immediately invalidating it.",
		Tags: []string{tagAPIKeys}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleRevokeAPIKey)

	RegisterTypedOp(api, OpMeta{
		ID: "list-expiring-keys", Method: http.MethodGet, Path: "/v1/api-keys/expiring-soon",
		Summary: "List expiring API keys", Description: "Returns API keys that are expiring within the specified number of days.",
		Tags: []string{tagAPIKeys}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleListExpiringKeys)

	// -- Support grants --
	RegisterTypedOp(api, OpMeta{
		ID: "create-support-grant", Method: http.MethodPost, Path: routeSupportGrants,
		Summary: "Create a support grant", Description: "Lets support staff read the debug bundles of the project for at most 72 hours, and nothing else. The answer holds the key, which is shown once. Only an admin of the project who is signed in can make one: API keys are refused. A project has at most 20 open grants. Each read is written to the audit log.",
		Tags: []string{tagSupportGrants}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 422, 429, 500},
	}, s.handleCreateSupportGrant)

	RegisterTypedOp(api, OpMeta{
		ID: "list-support-grants", Method: http.MethodGet, Path: routeSupportGrants,
		Summary: "List support grants", Description: "Returns the support grants of the project, also those that ended, newest first. Requires the * permission.",
		Tags: []string{tagSupportGrants}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleListSupportGrants)

	RegisterTypedOp(api, OpMeta{
		ID: "revoke-support-grant", Method: http.MethodDelete, Path: "/v1/support-grants/{grantID}",
		Summary: "Revoke a support grant", Description: "Ends a support grant at once. Requires the * permission.",
		Tags: []string{tagSupportGrants}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleRevokeSupportGrant)

	// -- CLI Auth (approve) --
	RegisterTypedOp(api, OpMeta{
		ID: "approve-device-code", Method: http.MethodPost, Path: "/v1/cli/device-codes/approve",
		Summary: "Approve a device code", Description: "Approves a pending device code, authorizing the CLI session.",
		Tags: []string{tagCLIAuth}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleApproveDeviceCode)

	// -- Stats --
	RegisterTypedOp(api, OpMeta{
		ID: "get-stats", Method: http.MethodGet, Path: "/v1/stats",
		Summary: "Get project statistics", Description: "Returns aggregate statistics for the current project including job and run counts.",
		Tags: []string{"Stats"}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleStats)

	RegisterTypedOp(api, OpMeta{
		ID: "create-sse-token", Method: http.MethodPost, Path: "/v1/sse-token",
		Summary: "Create SSE token", Description: "Issues a short-lived JWT for use as a query-param token in SSE endpoints.",
		Tags: []string{"Authentication"}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleCreateSSEToken)

	// -- Analytics --
	RegisterTypedOp(api, OpMeta{
		ID: "get-performance-analytics", Method: http.MethodGet, Path: "/v1/analytics/performance",
		Summary: "Get performance analytics", Description: "Returns job execution performance metrics including p50/p95/p99 latencies.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleGetPerformanceAnalytics)

	RegisterTypedOp(api, OpMeta{
		ID: "get-cost-analytics", Method: http.MethodGet, Path: "/v1/analytics/costs",
		Summary: "Get cost analytics", Description: "Returns cost analytics for the current month.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleGetCostAnalytics)

	RegisterTypedOp(api, OpMeta{
		ID: "get-cost-trends", Method: http.MethodGet, Path: "/v1/analytics/costs/trends",
		Summary: "Get cost trends", Description: "Returns cost trend data over time for identifying spending patterns.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500, 503, 504},
	}, s.handleGetCostTrends)

	RegisterTypedOp(api, OpMeta{
		ID: "get-top-costs", Method: http.MethodGet, Path: "/v1/analytics/costs/top",
		Summary: "Get top cost contributors", Description: "Returns the jobs contributing most to overall costs.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleGetTopCosts)

	RegisterTypedOp(api, OpMeta{
		ID: "get-approval-stats", Method: http.MethodGet, Path: "/v1/analytics/approvals",
		Summary: "Get approval statistics", Description: "Returns statistics about pipeline approval steps including wait times.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleGetApprovalStats)

	RegisterTypedOp(api, OpMeta{
		ID: "get-cost-insights", Method: http.MethodGet, Path: "/v1/analytics/cost-insights",
		Summary: "Get cost insights", Description: "Returns actionable insights for reducing costs based on usage patterns.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleGetCostInsights)

	RegisterTypedOp(api, OpMeta{
		ID: "get-run-timeline", Method: http.MethodGet, Path: "/v1/analytics/runs/timeline",
		Summary: "Get run timeline", Description: "Returns time-series data of run executions bucketed by interval.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleRunTimeline)

	RegisterTypedOp(api, OpMeta{
		ID: "get-run-duration-distribution", Method: http.MethodGet, Path: "/v1/analytics/runs/duration-distribution",
		Summary: "Get run duration distribution", Description: "Returns a histogram of run durations across percentile buckets.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleRunDurationDistribution)

	RegisterTypedOp(api, OpMeta{
		ID: "get-run-failure-reasons", Method: http.MethodGet, Path: "/v1/analytics/runs/failure-reasons",
		Summary: "Get run failure reasons", Description: "Returns the most common failure reasons across runs.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleRunFailureReasons)

	RegisterTypedOp(api, OpMeta{
		ID: "get-run-summary", Method: http.MethodGet, Path: "/v1/analytics/runs/summary",
		Summary: "Get run summary", Description: "Returns aggregate summary statistics for runs in the specified period.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleRunSummary)

	RegisterTypedOp(api, OpMeta{
		ID: "get-runs-by-trigger", Method: http.MethodGet, Path: "/v1/analytics/runs/by-trigger",
		Summary: "Get runs by trigger type", Description: "Returns run counts grouped by trigger type (cron, API, event, webhook).",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500, 503, 504},
	}, s.handleRunsByTrigger)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job-comparison", Method: http.MethodGet, Path: "/v1/analytics/jobs/comparison",
		Summary: "Get job comparison", Description: "Returns side-by-side performance comparison across jobs.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleJobComparison)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job-reliability", Method: http.MethodGet, Path: "/v1/analytics/jobs/reliability",
		Summary: "Get job reliability", Description: "Returns reliability metrics (success rate, MTTR, MTBF) for jobs.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleJobReliability)

	RegisterTypedOp(api, OpMeta{
		ID: "get-runs-by-version", Method: http.MethodGet, Path: "/v1/analytics/jobs/by-version",
		Summary: "Get runs by job version", Description: "Returns run metrics grouped by job version to track version performance.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleRunsByVersion)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job-cost-ranking", Method: http.MethodGet, Path: "/v1/analytics/jobs/cost-ranking",
		Summary: "Get job cost ranking", Description: "Returns jobs ranked by total cost in the specified period.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleJobCostRanking)

	RegisterTypedOp(api, OpMeta{
		ID: "get-top-failing-jobs", Method: http.MethodGet, Path: "/v1/analytics/jobs/top-failing",
		Summary: "Get top failing jobs", Description: "Returns jobs with the highest failure rates in the specified period.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleTopFailingJobs)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job-history", Method: http.MethodGet, Path: "/v1/analytics/jobs/{jobID}/history",
		Summary: "Get job execution history", Description: "Returns historical execution data for a specific job.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleJobHistory)

	RegisterTypedOp(api, OpMeta{
		ID: "get-tag-summary", Method: http.MethodGet, Path: "/v1/analytics/tags/summary",
		Summary: "Get tag summary", Description: "Returns aggregate metrics grouped by tag for resource categorization.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleTagSummary)

	RegisterTypedOp(api, OpMeta{
		ID: "get-top-failing-tags", Method: http.MethodGet, Path: "/v1/analytics/tags/top-failing",
		Summary: "Get top failing tags", Description: "Returns tags associated with the highest failure rates.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleTopFailingTags)

	RegisterTypedOp(api, OpMeta{
		ID: "get-tag-cost", Method: http.MethodGet, Path: "/v1/analytics/tags/cost",
		Summary: "Get tag cost breakdown", Description: "Returns cost data grouped by tag for cost allocation.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleTagCost)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-completion-rates", Method: http.MethodGet, Path: "/v1/analytics/pipelines/completion-rates",
		Summary: "Get pipeline completion rates", Description: "Returns completion and success rates for pipelines.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handlePipelineCompletionRates)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-analytics-summary", Method: http.MethodGet, Path: "/v1/analytics/pipelines/summary",
		Summary: "Get pipeline analytics summary", Description: "Returns aggregate analytics across all pipelines.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handlePipelineAnalyticsSummary)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-step-durations", Method: http.MethodGet, Path: "/v1/analytics/pipelines/{pipelineID}/step-durations",
		Summary: "Get pipeline step durations", Description: "Returns average and percentile duration metrics for each step in a pipeline.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500, 503, 504},
	}, s.handlePipelineStepDurations)

	RegisterTypedOp(api, OpMeta{
		ID: "get-webhook-delivery-stats", Method: http.MethodGet, Path: "/v1/analytics/webhooks/delivery-stats",
		Summary: "Get webhook delivery statistics", Description: "Returns delivery success rates and latency metrics for webhooks.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500, 503, 504},
	}, s.handleWebhookDeliveryStats)

	RegisterTypedOp(api, OpMeta{
		ID: "get-webhook-endpoint-health", Method: http.MethodGet, Path: "/v1/analytics/webhooks/endpoint-health",
		Summary: "Get webhook endpoint health", Description: "Returns health metrics for webhook endpoints including error rates.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleWebhookEndpointHealth)

	RegisterTypedOp(api, OpMeta{
		ID: "get-top-failing-webhooks", Method: http.MethodGet, Path: "/v1/analytics/webhooks/top-failing",
		Summary: "Get top failing webhooks", Description: "Returns webhook endpoints with the highest failure rates.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleTopFailingWebhooks)

	RegisterTypedOp(api, OpMeta{
		ID: "get-event-volume", Method: http.MethodGet, Path: "/v1/analytics/events/volume",
		Summary: "Get event volume", Description: "Returns event volume time-series data.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleEventVolume)

	RegisterTypedOp(api, OpMeta{
		ID: "get-event-latency", Method: http.MethodGet, Path: "/v1/analytics/events/latency",
		Summary: "Get event latency", Description: "Returns latency metrics for event processing.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503, 504},
	}, s.handleEventLatency)

	RegisterTypedOp(api, OpMeta{
		ID: "get-cost-forecast", Method: http.MethodGet, Path: "/v1/analytics/costs/forecast",
		Summary: "Get cost forecast", Description: "Returns projected costs based on historical usage trends.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500, 503, 504},
	}, s.handleCostForecast)

	RegisterTypedOp(api, OpMeta{
		ID: "get-cost-by-trigger", Method: http.MethodGet, Path: "/v1/analytics/costs/by-trigger",
		Summary: "Get cost by trigger type", Description: "Returns cost breakdown grouped by trigger type.",
		Tags: []string{tagAnalytics}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500, 503, 504},
	}, s.handleCostByTrigger)

	// -- RBAC: Roles --
	RegisterTypedOp(api, OpMeta{
		ID: "create-role", Method: http.MethodPost, Path: "/v1/roles",
		Summary: "Create a role", Description: "Creates a new custom role with the specified permissions.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateRole)

	RegisterTypedOp(api, OpMeta{
		ID: "list-roles", Method: http.MethodGet, Path: "/v1/roles",
		Summary: "List roles", Description: "Returns all roles defined in the current project.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListRoles)

	RegisterTypedOp(api, OpMeta{
		ID: "get-role", Method: http.MethodGet, Path: routeRolesRoleID,
		Summary: "Get a role", Description: "Returns details of a specific role including its permissions.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetRole)

	RegisterTypedOp(api, OpMeta{
		ID: "update-role", Method: http.MethodPatch, Path: routeRolesRoleID,
		Summary: "Update a role", Description: "Updates an existing role's name or permissions.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleUpdateRole)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-role", Method: http.MethodDelete, Path: routeRolesRoleID,
		Summary: "Delete a role", Description: "Permanently deletes a custom role. Members with this role lose its permissions.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleDeleteRole)

	// -- Sessions --
	RegisterTypedOp(api, OpMeta{
		ID: "revoke-sessions", Method: http.MethodPost, Path: "/v1/sessions/revocations",
		Summary: "Revoke dashboard sessions", Description: "Records sessions the sign-in service ended, by sign-out or by an administrator. Their session tokens are refused from then on. Requires the internal secret.",
		Tags: []string{"Sessions"}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleRevokeSessions)

	// -- RBAC: Members --
	RegisterTypedOp(api, OpMeta{
		ID: "assign-member", Method: http.MethodPost, Path: "/v1/members",
		Summary: "Assign a member to a role", Description: "Assigns a user to a role in the current project.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 403, 409, 429, 500},
	}, s.handleAssignMember)

	RegisterTypedOp(api, OpMeta{
		ID: "bulk-assign-members", Method: http.MethodPost, Path: "/v1/members/bulk",
		Summary: "Bulk assign members", Description: "Assigns multiple users to roles in a single operation.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 403, 409, 429, 500},
	}, s.handleBulkAssignMembers)

	RegisterTypedOp(api, OpMeta{
		ID: "self-grant-role", Method: http.MethodPost, Path: "/v1/members/self-grant",
		Summary: "Grant yourself a project role", Description: "Gives the calling person a role in the current project. Only an owner of the project's organization may call it, and the grant is audited in the same transaction.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 403, 409, 429, 500},
	}, s.handleSelfGrantRole)

	RegisterTypedOp(api, OpMeta{
		ID: "create-oidc-mapping", Method: http.MethodPost, Path: "/v1/oidc-mappings",
		Summary: "Create an OIDC claim mapping", Description: "Lets machine tokens of the trusted OIDC issuer that carry a claim value into the current project, with the permissions of a role. Requires rbac:manage.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 422, 429, 500},
	}, s.handleCreateOIDCMapping)

	RegisterTypedOp(api, OpMeta{
		ID: "list-oidc-mappings", Method: http.MethodGet, Path: "/v1/oidc-mappings",
		Summary: "List OIDC claim mappings", Description: "Lists the claim mappings of the current project. Requires rbac:manage.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleListOIDCMappings)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-oidc-mapping", Method: http.MethodDelete, Path: "/v1/oidc-mappings/{mappingID}",
		Summary: "Delete an OIDC claim mapping", Description: "Removes a claim mapping. The tokens it admitted are refused on their next request. Requires rbac:manage.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleDeleteOIDCMapping)

	RegisterTypedOp(api, OpMeta{
		ID: "list-members", Method: http.MethodGet, Path: "/v1/members",
		Summary: "List members", Description: "Returns all members and their roles in the current project.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListMembers)

	RegisterTypedOp(api, OpMeta{
		ID: "remove-member", Method: http.MethodDelete, Path: "/v1/members/{userID}",
		Summary: "Remove a member", Description: "Removes a user's role assignment from the current project, with the resource and tag policies they hold in it.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleRemoveMember)

	// -- RBAC: Seed Roles --
	RegisterTypedOp(api, OpMeta{
		ID: "seed-system-roles", Method: http.MethodPost, Path: "/v1/seed-roles",
		Summary: "Seed system roles", Description: "Creates the default system roles (admin, editor, viewer) if they do not exist.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleSeedSystemRoles)

	// -- Audit --
	RegisterTypedOp(api, OpMeta{
		ID: "list-audit-events", Method: http.MethodGet, Path: "/v1/audit-events",
		Summary: "List audit events", Description: "Returns a paginated list of audit events for the current project.",
		Tags: []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListAuditEvents)

	RegisterTypedOp(api, OpMeta{
		ID: "export-audit-events", Method: http.MethodGet, Path: "/v1/audit-events/export",
		Summary: "Export audit events", Description: "Exports audit events in chain order as CSV, JSON or NDJSON, with their hashes and signatures. A response cut short by the row cap ends with a marker whose next value continues the export.",
		Tags: []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleExportAuditEvents)

	RegisterTypedOp(api, OpMeta{
		ID: "get-audit-event", Method: http.MethodGet, Path: "/v1/audit-events/{id}",
		Summary: "Get an audit event", Description: "Returns a single audit event scoped to the current project. The read itself is audited.",
		Tags: []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetAuditEvent)

	// -- Data Export --
	RegisterTypedOp(api, OpMeta{
		ID: "export-jobs", Method: http.MethodGet, Path: "/v1/export/jobs",
		Summary: "Export jobs", Description: "Streams all job definitions for the current project as JSON or NDJSON.",
		Tags: []string{tagExport}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleExportJobs)

	RegisterTypedOp(api, OpMeta{
		ID: "export-runs", Method: http.MethodGet, Path: "/v1/export/runs",
		Summary: "Export runs", Description: "Streams run history for the current project within a time window as JSON, NDJSON, or CSV.",
		Tags: []string{tagExport}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleExportRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "export-pipelines", Method: http.MethodGet, Path: "/v1/export/pipelines",
		Summary: "Export pipelines", Description: "Streams all pipeline definitions for the current project as JSON or NDJSON.",
		Tags: []string{tagExport}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleExportPipelines)

	RegisterTypedOp(api, OpMeta{
		ID: "verify-audit-chain", Method: http.MethodGet, Path: "/v1/audit-events/verify",
		Summary: "Verify audit chain", Description: "Verifies the integrity of the audit event hash chain.",
		Tags: []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleVerifyAuditChain)

	// -- Audit deadletter (admin) --
	RegisterTypedOp(api, OpMeta{
		ID: "list-audit-deadletter", Method: http.MethodGet, Path: "/v1/audit/deadletter",
		Summary: "List audit deadletter entries", Description: "Returns a paginated list of audit events that failed to persist to the chain and are awaiting reclamation. Admin-only.",
		Tags: []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleListDeadletter)

	RegisterTypedOp(api, OpMeta{
		ID: "replay-audit-deadletter", Method: http.MethodPost, Path: "/v1/audit/deadletter/{id}/replay",
		Summary: "Replay an audit deadletter entry", Description: "Moves a deadletter entry into the primary audit chain and removes it from the DLQ on success. Admin-only.",
		Tags: []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleReplayDeadletter)

	RegisterTypedOp(api, OpMeta{
		ID: "drop-audit-deadletter", Method: http.MethodDelete, Path: "/v1/audit/deadletter/{id}",
		Summary: "Drop an audit deadletter entry", Description: "Permanently deletes a deadletter entry, accepting data loss. Admin-only. The drop itself is audited.",
		Tags: []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleDropDeadletter)

	RegisterTypedOp(api, OpMeta{
		ID: "update-audit-export-cap", Method: http.MethodPut, Path: "/v1/projects/{id}/quotas/audit-export-cap",
		Summary:     "Update audit export row cap",
		Description: "Sets the per-project row cap applied to audit export streams. 0 re-inherits the server default. Admin-only, audited.",
		Tags:        []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleUpdateAuditExportCap)

	RegisterTypedOp(api, OpMeta{
		ID: "get-audit-retention", Method: http.MethodGet, Path: "/v1/projects/{id}/audit/retention",
		Summary:     "Get audit retention",
		Description: "Returns the audit retention window in effect for the project (days), 0 when no event is removed. inherited_from_default is true when the deployment default decides the window. Admin-only.",
		Tags:        []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleGetAuditRetention)

	RegisterTypedOp(api, OpMeta{
		ID: "set-audit-retention", Method: http.MethodPut, Path: "/v1/projects/{id}/audit/retention",
		Summary:     "Update audit retention",
		Description: "Sets the record retention of the project settings (days). 0 keeps every event; any other value must be at least 365, and one shorter than the deployment default does not shorten it. Admin-only, audited.",
		Tags:        []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleSetAuditRetention)

	RegisterTypedOp(api, OpMeta{
		ID: "rotate-audit-signing-key", Method: http.MethodPost, Path: "/v1/projects/{id}/audit/rotate-key",
		Summary:     "Rotate the audit signing key",
		Description: "Rotates the per-project HMAC signing key for the audit chain. Stores the new per-epoch key encrypted and emits an is_anchor=TRUE audit.key_rotated event under the new key. Admin-only.",
		Tags:        []string{tagAudit}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleRotateAuditSigningKey)

	// -- RBAC: Resource Policies --
	RegisterTypedOp(api, OpMeta{
		ID: "create-resource-policy", Method: http.MethodPost, Path: "/v1/resource-policies",
		Summary: "Create a resource policy", Description: "Creates a policy restricting access to specific resources by role.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateResourcePolicy)

	RegisterTypedOp(api, OpMeta{
		ID: "list-resource-policies", Method: http.MethodGet, Path: "/v1/resource-policies",
		Summary: "List resource policies", Description: "Returns all resource policies in the current project.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListResourcePolicies)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-resource-policy", Method: http.MethodDelete, Path: "/v1/resource-policies/{policyID}",
		Summary: "Delete a resource policy", Description: "Permanently deletes a resource policy.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleDeleteResourcePolicy)

	// -- RBAC: Tag Policies --
	RegisterTypedOp(api, OpMeta{
		ID: "create-tag-policy", Method: http.MethodPost, Path: "/v1/tag-policies",
		Summary: "Create a tag policy", Description: "Creates a policy restricting access based on resource tags.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateTagPolicy)

	RegisterTypedOp(api, OpMeta{
		ID: "list-tag-policies", Method: http.MethodGet, Path: "/v1/tag-policies",
		Summary: "List tag policies", Description: "Returns all tag policies in the current project.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListTagPolicies)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-tag-policy", Method: http.MethodDelete, Path: "/v1/tag-policies/{policyID}",
		Summary: "Delete a tag policy", Description: "Permanently deletes a tag policy.",
		Tags: []string{tagRBAC}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleDeleteTagPolicy)

	// -- Pipeline Policies --
	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-policy", Method: http.MethodGet, Path: "/v1/pipeline-policies/{projectID}",
		Summary: "Get pipeline policy", Description: "Returns the pipeline execution policy for a project.",
		Tags: []string{"Pipeline Policies"}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500},
	}, s.handleGetPipelinePolicy)

	RegisterTypedOp(api, OpMeta{
		ID: "upsert-pipeline-policy", Method: http.MethodPut, Path: "/v1/pipeline-policies/{projectID}",
		Summary: "Create or update pipeline policy", Description: "Creates or updates the pipeline execution policy for a project.",
		Tags: []string{"Pipeline Policies"}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleUpsertPipelinePolicy)

	// -- Pipelines --
	RegisterTypedOp(api, OpMeta{
		ID: "create-pipeline", Method: http.MethodPost, Path: "/v1/pipelines",
		Summary: "Create a pipeline", Description: "Creates a new pipeline with step definitions and trigger configuration.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreatePipeline)

	RegisterTypedOp(api, OpMeta{
		ID: "list-pipelines", Method: http.MethodGet, Path: "/v1/pipelines",
		Summary: "List pipelines", Description: "Returns a paginated list of pipelines in the current project.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListPipelines)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline", Method: http.MethodGet, Path: routePipelinesPipelineID,
		Summary: "Get a pipeline", Description: "Returns details of a specific pipeline including its step definitions.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetPipeline)

	RegisterTypedOp(api, OpMeta{
		ID: "update-pipeline", Method: http.MethodPatch, Path: routePipelinesPipelineID,
		Summary: "Update a pipeline", Description: "Updates an existing pipeline's configuration and step definitions. Set breaking_change to true to acknowledge a breaking update; an audit event is emitted when active runs exist on the previous version.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleUpdatePipeline)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-pipeline", Method: http.MethodDelete, Path: routePipelinesPipelineID,
		Summary: "Delete a pipeline", Description: "Permanently deletes a pipeline and all its associated runs.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleDeletePipeline)

	RegisterTypedOp(api, OpMeta{
		ID: "dry-run-pipeline", Method: http.MethodPost, Path: "/v1/pipelines/{pipelineID}/dry-run",
		Summary: "Dry-run a pipeline", Description: "Validates a pipeline execution without creating actual runs.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleDryRunPipeline)

	RegisterTypedOp(api, OpMeta{
		ID: "plan-pipeline", Method: http.MethodPost, Path: "/v1/pipelines/{pipelineID}/plan",
		Summary: "Plan a pipeline execution", Description: "Generates an execution plan showing which steps will run and in what order.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handlePipelinePlan)

	RegisterTypedOp(api, OpMeta{
		ID: "simulate-pipeline", Method: http.MethodPost, Path: "/v1/pipelines/{pipelineID}/simulate",
		Summary: "Simulate a pipeline execution", Description: "Plays a run of the pipeline in memory, with the rules of the engine: limits, conditions, failure policies and the undo. Nothing is stored or called. The mode failure_injection makes the named steps fail.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 429, 500},
	}, s.handleSimulatePipeline)

	RegisterTypedOp(api, OpMeta{
		ID: "save-pipeline-simulation", Method: http.MethodPost, Path: "/v1/pipelines/{pipelineID}/simulations",
		Summary: "Save a pipeline simulation", Description: "Simulates the pipeline and keeps the result for 30 days. The payload is not kept.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 429, 500},
	}, s.handleSavePipelineSimulation)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-simulation", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/simulations/{simulationID}",
		Summary: "Get a saved pipeline simulation", Description: "Returns a simulation saved in the last 30 days.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500},
	}, s.handleGetPipelineSimulation)

	RegisterTypedOp(api, OpMeta{
		ID: "share-pipeline-simulation", Method: http.MethodPost, Path: "/v1/pipelines/{pipelineID}/simulations/{simulationID}/share",
		Summary: "Share a pipeline simulation", Description: "Returns a token that shows the simulation to signed-in callers of the project who may read pipelines. The token is shown once and replaces the one before it.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 429, 500},
	}, s.handleSharePipelineSimulation)

	RegisterTypedOp(api, OpMeta{
		ID: "revoke-pipeline-simulation-share", Method: http.MethodDelete, Path: "/v1/pipelines/{pipelineID}/simulations/{simulationID}/share",
		Summary: "Stop sharing a pipeline simulation", Description: "Ends the share at once. The saved simulation stays.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500},
	}, s.handleRevokePipelineSimulationShare)

	RegisterTypedOp(api, OpMeta{
		ID: "get-shared-pipeline-simulation", Method: http.MethodPost, Path: "/v1/pipeline-simulations/shared",
		Summary: "Get a shared pipeline simulation", Description: "Returns the steps and the order of a shared simulation, without injected errors, costs or job ids. A caller of another project gets 404. The token goes in the body, so that no log of paths holds it.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 429, 500},
	}, s.handleGetSharedPipelineSimulation)

	RegisterTypedOp(api, OpMeta{
		ID: "run-pipeline-test-suite", Method: http.MethodPost, Path: "/v1/pipeline-test-suites/run",
		Summary: "Run pipeline tests", Description: "Plays each test in memory, with the mocks as the answers of its steps, and checks how the run ends. Nothing is stored or called. At most 100 tests and 10 seconds. The answer is 200 when tests fail too: read passed.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 403, 413, 429, 500},
	}, s.handleRunPipelineTestSuite)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-graph", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/graph",
		Summary: "Get pipeline graph", Description: "Returns the DAG representation of the pipeline's step dependencies.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handlePipelineGraph)

	RegisterTypedOp(api, OpMeta{
		ID: "trigger-pipeline", Method: http.MethodPost, Path: "/v1/pipelines/{pipelineID}/trigger",
		Summary: "Trigger a pipeline", Description: "Triggers a new execution of the pipeline. An API key scoped to one environment gets 404 unless every job the pipeline can run is in that environment.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 429, 500, 503},
	}, s.handleTriggerPipeline)

	RegisterTypedOp(api, OpMeta{
		ID: "clone-pipeline", Method: http.MethodPost, Path: "/v1/pipelines/{pipelineID}/clone",
		Summary: "Clone a pipeline", Description: "Creates a copy of an existing pipeline with a new name.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleClonePipeline)

	RegisterTypedOp(api, OpMeta{
		ID: "list-pipeline-runs-by-pipeline", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/runs",
		Summary: "List runs for a pipeline", Description: "Returns a paginated list of runs for a specific pipeline.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListPipelineRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-draft", Method: http.MethodGet, Path: pathPipelineDraft,
		Summary: "Get the draft of a pipeline", Description: "Returns the edit of a pipeline that is not yet a version. Runs never read it.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleGetPipelineDraft)

	RegisterTypedOp(api, OpMeta{
		ID: "save-pipeline-draft", Method: http.MethodPut, Path: pathPipelineDraft,
		Summary: "Save the draft of a pipeline", Description: "Replaces the draft. It may be incomplete: the checks of a definition come when it is published, and no version is made before that.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleSavePipelineDraft)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-pipeline-draft", Method: http.MethodDelete, Path: pathPipelineDraft,
		Summary: "Discard the draft of a pipeline", Description: "Removes the draft. The current version stays as it is.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleDeletePipelineDraft)

	RegisterTypedOp(api, OpMeta{
		ID: "validate-pipeline-draft", Method: http.MethodPost, Path: pathPipelineDraft + "/validate",
		Summary: "Validate the draft of a pipeline", Description: "Runs the checks of a publish and answers what it would refuse. Nothing is changed.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleValidatePipelineDraft)

	RegisterTypedOp(api, OpMeta{
		ID: "publish-pipeline-draft", Method: http.MethodPost, Path: pathPipelineDraft + "/publish",
		Summary: "Publish the draft of a pipeline", Description: "Makes the draft the next version of the pipeline and removes it, in one step. Answers 409 when the pipeline has a newer version than the one the draft was made from, or when the draft was changed or published meanwhile.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handlePublishPipelineDraft)

	RegisterTypedOp(api, OpMeta{
		ID: "list-pipeline-versions", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/versions",
		Summary: "List pipeline versions", Description: "Returns all versions of a pipeline definition.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListPipelineVersions)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-version", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/versions/{versionID}",
		Summary: "Get a pipeline version", Description: "Returns details of a specific pipeline version.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetPipelineVersion)

	RegisterTypedOp(api, OpMeta{
		ID: "list-pipeline-version-steps", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/versions/{versionID}/steps",
		Summary: "List pipeline version steps", Description: "Returns the step definitions for a specific pipeline version.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleListPipelineVersionSteps)

	RegisterTypedOp(api, OpMeta{
		ID: "diff-pipeline-versions", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/versions/{fromVersionID}/diff/{toVersionID}",
		Summary: "Diff pipeline versions", Description: "Returns the differences between two pipeline versions.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handlePipelineVersionDiff)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-version-impact", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/versions/{versionID}/impact",
		Summary: "Get pipeline version impact", Description: "Returns the impact analysis for a specific pipeline version.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handlePipelineVersionImpact)

	RegisterTypedOp(api, OpMeta{
		ID: "get-active-versions", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/active-versions",
		Summary: "Get active pipeline versions", Description: "Returns the currently active versions for a pipeline, including traffic splits.",
		Tags: []string{tagPipelines}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleGetActiveVersions)

	// -- Deployments --
	RegisterTypedOp(api, OpMeta{
		ID: "create-deployment", Method: http.MethodPost, Path: "/v1/deployments",
		Summary: "Create a deployment version", Description: "Creates a draft deployment for an environment label. With manifest_format bundle the manifest is a bundle: it is checked here, and it must hold no secret value, because the manifest is kept as it was sent. A bundle cannot use the canary strategy, and a key bound to one environment cannot send one. The answer has manifest_checksum, which the server makes from the manifest.",
		Tags: []string{tagDeployments}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 422, 429, 500},
	}, s.handleCreateDeploymentVersion)

	RegisterTypedOp(api, OpMeta{
		ID: "list-deployments", Method: http.MethodGet, Path: "/v1/deployments",
		Summary: "List deployment versions", Description: "Returns a paginated list of deployment versions.",
		Tags: []string{tagDeployments}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListDeploymentVersions)

	RegisterTypedOp(api, OpMeta{
		ID: "finalize-deployment", Method: http.MethodPost, Path: "/v1/deployments/{deploymentID}/finalize",
		Summary: "Finalize a deployment version", Description: "Finalizes a draft, after which it can be promoted. Send the manifest_checksum you expect to be sure of what you finalize: another one is answered with 409, and the deployment stays a draft.",
		Tags: []string{tagDeployments}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleFinalizeDeploymentVersion)

	RegisterTypedOp(api, OpMeta{
		ID: "promote-deployment", Method: http.MethodPost, Path: "/v1/deployments/{deploymentID}/promote",
		Summary: "Promote a deployment version", Description: "Makes a finalized deployment the active one of its environment label. When the manifest is a bundle, the same transaction applies it to the project, as the bundle apply route does and with the same permissions: the deployment is active and its resources are written, or nothing changed. Only one environment label of a project can have an active deployment with a bundle, and a second one is answered with 409.",
		Tags: []string{tagDeployments}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 422, 429, 500, 503},
	}, s.handlePromoteDeploymentVersion)

	RegisterTypedOp(api, OpMeta{
		ID: "rollback-deployment", Method: http.MethodPost, Path: "/v1/deployments/{deploymentID}/rollback",
		Summary: "Rollback a deployment version", Description: "Makes the earlier deployment you name the active one again. When the manifest is a bundle, the same transaction applies it to the project, as the bundle apply route does and with the same permissions: the deployment is active and its resources are written, or nothing changed. Resources that the newer deployment added stay, because a bundle deletes nothing. A rollback that would have to remove a pipeline step is refused as a whole. The replaced_deployment_id of a deployment names the one before it.",
		Tags: []string{tagDeployments}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 422, 429, 500, 503},
	}, s.handleRollbackDeploymentVersion)

	// -- Event Sources --
	RegisterTypedOp(api, OpMeta{
		ID: "list-event-sources", Method: http.MethodGet, Path: "/v1/event-sources",
		Summary: "List event sources", Description: "Returns all event sources configured in the current project.",
		Tags: []string{tagEventSources}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListEventSources)

	RegisterTypedOp(api, OpMeta{
		ID: "create-event-source", Method: http.MethodPost, Path: "/v1/event-sources",
		Summary: "Create an event source", Description: "Creates a new event source for receiving external events.",
		Tags: []string{tagEventSources}, Security: bearerSecurity, Errors: []int{400, 401, 409, 429, 500},
	}, s.handleCreateEventSource)

	RegisterTypedOp(api, OpMeta{
		ID: "get-event-source", Method: http.MethodGet, Path: routeEventSourcesSourceID,
		Summary: "Get an event source", Description: "Returns details of a specific event source.",
		Tags: []string{tagEventSources}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetEventSource)

	RegisterTypedOp(api, OpMeta{
		ID: "update-event-source", Method: http.MethodPatch, Path: routeEventSourcesSourceID,
		Summary: "Update an event source", Description: "Updates an existing event source's configuration.",
		Tags: []string{tagEventSources}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleUpdateEventSource)

	RegisterTypedOp(api, OpMeta{
		ID: "delete-event-source", Method: http.MethodDelete, Path: routeEventSourcesSourceID,
		Summary: "Delete an event source", Description: "Permanently deletes an event source and its subscriptions.",
		Tags: []string{tagEventSources}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleDeleteEventSource)

	RegisterTypedOp(api, OpMeta{
		ID: "list-event-source-subscriptions", Method: http.MethodGet, Path: "/v1/event-sources/{sourceID}/subscriptions",
		Summary: "List event source subscriptions", Description: "Returns all subscriptions for a specific event source.",
		Tags: []string{tagEventSources}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListEventSourceSubscriptions)

	RegisterTypedOp(api, OpMeta{
		ID: "subscribe-to-event-source", Method: http.MethodPost, Path: "/v1/event-sources/{sourceID}/subscribe",
		Summary: "Subscribe to an event source", Description: "Creates a subscription linking a job or pipeline to an event source. An API key scoped to one environment gets 404 for a target that is not in that environment.",
		Tags: []string{tagEventSources}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 429, 500},
	}, s.handleSubscribeToEventSource)

	// Registered manually (not via RegisterTypedOp) because RegisterTypedOp
	// with the handler's *struct{} output type drops the sourceID path param.
	huma.Register(api, huma.Operation{
		OperationID: "delete-event-subscription",
		Method:      http.MethodDelete,
		Path:        "/v1/event-sources/{sourceID}/subscriptions/{subID}",
		Summary:     "Delete an event subscription",
		Description: "Removes a subscription from an event source.",
		Tags:        []string{tagEventSources},
		Security:    bearerSecurity,
		Errors:      []int{400, 401, 404, 500},
	}, func(_ context.Context, _ *struct {
		SourceID string `path:"sourceID" doc:"Event source ID" example:"src_01HX8BQNP4"`
		SubID    string `path:"subID" doc:"Event subscription ID" example:"sub_01HX8BQNP4"`
	},
	) (*struct{}, error) {
		return nil, nil //nolint:nilnil // doc-only stub
	})

	// -- Events --
	RegisterTypedOp(api, OpMeta{
		ID: "dispatch-event", Method: http.MethodPost, Path: "/v1/events/dispatch",
		Summary: "Dispatch an event", Description: "Stores an event and hands it to every matching subscription of its source, and sends it to the waits on event_key. An event_key that starts with spawn-await: belongs to the server and is refused with 400. results says what each target did; for the waits it says sent, because they are woken after the answer. A 503 means the event could not be stored, or a target failed on an event that has a dedupe_key, an Idempotency-Key header or a signature: send the same event again, and only the targets that failed are retried. A failed target of an event with none of them answers 200, because sending it again would start the other targets twice. An API key scoped to one environment starts only the jobs and pipelines of that environment; the others are not started, are left out of results, and are recorded on the dispatch audit event. A project at its stored_events limit gets 429 with code limit_exceeded and kind stored_events, and nothing is stored or started.",
		Tags: []string{tagEvents}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 429, 500, 503},
	}, s.handleDispatchEvent)
	// A 503 for a failed target has the body of a 200, not of an error.
	//nolint:nilaway // the route and its responses are registered just above, at startup
	dispatchResponses := api.OpenAPI().Paths["/v1/events/dispatch"].Post.Responses
	//nolint:nilaway // the route and its responses are registered just above, at startup
	dispatchResponses["503"].Description = "A target failed on an event that has a dedupe key or a signature: the body says what each target did, and the targets that succeeded stay done. When the event could not be stored the body is an error and nothing was started. Send the same event again in both cases."
	//nolint:nilaway // the route and its responses are registered just above, at startup
	for _, media := range dispatchResponses["503"].Content {
		media.Schema = &huma.Schema{OneOf: []*huma.Schema{dispatchResponses["200"].Content[mediaTypeJSON].Schema, media.Schema}}
	}

	RegisterTypedOp(api, OpMeta{
		ID: "list-event-triggers", Method: http.MethodGet, Path: "/v1/events",
		Summary: "List event triggers", Description: "Returns a paginated list of event triggers in the current project.",
		Tags: []string{tagEvents}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListEventTriggers)

	RegisterTypedOp(api, OpMeta{
		ID: "get-event-trigger-stats", Method: http.MethodGet, Path: "/v1/events/stats",
		Summary: "Get event trigger statistics", Description: "Returns aggregate statistics about event triggers.",
		Tags: []string{tagEvents}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetEventTriggerStats)

	RegisterTypedOp(api, OpMeta{
		ID: "get-event-storage", Method: http.MethodGet, Path: "/v1/events/storage",
		Summary: "Get event storage", Description: "Returns how many events the project keeps stored and its stored_events limit. At the limit, every route that stores an event answers 429 with code limit_exceeded and kind stored_events until older events are deleted: an event is deleted once it is past the event retention and no open run may still take it.",
		Tags: []string{tagEvents}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 501, 503},
	}, s.handleGetEventStorage)

	RegisterTypedOp(api, OpMeta{
		ID: "purge-event-triggers", Method: http.MethodPost, Path: "/v1/events/purge",
		Summary: "Purge event triggers", Description: "Purges completed or expired event triggers, at most 10,000. has_more is true when the call stopped at that limit: send it again until it is false.",
		Tags: []string{tagEvents}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handlePurgeEventTriggers)

	RegisterTypedOp(api, OpMeta{
		ID: "send-event-by-prefix", Method: http.MethodPost, Path: "/v1/events/prefix/{prefix}/send",
		Summary: "Send event by prefix", Description: "Stores one event for each key with the prefix that a wait is open on now, in key order, at most 1000 keys, and answers how many. When more keys are left, the answer has more=true and next_after: send again with after=next_after to reach them, until more is false. Every open wait on the keys of a send is woken after the answer. Waits opened later on other keys with the prefix are not reached. Keys that start with spawn-await: belong to the server: a prefix that starts with it is refused with 400, and a shorter prefix never reaches them. A project at its stored_events limit gets 429 and stores nothing.",
		Tags: []string{tagEvents}, Security: bearerSecurity, Errors: []int{400, 401, 404, 429, 500},
	}, s.handleSendEventByPrefix)

	RegisterTypedOp(api, OpMeta{
		ID: "get-event-trigger", Method: http.MethodGet, Path: "/v1/events/{eventKey}",
		Summary: "Get an event trigger", Description: "Returns the newest open wait on the key, or the newest that ended when none is open. trigger_id names one of the waits on the key.",
		Tags: []string{tagEvents}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetEventTrigger)

	RegisterTypedOp(api, OpMeta{
		ID: "cancel-event-trigger", Method: http.MethodDelete, Path: "/v1/events/{eventKey}",
		Summary: "Cancel an event trigger", Description: "Cancels the open wait on the key and ends the run that holds it. When more than one wait is open on the key, the answer is 409 and trigger_id has to name one.",
		Tags: []string{tagEvents}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleCancelEventTrigger)

	RegisterTypedOp(api, OpMeta{
		ID: "send-event", Method: http.MethodPost, Path: "/v1/events/{eventKey}/send",
		Summary: "Send an event", Description: "Stores an event for the waits on the key. It wakes every open wait on it, after the answer. It also counts for a wait that a run opens later, if the run was created before the event. A run uses each event once, the oldest first. The answer is 200 also when nothing waits. A key that starts with spawn-await: belongs to the server and is refused with 400. A project at its stored_events limit gets 429 with code limit_exceeded and kind stored_events, and the event is not stored.",
		Tags: []string{tagEvents}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 429, 500},
	}, s.handleSendEvent)

	// -- Pipeline Dead Letters --
	RegisterTypedOp(api, OpMeta{
		ID: "list-pipeline-dead-letters", Method: http.MethodGet, Path: "/v1/pipeline-dead-letters",
		Summary:     "List pipeline dead letters",
		Description: "Returns the pipeline events of the project that failed on the first try and on ten retries, newest first. Requires the pipelines:read scope and a key that is not bound to an environment.",
		Tags:        []string{"Pipeline Dead Letters"}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500},
	}, s.handleListPipelineDeadLetters)

	RegisterTypedOp(api, OpMeta{
		ID: "replay-pipeline-dead-letter", Method: http.MethodPost, Path: "/v1/pipeline-dead-letters/{deadLetterID}/replay",
		Summary:     "Replay a pipeline dead letter",
		Description: "Removes the dead letter and tries its event again at once, with a fresh set of retries. Requires the pipelines:write scope and a key that is not bound to an environment.",
		Tags:        []string{"Pipeline Dead Letters"}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleReplayPipelineDeadLetter)

	// -- Approvals --
	RegisterTypedOp(api, OpMeta{
		ID: "list-approvals", Method: http.MethodGet, Path: "/v1/approvals",
		Summary:     "List approvals",
		Description: "Returns the approvals the caller may see, newest first: those they may answer, asked for or answered. An admin of the project sees every one, and so does an owner or admin of the organization, whatever their project role. can_approve and can_reject say what the caller may answer now. Requires the pipelines:read scope.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 503},
	}, s.handleListApprovals)

	RegisterTypedOp(api, OpMeta{
		ID: "get-approval", Method: http.MethodGet, Path: "/v1/approvals/{approvalID}",
		Summary:     "Get approval",
		Description: "Returns one approval with its decision. An approval the caller may not see is not found. Requires the pipelines:read scope.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503},
	}, s.handleGetApproval)

	RegisterTypedOp(api, OpMeta{
		ID: "decide-approval", Method: http.MethodPost, Path: "/v1/approvals/{approvalID}/decide",
		Summary:     "Decide approval",
		Description: "Approves or rejects an approval that waits. The caller must be one of its approvers and hold the pipelines:write scope; a held action takes the answer of a person, never of a key. Who asked for the approval can reject it and not approve it, unless the project allows that. The same answer again returns the first one with repeated set, and so does any request with the same Idempotency-Key. It returns 409 when somebody else has decided, the time has passed or the run has ended.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 429, 500, 503},
	}, s.handleDecideApproval)

	RegisterTypedOp(api, OpMeta{
		ID: "list-approval-routes", Method: http.MethodGet, Path: "/v1/approval-routes",
		Summary:     "List approval routes",
		Description: "Returns the approval routes of the project, oldest first. Requires the pipelines:read scope and a key that is not bound to an environment.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 503},
	}, s.handleListApprovalRoutes)

	RegisterTypedOp(api, OpMeta{
		ID: "create-approval-route", Method: http.MethodPost, Path: "/v1/approval-routes",
		Summary:     "Create approval route",
		Description: "Creates a route that says who decides the approvals of a tool, a risk tier or a tag, and how long they have. Requires the rbac:manage scope and a key that is not bound to an environment.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 409, 429, 500, 503},
	}, s.handleCreateApprovalRoute)

	RegisterTypedOp(api, OpMeta{
		ID: "get-approval-route", Method: http.MethodGet, Path: routeApprovalRoutesRouteID,
		Summary:     "Get approval route",
		Description: "Returns one approval route. Requires the pipelines:read scope and a key that is not bound to an environment.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500, 503},
	}, s.handleGetApprovalRoute)

	RegisterTypedOp(api, OpMeta{
		ID: "replace-approval-route", Method: http.MethodPut, Path: routeApprovalRoutesRouteID,
		Summary:     "Replace approval route",
		Description: "Replaces an approval route. Approvals that already wait keep their approvers and times, but somebody the route no longer names cannot answer them any more. When that leaves nobody, the admins of the project can. Requires the rbac:manage scope and a key that is not bound to an environment.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 429, 500, 503},
	}, s.handleReplaceApprovalRoute)

	RegisterTypedOp(api, OpMeta{
		ID: "archive-approval-route", Method: http.MethodDelete, Path: routeApprovalRoutesRouteID,
		Summary:     "Archive approval route",
		Description: "Stops a route from matching new approvals. Those that already wait on it go on as they are. Requires the rbac:manage scope and a key that is not bound to an environment.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 429, 500, 503},
	}, s.handleArchiveApprovalRoute)

	RegisterTypedOp(api, OpMeta{
		ID: "get-approval-settings", Method: http.MethodGet, Path: "/v1/approval-settings",
		Summary:     "Get approval settings",
		Description: "Returns the approval settings of the project. Requires the pipelines:read scope and a key that is not bound to an environment.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 500, 503},
	}, s.handleGetApprovalSettings)

	RegisterTypedOp(api, OpMeta{
		ID: "replace-approval-settings", Method: http.MethodPut, Path: "/v1/approval-settings",
		Summary:     "Replace approval settings",
		Description: "Replaces the approval settings of the project: whether a person may approve what they asked for, and the reason codes of the project. Requires the rbac:manage scope and a key that is not bound to an environment.",
		Tags:        []string{tagApprovals}, Security: bearerSecurity, Errors: []int{400, 401, 403, 429, 500, 503},
	}, s.handleReplaceApprovalSettings)

	// -- Pipeline Runs --
	RegisterTypedOp(api, OpMeta{
		ID: "list-pipeline-runs", Method: http.MethodGet, Path: "/v1/pipeline-runs",
		Summary: "List pipeline runs", Description: "Returns a paginated list of pipeline runs in the current project.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListPipelineRunsByProject)

	RegisterTypedOp(api, OpMeta{
		ID: "bulk-cancel-pipeline-runs", Method: http.MethodPost, Path: "/v1/pipeline-runs/bulk-cancel",
		Summary: "Bulk cancel pipeline runs", Description: "Cancels multiple pipeline runs matching the provided filters.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleBulkCancelPipelineRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "bulk-replay-pipeline-runs", Method: http.MethodPost, Path: "/v1/pipeline-runs/bulk-replay",
		Summary: "Bulk replay pipeline runs", Description: "Replays multiple pipeline runs matching the provided filters. An API key scoped to one environment gets a failed result for each run whose pipeline version can run a job outside that environment.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500, 503},
	}, s.handleBulkReplayPipelineRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-run", Method: http.MethodGet, Path: "/v1/pipeline-runs/{pipelineRunID}",
		Summary: "Get a pipeline run", Description: "Returns a pipeline run. undo_state says how far the undo of an ended run is, and failure_reason why a run failed: job_error for a step that failed, system_error for a run that Strait ended.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleGetPipelineRun)

	RegisterTypedOp(api, OpMeta{
		ID: "cancel-pipeline-run", Method: http.MethodDelete, Path: "/v1/pipeline-runs/{pipelineRunID}",
		Summary: "Cancel a pipeline run", Description: "Cancels an active pipeline run and its open steps. The run is canceled at once, and its undo starts if a step has a compensation_job_id. A run that ended is not changed.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleCancelPipelineRun)

	RegisterTypedOp(api, OpMeta{
		ID: "pause-pipeline-run", Method: http.MethodPost, Path: "/v1/pipeline-runs/{pipelineRunID}/pause",
		Summary: "Pause a pipeline run", Description: "Pauses an active pipeline run, preventing further steps from executing.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handlePausePipelineRun)

	RegisterTypedOp(api, OpMeta{
		ID: "resume-pipeline-run", Method: http.MethodPost, Path: "/v1/pipeline-runs/{pipelineRunID}/resume",
		Summary: "Resume a pipeline run", Description: "Resumes a paused pipeline run.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500, 503},
	}, s.handleResumePipelineRun)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-run-labels", Method: http.MethodGet, Path: "/v1/pipeline-runs/{pipelineRunID}/labels",
		Summary: "Get pipeline run labels", Description: "Returns the labels attached to a pipeline run.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetPipelineRunLabels)

	RegisterTypedOp(api, OpMeta{
		ID: "list-pipeline-step-runs", Method: http.MethodGet, Path: "/v1/pipeline-runs/{pipelineRunID}/steps",
		Summary: "List pipeline step runs", Description: "Returns all step runs for a specific pipeline run.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleListPipelineStepRuns)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-run-graph", Method: http.MethodGet, Path: "/v1/pipeline-runs/{pipelineRunID}/graph",
		Summary: "Get pipeline run graph", Description: "Returns the execution graph for a pipeline run with step statuses.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetPipelineRunGraph)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-run-explain", Method: http.MethodGet, Path: "/v1/pipeline-runs/{pipelineRunID}/explain",
		Summary: "Explain pipeline run execution", Description: "Returns a human-readable explanation of pipeline run execution decisions.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetPipelineRunExplain)

	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-run-timeline", Method: http.MethodGet, Path: "/v1/pipeline-runs/{pipelineRunID}/timeline",
		Summary: "Get pipeline run timeline", Description: "Returns a chronological timeline of events for a pipeline run.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleGetPipelineRunTimeline)

	// -- Pipeline Steps --
	RegisterTypedOp(api, OpMeta{
		ID: "approve-pipeline-step", Method: http.MethodPost, Path: "/v1/pipeline-runs/{pipelineRunID}/steps/{stepRef}/approve",
		Summary: "Approve a pipeline step", Description: "Approves a pipeline step that is waiting for manual approval.",
		Tags: []string{tagPipelineSteps}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500, 503},
	}, s.handleApprovePipelineStep)

	RegisterTypedOp(api, OpMeta{
		ID: "skip-pipeline-step", Method: http.MethodPost, Path: "/v1/pipeline-runs/{pipelineRunID}/steps/{stepRef}/skip",
		Summary: "Skip a pipeline step", Description: "Skips a pending pipeline step and continues execution.",
		Tags: []string{tagPipelineSteps}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500, 503},
	}, s.handleSkipPipelineStep)

	RegisterTypedOp(api, OpMeta{
		ID: "force-complete-pipeline-step", Method: http.MethodPost, Path: "/v1/pipeline-runs/{pipelineRunID}/steps/{stepRef}/force-complete",
		Summary: "Force-complete a pipeline step", Description: "Forces a pipeline step to complete regardless of its current state.",
		Tags: []string{tagPipelineSteps}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500, 503},
	}, s.handleForceCompletePipelineStep)

	RegisterTypedOp(api, OpMeta{
		ID: "retry-pipeline-step", Method: http.MethodPost, Path: "/v1/pipeline-runs/{pipelineRunID}/steps/{stepRef}/retry",
		Summary: "Retry a pipeline step", Description: "Creates a pipeline run linked to one that ended. It takes over the steps that completed, and runs this step and every unfinished step again. The run that ended does not change. While that run is being undone, the new one waits. 409 when a step that completed already used the result of this one: replay the subtree instead. An API key scoped to one environment gets 404 unless every job the run's pipeline version can run is in that environment.",
		Tags: []string{tagPipelineSteps}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500, 503},
	}, s.handleRetryPipelineStep)

	RegisterTypedOp(api, OpMeta{
		ID: "replay-pipeline-subtree", Method: http.MethodPost, Path: "/v1/pipeline-runs/{pipelineRunID}/steps/{stepRef}/replay-subtree",
		Summary: "Replay a pipeline subtree", Description: "Creates a pipeline run linked to one that ended. It runs this step, every step after it, and every unfinished step again, and takes over the other steps that completed. The run that ended does not change. While that run is being undone, the new one waits. An API key scoped to one environment gets 404 unless every job the run's pipeline version can run is in that environment.",
		Tags: []string{tagPipelineSteps}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500, 503},
	}, s.handleReplayPipelineSubtree)

	RegisterTypedOp(api, OpMeta{
		ID: "retry-pipeline-run", Method: http.MethodPost, Path: "/v1/pipeline-runs/{pipelineRunID}/retry",
		Summary: "Retry a pipeline run", Description: "Creates a pipeline run linked to one that ended. It takes over the steps that completed and runs the others again. The run that ended does not change. While that run is being undone, the new one waits, and the steps that were undone run again. An API key scoped to one environment gets 404 unless every job the run's pipeline version can run is in that environment.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500, 503},
	}, s.handleRetryPipelineRun)

	// -- Compensation --
	RegisterTypedOp(api, OpMeta{
		ID: "compensate-pipeline-run", Method: http.MethodPost, Path: "/v1/pipeline-runs/{pipelineRunID}/compensate",
		Summary: "Undo a pipeline run", Description: "Starts the undo of a failed, timed out or canceled pipeline run and returns the run with undo_state running. The undo waits until no step is under way, then runs the compensation job of every step that completed, or that started and never answered, in reverse dependency order. The run keeps its status. 409 when no step has a compensation job or when the run was retried.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500, 503},
	}, s.handleCompensatePipelineRun)

	RegisterTypedOp(api, OpMeta{
		ID: "get-compensation-plan", Method: http.MethodGet, Path: "/v1/pipeline-runs/{pipelineRunID}/compensation-plan",
		Summary: "Get compensation plan", Description: "Returns the undo of a pipeline run: the steps in the order they are undone, with the status of each once the undo made its plan. Before that it is a preview.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleGetCompensationPlan)

	// -- Debug --
	RegisterTypedOp(api, OpMeta{
		ID: "get-pipeline-run-debug", Method: http.MethodGet, Path: "/v1/pipeline-runs/{pipelineRunID}/debug",
		Summary: "Get pipeline run debug view", Description: "Returns a full debug timeline with per-step status, timing, cost, input/output, and data flow between steps.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleGetPipelineRunDebug)

	RegisterTypedOp(api, OpMeta{
		ID: "compare-pipeline-runs", Method: http.MethodGet, Path: "/v1/pipeline-runs/{pipelineRunID}/compare/{otherRunID}",
		Summary: "Compare two pipeline runs", Description: "Returns a diff between two pipeline runs highlighting status changes, duration differences, and steps present in only one run.",
		Tags: []string{tagPipelineRuns}, Security: bearerSecurity, Errors: []int{401, 404, 500},
	}, s.handleComparePipelineRuns)

	// -- Canary Deployments --
	RegisterTypedOp(api, OpMeta{
		ID: "create-canary-deployment", Method: http.MethodPost, Path: "/v1/canary-deployments",
		Summary: "Create canary deployment", Description: "Creates a canary deployment to gradually shift traffic from one pipeline version to another.",
		Tags: []string{tagCanaryDeployments}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleCreateCanaryDeployment)

	RegisterTypedOp(api, OpMeta{
		ID: "update-canary-deployment", Method: http.MethodPatch, Path: "/v1/pipelines/{pipelineID}/canary",
		Summary: "Update canary traffic", Description: "Adjusts the traffic percentage for an active canary deployment.",
		Tags: []string{tagCanaryDeployments}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleUpdateCanaryDeployment)

	RegisterTypedOp(api, OpMeta{
		ID: "rollback-canary-deployment", Method: http.MethodPost, Path: "/v1/pipelines/{pipelineID}/canary/rollback",
		Summary: "Rollback canary deployment", Description: "Immediately rolls back a canary deployment to 0% target traffic.",
		Tags: []string{tagCanaryDeployments}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500},
	}, s.handleRollbackCanaryDeployment)

	RegisterTypedOp(api, OpMeta{
		ID: "get-canary-status", Method: http.MethodGet, Path: "/v1/pipelines/{pipelineID}/canary",
		Summary: "Get canary deployment status", Description: "Returns the current canary deployment status with version comparison metrics.",
		Tags: []string{tagCanaryDeployments}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500},
	}, s.handleGetCanaryStatus)

	RegisterTypedOp(api, OpMeta{
		ID: "create-job-canary", Method: http.MethodPost, Path: routeJobsJobIDCanary,
		Summary: "Create job canary", Description: "Splits the new runs of a job between an older version and its current one. A run lands on the same side every time for the same idempotency key.",
		Tags: []string{tagCanaryDeployments}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500},
	}, s.handleCreateJobCanary)

	RegisterTypedOp(api, OpMeta{
		ID: "get-job-canary", Method: http.MethodGet, Path: routeJobsJobIDCanary,
		Summary: "Get job canary", Description: "Returns the newest canary of a job, running or ended.",
		Tags: []string{tagCanaryDeployments}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500},
	}, s.handleGetJobCanary)

	RegisterTypedOp(api, OpMeta{
		ID: "update-job-canary", Method: http.MethodPatch, Path: routeJobsJobIDCanary,
		Summary: "Update job canary traffic", Description: "Moves the split of a job's running canary. At 100 percent the canary is completed.",
		Tags: []string{tagCanaryDeployments}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 500},
	}, s.handleUpdateJobCanary)

	RegisterTypedOp(api, OpMeta{
		ID: "rollback-job-canary", Method: http.MethodPost, Path: "/v1/jobs/{jobID}/canary/rollback",
		Summary: "Rollback job canary", Description: "Ends a job's running canary and keeps new runs on its source version until the job is edited.",
		Tags: []string{tagCanaryDeployments}, Security: bearerSecurity, Errors: []int{401, 403, 404, 500},
	}, s.handleRollbackJobCanary)

	// -- SDK --
	RegisterTypedOp(api, OpMeta{
		ID: "sdk-get-payload", Method: http.MethodGet, Path: "/sdk/v1/runs/{runID}/payload",
		Summary: "Get run payload", Description: "Returns the payload for a run so the SDK can begin execution.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleSDKGetPayload)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-log", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/log",
		Summary: "Send a log entry", Description: "Sends a structured log entry from the running job to Strait.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKLog)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-events", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/events",
		Summary: "Send a batch of log entries", Description: "Sends up to 500 log entries from the running job in one request. The run's timeline keeps 10,000 events; the response counts the ones that did not fit.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 409, 410, 422, 500},
	}, s.handleSDKEvents)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-progress", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/progress",
		Summary: "Report execution progress", Description: "Reports execution progress as a percentage for monitoring.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKProgress)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-annotate", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/annotate",
		Summary: "Annotate a run", Description: "Attaches metadata annotations to a run for search and filtering.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleSDKAnnotate)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-heartbeat", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/heartbeat",
		Summary: "Send a heartbeat", Description: "Sends a heartbeat to indicate the run is still actively executing.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKHeartbeat)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-checkpoint", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/checkpoint",
		Summary: "Save a checkpoint", Description: "Saves a checkpoint so the run can resume from this point on retry.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleSDKCheckpoint)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-output", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/output",
		Summary: "Record an output", Description: "Records a structured output produced by the run.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKOutput)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-complete", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/complete",
		Summary: "Mark run as complete", Description: "Marks the run as successfully completed with optional result data.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 413, 500},
	}, s.handleSDKComplete)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-fail", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/fail",
		Summary: "Mark run as failed", Description: "Marks the run as failed with an error message and optional details.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 500},
	}, s.handleSDKFail)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-report-cost", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/cost",
		Summary: "Report run cost", Description: "Records what this execution of the run has cost so far, as a total, and applies the run's per-run cost budgets to everything it has spent. When stop is true a budget was passed: a block budget ends a running run as non-retryable, and a hold budget pauses it. A report that would take the run past the project's max_reported_cost_per_run_microusd is rejected with 400 and the code run_cost_cap_exceeded, and records nothing.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 410, 422, 500, 501},
	}, s.handleSDKCost)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-spawn", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/spawn",
		Summary: "Spawn a child run", Description: "Spawns a child run from within the current run for fan-out patterns. The child passes the same limits as a trigger, and a disabled or paused job refuses it. The project settings max_child_runs and max_lineage_depth bound how many runs a run starts and how deep its chain goes.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 429, 500},
	}, s.handleSDKSpawn)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-continue", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/continue",
		Summary: "Continue execution", Description: "Signals that the run should continue with a new execution step. The new run passes the same limits as a trigger, a disabled or paused job refuses it, and it counts toward max_child_runs and max_lineage_depth of the project settings.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 429, 500},
	}, s.handleSDKContinue)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-wait-for-event", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/wait-for-event",
		Summary: "Wait for an external event", Description: "Pauses the run until an external event with the specified key is received. A key that starts with spawn-await: belongs to the server and is refused with 400.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 409, 429, 500},
	}, s.handleSDKWaitForEvent)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-set-state", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/state",
		Summary: "Set run state", Description: "Sets a key-value pair in the run's state store.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKSetState)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-list-state", Method: http.MethodGet, Path: "/sdk/v1/runs/{runID}/state",
		Summary: "List run state", Description: "Returns all key-value pairs in the run's state store.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKListState)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-get-state", Method: http.MethodGet, Path: "/sdk/v1/runs/{runID}/state/{key}",
		Summary: "Get a state value", Description: "Returns a specific value from the run's state store by key.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleSDKGetState)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-delete-state", Method: http.MethodDelete, Path: "/sdk/v1/runs/{runID}/state/{key}",
		Summary: "Delete a state value", Description: "Removes a key-value pair from the run's state store.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKDeleteState)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-stream-chunk", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/stream",
		Summary: "Send a stream chunk", Description: "Sends a streaming chunk for real-time output from runs.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKStreamChunk)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-resources", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/resources",
		Summary: "Report resource utilization", Description: "Reports the CPU and memory use of the run. The sample is stored only while the run is in debug mode; the answer is the same either way.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKResources)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-resource-snapshot", Method: http.MethodPost, Path: "/sdk/v1/runs/{runID}/resource-snapshot",
		Summary: "Save a resource snapshot", Description: "Reports the resource use of the run at one moment. It is stored only while the run is in debug mode, which stored in the answer says. Memory above 90% of its limit is an event of the run in any mode.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 500},
	}, s.handleSDKResourceSnapshot)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-set-memory", Method: http.MethodPost, Path: routeSDKRunsRunIDMemoryKey,
		Summary: "Set a memory value", Description: "Stores a value in persistent memory that survives across run attempts.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleSDKSetMemory)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-get-memory", Method: http.MethodGet, Path: routeSDKRunsRunIDMemoryKey,
		Summary: "Get a memory value", Description: "Retrieves a value from persistent memory by key.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleSDKGetMemory)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-list-memory", Method: http.MethodGet, Path: "/sdk/v1/runs/{runID}/memory",
		Summary: "List memory entries", Description: "Returns all key-value pairs in persistent memory for the run's job.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleSDKListMemory)

	RegisterTypedOp(api, OpMeta{
		ID: "sdk-delete-memory", Method: http.MethodDelete, Path: routeSDKRunsRunIDMemoryKey,
		Summary: "Delete a memory value", Description: "Removes a key-value pair from persistent memory.",
		Tags: []string{tagSDK}, Security: bearerSecurity, Errors: []int{400, 401, 404, 500},
	}, s.handleSDKDeleteMemory)
}

func registerCostBudgetOps(api huma.API, s *Server) {
	errs := []int{400, 401, 403, 404, 500, 501}
	RegisterTypedOp(api, OpMeta{
		ID: "list-cost-budgets", Method: http.MethodGet, Path: "/v1/cost-budgets",
		Summary: "List cost budgets", Description: "Returns the project's and its jobs' cost budgets with what each has spent in its current period.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: errs,
	}, s.handleListCostBudgets)
	RegisterTypedOp(api, OpMeta{
		ID: "put-cost-budget", Method: http.MethodPut, Path: "/v1/cost-budgets",
		Summary: "Set a cost budget", Description: "Creates the project or job budget for a period, or changes its limit and action.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: errs,
	}, s.handlePutCostBudget)
	RegisterTypedOp(api, OpMeta{
		ID: "delete-cost-budget", Method: http.MethodDelete, Path: "/v1/cost-budgets/{budgetID}",
		Summary: "Delete a cost budget", Description: "Removes a project or job budget.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: errs,
	}, s.handleDeleteCostBudget)
	RegisterTypedOp(api, OpMeta{
		ID: "list-org-cost-budgets", Method: http.MethodGet, Path: "/v1/organizations/{orgID}/cost-budgets",
		Summary: "List organization cost budgets", Description: "Returns the budgets that span the organization's projects, and the timezone their periods follow. Requires an organization key, or a signed-in owner or admin of the organization.",
		Tags: []string{tagOrganizations}, Security: bearerSecurity, Errors: errs,
	}, s.handleListOrgCostBudgets)
	RegisterTypedOp(api, OpMeta{
		ID: "put-org-cost-budget", Method: http.MethodPut, Path: "/v1/organizations/{orgID}/cost-budgets",
		Summary: "Set an organization cost budget", Description: "Creates the organization budget for a period, or changes its limit and action. Requires an organization key, or a signed-in owner or admin of the organization.",
		Tags: []string{tagOrganizations}, Security: bearerSecurity, Errors: errs,
	}, s.handlePutOrgCostBudget)
	RegisterTypedOp(api, OpMeta{
		ID: "delete-org-cost-budget", Method: http.MethodDelete, Path: "/v1/organizations/{orgID}/cost-budgets/{budgetID}",
		Summary: "Delete an organization cost budget", Description: "Removes an organization budget. Requires an organization key, or a signed-in owner or admin of the organization.",
		Tags: []string{tagOrganizations}, Security: bearerSecurity, Errors: errs,
	}, s.handleDeleteOrgCostBudget)
	RegisterTypedOp(api, OpMeta{
		ID: "put-org-cost-budget-timezone", Method: http.MethodPut, Path: "/v1/organizations/{orgID}/cost-budget-timezone",
		Summary: "Set the organization budget timezone", Description: "Sets the timezone in which the days and months of organization budgets begin. Requires an organization key, or a signed-in owner or admin of the organization.",
		Tags: []string{tagOrganizations}, Security: bearerSecurity, Errors: errs,
	}, s.handlePutOrgCostTimezone)
	RegisterTypedOp(api, OpMeta{
		ID: "list-cost-holds", Method: http.MethodGet, Path: "/v1/cost-holds",
		Summary: "List held runs", Description: "Returns the project's runs that cost budgets paused for a person.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: errs,
	}, s.handleListCostHolds)
	RegisterTypedOp(api, OpMeta{
		ID: "approve-cost-hold", Method: http.MethodPost, Path: "/v1/cost-holds/{runID}/approve",
		Summary: "Approve a held run", Description: "Lets a held run pass the budgets that hold it and queues it. Budgets that block still apply. A project or job budget needs projects:manage in the project; an organization budget needs an organization key or a signed-in owner or admin of the organization.",
		Tags: []string{tagUsage}, Security: bearerSecurity, Errors: []int{400, 401, 403, 404, 409, 500, 501},
	}, s.handleApproveCostHold)
}
