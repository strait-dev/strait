package domain

import (
	"fmt"
	"slices"
)

// The permissions of the v2 API: what an API key, a role, a policy or a token may hold. Each area has its own pair,
// named by the resource and then read or write, and a few verbs of their own.
const (
	PermissionAll = "*"

	PermissionJobsRead         = "jobs:read"
	PermissionJobsWrite        = "jobs:write"
	PermissionJobsTrigger      = "jobs:trigger"
	PermissionPipelinesRead    = "pipelines:read"
	PermissionPipelinesWrite   = "pipelines:write"
	PermissionPipelinesTrigger = "pipelines:trigger"
	PermissionWorkflowsRead    = "workflows:read"
	PermissionWorkflowsWrite   = "workflows:write"
	PermissionWorkflowsTrigger = "workflows:trigger"

	PermissionRunsRead          = "runs:read"
	PermissionRunsWrite         = "runs:write"
	PermissionDeadLettersRead   = "dead-letters:read"
	PermissionDeadLettersReplay = "dead-letters:replay"
	PermissionDeadLettersPurge  = "dead-letters:purge"

	PermissionSchedulesRead     = "schedules:read"
	PermissionSchedulesWrite    = "schedules:write"
	PermissionEventsRead        = "events:read"
	PermissionEventsWrite       = "events:write"
	PermissionEventsSend        = "events:send"
	PermissionApprovalsRead     = "approvals:read"
	PermissionApprovalsDecide   = "approvals:decide"
	PermissionEnvironmentsRead  = "environments:read"
	PermissionEnvironmentsWrite = "environments:write"
	PermissionSecretsRead       = "secrets:read"
	PermissionSecretsWrite      = "secrets:write"
	PermissionDeploymentsRead   = "deployments:read"
	PermissionDeploymentsWrite  = "deployments:write"

	PermissionWebhooksRead       = "webhooks:read"
	PermissionWebhooksWrite      = "webhooks:write"
	PermissionNotificationsRead  = "notifications:read"
	PermissionNotificationsWrite = "notifications:write"
	PermissionLogDrainsRead      = "log-drains:read"
	PermissionLogDrainsWrite     = "log-drains:write"

	PermissionWorkersRead    = "workers:read"
	PermissionWorkersWrite   = "workers:write"
	PermissionWorkersConnect = "workers:connect"

	PermissionUsageRead      = "usage:read"
	PermissionUsageWrite     = "usage:write"
	PermissionStatsRead      = "stats:read"
	PermissionAuditRead      = "audit:read"
	PermissionProjectsRead   = "projects:read"
	PermissionProjectsManage = "projects:manage"
	PermissionAPIKeysManage  = "api-keys:manage"
	PermissionRBACManage     = "rbac:manage"
)

var permissions = []string{
	PermissionAll,
	PermissionJobsRead, PermissionJobsWrite, PermissionJobsTrigger,
	PermissionPipelinesRead, PermissionPipelinesWrite, PermissionPipelinesTrigger,
	PermissionWorkflowsRead, PermissionWorkflowsWrite, PermissionWorkflowsTrigger,
	PermissionRunsRead, PermissionRunsWrite,
	PermissionDeadLettersRead, PermissionDeadLettersReplay, PermissionDeadLettersPurge,
	PermissionSchedulesRead, PermissionSchedulesWrite,
	PermissionEventsRead, PermissionEventsWrite, PermissionEventsSend,
	PermissionApprovalsRead, PermissionApprovalsDecide,
	PermissionEnvironmentsRead, PermissionEnvironmentsWrite,
	PermissionSecretsRead, PermissionSecretsWrite,
	PermissionDeploymentsRead, PermissionDeploymentsWrite,
	PermissionWebhooksRead, PermissionWebhooksWrite,
	PermissionNotificationsRead, PermissionNotificationsWrite,
	PermissionLogDrainsRead, PermissionLogDrainsWrite,
	PermissionWorkersRead, PermissionWorkersWrite, PermissionWorkersConnect,
	PermissionUsageRead, PermissionUsageWrite,
	PermissionStatsRead, PermissionAuditRead,
	PermissionProjectsRead, PermissionProjectsManage,
	PermissionAPIKeysManage, PermissionRBACManage,
}

// Permissions returns every permission of the v2 API, the wildcard first.
func Permissions() []string { return slices.Clone(permissions) }

// ValidPermission reports whether name is a permission of the v2 API.
func ValidPermission(name string) bool { return slices.Contains(permissions, name) }

// ValidatePermissions refuses a list with a name that is no permission of the v2 API.
func ValidatePermissions(names []string) error {
	for _, name := range names {
		if !ValidPermission(name) {
			return fmt.Errorf("unknown permission: %q", name)
		}
	}
	return nil
}

// HasScope reports whether a list holds a permission or the wildcard. An empty list holds nothing.
func HasScope(scopes []string, required string) bool {
	return slices.Contains(scopes, PermissionAll) || slices.Contains(scopes, required)
}

// BuiltInRolePermissions are the permissions of the built-in roles. Only admin manages log drains, webhooks, secrets,
// budgets, keys, roles and members: a role that manages members can remove the admins and rewrite who holds what.
var BuiltInRolePermissions = map[string][]string{
	"admin": {PermissionAll},
	"operator": {
		PermissionJobsRead, PermissionJobsWrite, PermissionJobsTrigger,
		PermissionPipelinesRead, PermissionPipelinesWrite, PermissionPipelinesTrigger,
		PermissionWorkflowsRead, PermissionWorkflowsWrite, PermissionWorkflowsTrigger,
		PermissionRunsRead, PermissionRunsWrite,
		PermissionDeadLettersRead, PermissionDeadLettersReplay,
		PermissionSchedulesRead, PermissionSchedulesWrite,
		PermissionEventsRead, PermissionEventsWrite, PermissionEventsSend,
		PermissionApprovalsRead, PermissionApprovalsDecide,
		PermissionEnvironmentsRead, PermissionEnvironmentsWrite,
		PermissionSecretsRead,
		PermissionDeploymentsRead, PermissionDeploymentsWrite,
		PermissionNotificationsRead, PermissionNotificationsWrite,
		PermissionLogDrainsRead,
		PermissionWorkersRead, PermissionWorkersWrite,
		PermissionUsageRead, PermissionStatsRead, PermissionProjectsRead,
	},
	"viewer": {
		PermissionJobsRead, PermissionPipelinesRead, PermissionWorkflowsRead,
		PermissionRunsRead, PermissionDeadLettersRead,
		PermissionSchedulesRead, PermissionEventsRead, PermissionApprovalsRead, PermissionEnvironmentsRead,
		PermissionDeploymentsRead, PermissionNotificationsRead, PermissionLogDrainsRead, PermissionWorkersRead,
		PermissionUsageRead, PermissionStatsRead, PermissionProjectsRead,
	},
	"triggerer": {
		PermissionJobsRead, PermissionJobsTrigger,
		PermissionPipelinesRead, PermissionPipelinesTrigger,
		PermissionWorkflowsRead, PermissionWorkflowsTrigger,
		PermissionRunsRead, PermissionDeadLettersRead,
		PermissionSchedulesRead, PermissionEventsRead, PermissionEventsSend, PermissionApprovalsRead,
		PermissionEnvironmentsRead, PermissionDeploymentsRead, PermissionNotificationsRead, PermissionLogDrainsRead,
		PermissionWorkersRead, PermissionUsageRead, PermissionProjectsRead,
	},
}

var cliDefaultPermissions = []string{
	PermissionJobsRead, PermissionJobsWrite, PermissionJobsTrigger,
	PermissionPipelinesRead, PermissionPipelinesWrite, PermissionPipelinesTrigger,
	PermissionWorkflowsRead, PermissionWorkflowsWrite, PermissionWorkflowsTrigger,
	PermissionRunsRead, PermissionRunsWrite, PermissionDeadLettersRead,
	PermissionSchedulesRead, PermissionSchedulesWrite,
	PermissionEventsRead, PermissionEventsWrite, PermissionEventsSend,
	PermissionApprovalsRead, PermissionApprovalsDecide,
	PermissionEnvironmentsRead, PermissionEnvironmentsWrite,
	PermissionSecretsRead, PermissionSecretsWrite,
	PermissionDeploymentsRead, PermissionDeploymentsWrite,
	PermissionWebhooksRead, PermissionWebhooksWrite,
	PermissionNotificationsRead, PermissionNotificationsWrite,
	PermissionLogDrainsRead,
	PermissionWorkersRead, PermissionWorkersWrite,
	PermissionUsageRead, PermissionStatsRead, PermissionProjectsRead,
}

// CLIDefaultPermissions returns the permissions of a key that a CLI sign-in makes: the daily work, without managing
// projects, keys, roles, budgets or log drains, so that a lost key opens less.
func CLIDefaultPermissions() []string { return slices.Clone(cliDefaultPermissions) }
