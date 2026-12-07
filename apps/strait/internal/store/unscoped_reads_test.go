package store

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// unscopedReads lists every Get, List and Count of the store that takes no scope,
// under how its tenant is bound. A new read takes a scope or is listed here, and
// a read that gains one leaves the list.
var unscopedReads = map[string][]string{
	// To convert. The statement filters on the id, and nothing makes the caller
	// show where the id came from.
	"takes the project or organization id as a string and binds it": {
		"CountActiveEventTriggersByProject", "CountCronJobsByOrg", "CountEnvironmentsByOrg",
		"CountEnvironmentsByProject", "CountEventTriggersFinishedBeforeForProject",
		"CountExecutingRunsByOrg", "CountLogDrainsByOrg", "CountNotificationChannelsByProject",
		"CountProjectActiveRuns", "CountProjectQueuedRuns", "CountWebhookSubscriptionsByOrg",
		"CountWebhookSubscriptionsByProject", "GetApprovalStats", "GetAuditEvent",
		"GetAuditEventDeadletter", "GetAuditExportRowCap", "GetAuditSigningKey", "GetCostAnalytics",
		"GetCostOutliers", "GetCostTrends", "GetDeploymentVersion", "GetEventSource",
		"GetEventSourceByName", "GetEventTriggerByEventKeyForProject", "GetEventTriggerStats",
		"GetLogDrain", "GetMemberRole", "GetNotificationChannel", "GetOpenWorkerTaskByAssignment",
		"GetOpenWorkerTaskByRunID", "GetPerformanceAnalytics", "GetQuarantinedOutbox",
		"GetResourcePolicies", "GetTagPolicyActions", "GetTopCosts", "GetUserPermissions",
		"GetUserPermissionsWithVersion", "GetWebhookDelivery", "GetWorker", "GetWorkflowBySlug",
		"GetWorkflowPolicyByProject", "GetWorkflowSnapshot", "ListAPIKeysByOrg",
		"ListAPIKeysByProject", "ListAPIKeysExpiringSoon", "ListAuditEvents",
		"ListAuditEventsDeadletterByProject", "ListDeadLetterRuns", "ListDeadLetterRunsFiltered",
		"ListDeploymentVersions", "ListEnabledNotificationChannels",
		"ListEnabledNotificationChannelsByProjectIDs", "ListEventSources",
		"ListEventTriggersByKeyPrefix", "ListEventTriggersByProject",
		"ListLogDrains", "ListNotificationChannels", "ListNotificationDeliveries",
		"ListProjectMembers", "ListProjectRoles", "ListQuarantinedOutbox", "ListResourcePolicies",
		"ListRunsByProject", "ListRunsByProjectFiltered", "ListRunsByTag", "ListTagPolicies",
		"ListWebhookDeliveries", "ListWebhookSubscriptions", "ListWorkerTasksByWorker", "ListWorkers",
		"ListWorkflowRunsByProject", "ListWorkflowRunsByTag", "ListWorkflowSnapshotsByWorkflow",
		"ListWorkflows", "ListWorkflowsByTag",
	},
	// To convert. The caller checks the tenant of the row it gets or of the parent
	// it names. A caller on the internal secret with no project learns the project
	// from GetJob, GetRun, GetWorkflow and their like, so those need that call to
	// name its project first.
	"keyed by the id of a row or of its parent, with no tenant filter of its own": {
		"CountActiveRunsForJob", "CountActiveWorkflowRunsByVersion", "CountBatchBufferItems",
		"CountIncompleteCompensationRuns", "CountNonTerminalStepRuns", "CountRunIterations",
		"CountRunningWorkflowRuns", "CountRunsForJobSince", "GetCostGateDefaultAction",
		"GetDebugBundle", "GetEventTriggerByEventKey",
		"GetEventTriggerByJobRunID", "GetEventTriggerByStepRunID", "GetJob", "GetJobAtVersion",
		"GetJobCostEstimate", "GetJobDependencyListVersion",
		"GetJobHealthStats", "GetJobHealthStatsForWindows", "GetJobMemory", "GetJobMemoryForActiveRun", "GetJobSLO",
		"GetLatestCheckpoint", "GetOrCreateWorkflowSnapshot", "GetRun", "GetRunByIdempotencyKey",
		"GetRunState", "GetRunStateForActiveRun", "GetRunStatus", "GetRunTokenState",
		"GetRunWithCacheVersion", "GetRunsByIDs", "GetStepOutputs", "GetStepRunByJobRunID",
		"GetStepRunByWorkflowRunAndRef", "GetWebhookSubscription", "GetWebhookSubscriptionSecrets",
		"GetWorkerProjectByID", "GetWorkerTask", "GetWorkflow", "GetWorkflowRun",
		"GetWorkflowRunWithCacheVersion", "GetWorkflowRunsByParent", "GetWorkflowStep",
		"GetWorkflowStepApprovalByStepRunID", "GetWorkflowStepCompletionSummary", "GetWorkflowStepRun",
		"GetWorkflowVersion", "GetWorkflowVersionByVersionID", "ListActiveWorkflowVersions",
		"ListBatchBufferItems", "ListChildRuns", "ListDependentsByDependencyJob", "ListEvents", "ListEventsAsc", "ListEventsByRunFiltered",
		"ListFailedStepRunRefs", "ListJobDependencies", "ListJobMemory", "ListJobMemoryForActiveRun",
		"ListJobSLOs", "ListRunCheckpoints", "ListRunLineage", "ListRunOutputs",
		"ListRunResourceSnapshots", "ListRunState", "ListRunStateForActiveRun",
		"ListRunnableStepRunsByWorkflowRun", "ListRunningStepRunsByWorkflowRun", "ListRunsByJob",
		"ListStepRunStatusesByWorkflowRun", "ListStepRunsByWorkflowRun", "ListStepsByWorkflow",
		"ListStepsByWorkflowVersion", "ListWaitingRunsByJobIDs", "ListWorkflowRunLabels",
		"ListWorkflowRuns", "ListWorkflowStepDecisions", "ListWorkflowStepRunsByIDs",
		"ListWorkflowVersions",
	},
	// Platform paths: no request reaches these.
	"reads across projects for a background loop and takes no SystemScope": {
		"CountAuditEventsDeadletter", "CountClaimableOutbox", "CountEventTriggersFinishedBefore",
		"CountPendingRetries", "CountPendingWebhookDeliveries", "CountUnconsumedOutbox",
		"ListAPIKeysDueRotation", "ListAllJobSLOs", "ListApprovalsPastReminderPoint",
		"ListAuditEventsDeadletter", "ListAuditEventsDeadletterWithAttempts", "ListCronWorkflows",
		"ListDLQDepthByJob", "ListDueDebouncePending", "ListDueRuns",
		"ListExpiredEventTriggers", "ListExpiredRuns", "ListExpiredWorkflowStepApprovals",
		"ListFlushableBatches", "ListOrgsWithExecutingRuns", "ListOrphanedStepRuns",
		"ListPendingRunWebhookDeliveries", "ListPendingWebhookRetries", "ListQueueDepthByJob",
		"ListReceivedEventTriggersWithStaleSteps", "ListRecoverableStaleWorkerTaskRunIDs",
		"ListRunsPastDeadline", "ListStaleRuns", "ListStalledWorkflowRuns",
		"ListStepRunsMissingProgression", "ListTimedOutWorkflowRuns", "ListWaitingStepRunsWithoutWait",
	},
	// Platform paths: the secret is what finds the tenant.
	"looked up by a secret before the caller has a project": {
		"GetAPIKeyByHash", "GetDeviceCodeByDeviceCode", "GetDeviceCodeByUserCode",
	},
	"reads no tenant row": {
		"GetCacheNamespaceVersion", "GetEndpointCircuitState", "GetEndpointHealthScore",
		"GetKnownActor", "GetPlanBaseline", "ListOutboxHistoryPartitions",
	},
	"reads nothing: Postgres serves no such analytics": {
		"GetCostByTrigger", "GetCostForecast", "GetEventLatency", "GetEventVolume", "GetJobComparison",
		"GetJobCostRanking", "GetJobHistory", "GetJobReliability", "GetRunDurationDistribution",
		"GetRunFailureReasons", "GetRunSummary", "GetRunTimeline", "GetRunsByTrigger",
		"GetRunsByVersion", "GetTagCost", "GetTagSummary", "GetTopFailingJobs", "GetTopFailingTags",
		"GetTopFailingWebhooks", "GetWebhookDeliveryStats", "GetWebhookEndpointHealth",
		"GetWorkflowCompletionRates", "GetWorkflowStepDurations", "GetWorkflowSummary",
	},
}

func TestUnscopedReadsAreListed(t *testing.T) {
	t.Parallel()

	var listed []string
	for _, names := range unscopedReads {
		listed = append(listed, names...)
	}
	assert.ElementsMatch(t, unscopedStoreReads(t), listed)
}

// unscopedStoreReads parses the package for the exported reads of Queries whose
// parameters hold no scope type.
func unscopedStoreReads(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	scopes := []string{"Scope", "ProjectScope", "TenantScope", "OrgScope", "SystemScope"}
	var reads []string
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || !isQueriesRead(fn) {
				continue
			}
			scoped := slices.ContainsFunc(fn.Type.Params.List, func(field *ast.Field) bool {
				ident, ok := field.Type.(*ast.Ident)
				return ok && slices.Contains(scopes, ident.Name)
			})
			if !scoped {
				reads = append(reads, fn.Name.Name)
			}
		}
	}
	require.NotEmpty(t, reads)
	return reads
}

func isQueriesRead(fn *ast.FuncDecl) bool {
	if fn.Recv == nil || len(fn.Recv.List) != 1 {
		return false
	}
	star, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	receiver, ok := star.X.(*ast.Ident)
	if !ok || receiver.Name != "Queries" {
		return false
	}
	return slices.ContainsFunc([]string{"Get", "List", "Count"}, func(prefix string) bool {
		return strings.HasPrefix(fn.Name.Name, prefix)
	})
}
