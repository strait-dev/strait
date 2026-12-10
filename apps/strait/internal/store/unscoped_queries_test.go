package store

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A new query takes a scope. The two lists below hold every query of the store
// that takes none, under how its tenant is bound: a query that gains a scope
// leaves its list, and nothing joins one without saying why in review.

// unscopedReads is the Get, List and Count methods.
var unscopedReads = map[string][]string{
	// To convert. The statement filters on the id, and nothing makes the caller
	// show where the id came from.
	"takes the project or organization id as a string and binds it": {
		"CountActiveEventTriggersByProject", "CountCronJobsByOrg", "CountEnvironmentsByOrg",
		"CountEnvironmentsByProject", "CountExecutingRunsByOrg", "CountLogDrainsByOrg",
		"CountNotificationChannelsByProject", "CountProjectActiveRuns", "CountProjectAdmissionRuns", "CountProjectQueuedRuns",
		"CountWebhookSubscriptionsByOrg", "CountWebhookSubscriptionsByProject", "GetAuditEvent", "GetAuditEventDeadletter", "GetAuditExportRowCap", "GetAuditSigningKey",
		"GetEventTriggerByEventKeyForProject", "GetNotificationChannel", "GetOpenWorkerTaskByAssignment", "GetOpenWorkerTaskByRunID",
		"GetQuarantinedOutbox", "GetWorkflowBySlug",
		"GetWorkflowSnapshot", "ListAPIKeysByOrg",
		"ListAPIKeysExpiringSoon", "ListAuditEventsDeadletterByProject",
		"ListEnabledNotificationChannels",
		"ListEnabledNotificationChannelsByProjectIDs", "ListQuarantinedOutbox",
		"ListWebhookSubscriptions", "ListWorkerTasksByWorker", "ListWorkflowSnapshotsByWorkflow",
	},
	// A request that has a project reads these through their scoped forms.
	// A request on the internal secret that named no project still reads by id,
	// and that call would have to name its project before these could go.
	"read by id where the caller may have no project": {
		"GetJob", "GetRun", "GetWebhookSubscription", "GetWorkflow", "GetWorkflowRun",
	},
	// To convert. The caller checks the tenant of the row it gets or of the parent
	// it names.
	"keyed by the id of a row or of its parent, with no tenant filter of its own": {
		"CountActiveRunsForJob", "CountActiveWorkflowRunsByVersion", "CountBatchBufferItems",
		"CountIncompleteCompensationRuns", "CountNonTerminalStepRuns", "CountRunIterations",
		"CountRunningWorkflowRuns", "CountRunsForJobSince", "GetCostGateDefaultAction",
		"GetDebugBundle", "GetEventTriggerByEventKey",
		"GetEventTriggerByJobRunID", "GetEventTriggerByStepRunID", "GetJobAtVersion",
		"GetJobCostEstimate", "GetJobDependencyListVersion",
		"GetJobHealthStats", "GetJobHealthStatsForWindows", "GetJobSLO",
		"GetLatestCheckpoint", "GetOrCreateWorkflowSnapshot", "GetRunByIdempotencyKey",
		"GetRunState", "GetRunStatus", "GetRunTokenState",
		"GetRunWithCacheVersion", "GetRunsByIDs", "GetStepOutputs", "GetStepRunByJobRunID",
		"GetStepRunByWorkflowRunAndRef", "GetWebhookSubscriptionSecrets",
		"GetWorkerProjectByID", "GetWorkerTask", "GetWorkflowRunWithCacheVersion", "GetWorkflowRunsByParent", "GetWorkflowStep",
		"GetWorkflowStepApprovalByStepRunID", "GetWorkflowStepCompletionSummary", "GetWorkflowStepRun",
		"GetWorkflowVersion", "GetWorkflowVersionByVersionID", "ListActiveWorkflowVersions",
		"ListBatchBufferItems", "ListChildRuns", "ListDependentsByDependencyJob", "ListEvents", "ListEventsAsc", "ListEventsByRunFiltered",
		"ListFailedStepRunRefs", "ListJobDependencies",
		"ListJobSLOs", "ListRunCheckpoints", "ListRunLineage", "ListRunOutputs",
		"ListRunResourceSnapshots", "ListRunState",
		"ListRunnableStepRunsByWorkflowRun", "ListRunningStepRunsByWorkflowRun", "ListRunsByJob",
		"ListStepRunStatusesByWorkflowRun", "ListStepRunsByWorkflowRun", "ListStepsByWorkflow",
		"ListStepsByWorkflowVersion", "ListUncountedStepRuns", "ListWaitingRunsByJobIDs", "ListWorkflowRunLabels",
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
		"ListExpiredRuns",
		"ListFlushableBatches", "ListOrgsWithExecutingRuns", "ListOrphanedStepRuns",
		"ListPendingRunWebhookDeliveries", "ListPendingWebhookRetries", "ListQueueDepthByJob",
		"ListReceivedEventTriggersWithStaleSteps", "ListRecoverableStaleWorkerTaskRunIDs",
		"ListStaleRuns", "ListStalledWorkflowRuns",
		"ListWaitingStepRunsWithoutWait",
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

// unscopedStatements is every other query.
var unscopedStatements = map[string][]string{
	"takes the project or organization id as a string": {
		"ApproveDeviceCode", "ApproveDeviceCodeByUserCode", "BulkCountExecutingRunsByOrg", "CreateDeviceCode",
		"CreateJobWithCronScheduleLimit", "CreateLogDrainWithOrgLimit", "CreateWebhookSubscriptionWithLimits",
		"CreateWebhookSubscriptionWithOrgLimit", "CronFireKept", "CronWorkflowRunExists", "DLQDepth",
		"DLQDepthByProject", "DeactivateExcessCronJobs", "DeactivateExcessEnvironments",
		"DeactivateExcessLogDrains", "DeactivateExcessNotificationChannelsByProject",
		"DeactivateExcessWebhookSubscriptions", "DeleteAuditEventDeadletter", "DeleteEventSource",
		"DeleteLogDrain", "DeleteNotificationChannel", "DeleteResourcePolicy", "DeleteTagPolicy",
		"DropAuditEventDeadletterWithAudit", "EnforceCronScheduleLimit", "FinalizeDeploymentVersion",
		"KeepCronFire", "LockProjectAdmission", "LockProjectsAdmission", "MarkOpenWorkerTaskResultReceivedByRunID",
		"MarkWorkerTaskResultReceivedByAssignment", "MaskOldestDLQRow", "PromoteDeploymentVersion",
		"PurgeQuarantinedOutbox", "RemoveMemberRole", "RenewWorkerStreamLease", "ReplayAuditEventDeadletter",
		"ReplayWebhookDelivery", "RequeueOpenWorkerTask", "RequeueOpenWorkerTasks", "ResolveOrgScope",
		"RetryQuarantinedOutbox", "RollbackDeploymentVersion", "RotateAuditSigningKey", "SeedProjectSystemRoles",
		"SetAuditExportRowCap", "SetProjectContext", "SetWorkerStatus", "StreamAuditEvents", "StreamJobs",
		"StreamRuns", "StreamWorkflows", "SumProjectDailyCostMicrousd", "TryAcquireCronFire", "UpdateEventSource",
		"UpdateLogDrain", "UserHasProjectAccess", "VerifyAuditChain", "VerifyAuditChainIncremental",
	},
	"writes records that name their own project": {
		"AppendAuditEvents", "AppendAuditEventsUnannounced", "AssignMemberRole", "ClaimCronFires",
		"ClaimTriggerKey", "CreateAPIKey", "CreateAuditEventDeadletter", "CreateBatchOperation",
		"CreateCanaryDeployment", "CreateDeploymentVersion", "CreateEventSource", "CreateEventTrigger",
		"CreateJob", "CreateJobSLO", "CreateLogDrain", "CreateNotificationChannel",
		"CreateNotificationChannelWithProjectLimit", "CreateNotificationDelivery", "CreateProjectRole",
		"CreateResourcePolicy", "CreateRotatedAPIKey", "CreateRun", "CreateTagPolicy", "CreateWebhookDelivery",
		"CreateWebhookSubscription", "CreateWorkerTask", "CreateWorkflow", "CreateWorkflowRun",
		"CreateWorkflowRunBootstrap", "DLQDepths", "EnqueueRunWebhook", "FlushWorkerLiveness",
		"InsertBatchBufferItem", "InsertDebouncePendingIfAbsent", "InsertOutboxEvents", "InsertRun",
		"MoveSchedules", "ProvisionProject", "RegisterWorker", "SetTriggerKeyRun",
		"UpdateClaimedNotificationDelivery", "UpdateClaimedWebhookDeliveries", "UpdateNotificationChannel",
		"UpdateWebhookDelivery", "UpsertDebouncePending", "UpsertWorkflowPolicy",
	},
	"keyed by the id of a row or of its parent, with no tenant filter of its own": {
		"AdvanceLogDrain", "AreJobDependenciesSatisfied", "AwaitRunChild", "BatchUpdateHeartbeat",
		"BulkCancelRuns", "CancelActiveRunsForJob", "CancelActiveRunsForJobExcept", "CancelChildRunsByParentIDs",
		"CancelDescendantsOfRuns", "CancelEventTriggerByJobRun", "CancelEventTriggersByWorkflowRun",
		"CancelJobRunsByWorkflowRun", "CancelNonTerminalStepRuns", "CancelRunDescendants",
		"CancelRunsReplacedByCronFire", "ClaimDueDebouncePending", "ClaimDueDebouncePendingInTx", "ClearRetry",
		"CompleteDebouncePending", "CompleteDebouncePendingInTx", "CopyRunState", "CreateCompensationRun",
		"CreateEventSubscription", "CreateJobDependency", "CreateRunCheckpoint", "CreateRunIteration",
		"CreateRunIterationForActiveRun", "CreateRunResourceSnapshot", "CreateWorkflowRunLabels",
		"CreateWorkflowStep", "CreateWorkflowStepApproval", "CreateWorkflowStepDecision",
		"CreateWorkflowStepDecisions", "CreateWorkflowStepRun", "CreateWorkflowVersionSnapshot", "DeadLetterTimer",
		"DeferLogDrain", "DelayTimer", "DeleteBatchBufferItems", "DeleteDebouncePending", "DeleteJobSLO",
		"DeleteRunState", "DeleteStepsByWorkflow", "DeleteWorkflow", "DisableAPIKeyAutoRotation",
		"DrainBatchBuffer", "DrainBatchBufferInTx", "FindRecentRunByPayload", "FinishSleeps", "HoldRunClaim",
		"IncrementAuditDeadletterAttempt", "IncrementStepRunAttempt", "InsertEvent", "InsertSLOEvaluation",
		"LockRunsOfEventWaits", "LockWorkflowRuns", "LockWorkflowRunsOfTimers", "LockWorkflowStep",
		"LockWorkflowStepByJobRunID", "LockWorkflowStepsByJobRunIDs", "MarkAPIKeyRotated",
		"MarkApprovalStepWaiting", "MarkAuditDeadletterReclaimed", "MarkCompensationRunStarted",
		"MarkCompensationRunTerminalByJobRunID", "MarkJobRunsPausedByWorkflowRun", "MarkOutboxClaimsAckedInTx",
		"MarkOutboxClaimsReadyInTx", "MarkOutboxConsumed", "MarkOutboxConsumedInTx", "MarkOutboxErroredInTx",
		"MarkWorkerTaskResultReceived", "MoveRuns", "PinLogDrainBatch", "ReopenWaitingStepRun",
		"RequeuePausedJobRuns", "RequeuePausedRuns", "RescheduleDebouncePending",
		"ResetWorkerTaskFinalizingToResultReceived", "ResolveStepRuns", "ResumeFromReceivedWait",
		"RetryStepAdvances", "ScheduleRetry", "SkipStepRunsByRefs", "SnoozeRunWithLock", "StartStepRuns",
		"SumRunCostMicrousd", "TakeTimer", "TimeOutApprovals", "TimeOutEventWaits", "TouchAPIKeyLastUsed",
		"TrimRecordChain", "UpdateEventTriggerNotifyStatus", "UpdateEventTriggerStatus",
		"UpdateEventTriggerStatusFrom", "UpdateHeartbeat", "UpdateRunMetadata", "UpdateRunStatus",
		"UpdateRunStatusForActiveRun", "UpdateRunStatusForActiveRunTrimmed", "UpdateRunStatusReturningOld",
		"UpdateRunStatusTrimmed", "UpdateStepRunStatus", "UpdateStepRunStatusFrom", "UpdateWorkerTaskStatus",
		"UpdateWorkflow", "UpdateWorkflowRunStatus", "UpdateWorkflowStepApproval", "UpsertRunOutput",
		"UpsertRunState",
	},
	"works across projects for a background loop and takes no SystemScope": {
		"ActivateDueRuns", "ActivateScheduledRuns", "AggregateCostStatsHourly", "AggregateHourlyStats",
		"ArchiveConsumedOutboxBatch", "ClaimDueWebhookDeliveries", "ClaimOutboxInTx",
		"ClaimPendingNotificationDeliveries", "ClaimRecoverableWorkerTaskResults", "CleanupExpiredDeviceCodes",
		"DeleteAuditDeadletterOlderThan", "DeleteAuditDeadletterOlderThanWithAudit",
		"DeleteEventTriggersFinishedBefore", "DeleteExpiredIdempotencyEntries", "DeleteExpiredJobMemory",
		"DeleteOldWebhookDeliveries", "DeleteOutboxHistoryPastRetention", "DeleteStaleOfflineWorkers",
		"DeleteWorkflowRunsFinishedBefore", "EvictStaleWorkers", "EvictStaleWorkersExcept",
		"EvictStaleWorkersExceptRefs", "MaskOldDLQRows", "NextScheduleDelay", "NextTimerDelay",
		"OldestClaimableOutboxAge", "OldestUnconsumedOutboxAge", "OldestUnmaskedDLQAge",
		"PruneSLOEvaluationsBefore", "PurgeDeadAPIKeys", "PurgeQuarantinedOutboxOlderThan", "QueueStats",
		"QueuedRunsUpTo", "ReadyRetries", "ReclaimExpiredOutboxClaimsInTx", "RecoverStaleWorkerTasks",
		"RecoverStaleWorkerTasksExcept", "RecoverStaleWorkerTasksExceptRefs", "ReleaseDueRetries",
		"ResetStuckWebhookDeliveries", "ScheduleStepRepairs", "TakeDueTimers", "WakeSnoozedRuns",
	},
	"looked up by a secret before the caller has a project": {
		"ExchangeDeviceCode",
	},
	"writes no tenant row, or creates the tenant": {
		"AdvisoryXactLock", "AtomicRecordHealthResult", "AuditEventsDMLRestricted", "BumpCacheNamespaceVersion",
		"CanDispatchEndpoint", "CheckMigrationState", "ClaimEndpointHealthProbe", "CreateProject",
		"DropPartitionIfEmptyWithTimeout", "DropPartitionWithTimeout", "EnsureCacheNamespaceVersion",
		"EnsureOutboxHistoryPartitions", "Explain", "IsSessionRevoked", "LockAdmission",
		"PartitionEstimatedRowCount", "PartitionExists", "PartitionRowCount", "Ping", "PostgresSettings",
		"RecordEndpointCircuitFailure", "RecordEndpointCircuitSuccess", "ReindexIndexConcurrently",
		"ReleaseAdvisoryLock", "RevokeSessions", "TryAdvisoryLock", "UpsertEndpointHealthScore",
		"UpsertKnownActor", "UpsertPlanBaseline",
	},
	"runs the caller's statements, or sets the session up for them": {
		"AcquireConn", "CheckPoolScope", "ContextReadingFrom", "ContextWithTx", "EnterPlatformScope",
		"OutboxScope", "ResetAdmissionTimeouts", "RunInTx", "RunWithAdvisoryLock", "ScanAll", "ScanOne",
		"SetAdmissionTimeouts", "WithSavepoint", "WithTx", "WithTxQueries",
	},
}

func TestEveryStoreQueryTakesAScope(t *testing.T) {
	t.Parallel()

	t.Run("DB-024 every query of every store file takes a scope or is listed", func(t *testing.T) {
		t.Parallel()
		var listed []string
		for _, lists := range []map[string][]string{unscopedReads, unscopedStatements} {
			for _, names := range lists {
				listed = append(listed, names...)
			}
		}
		assert.ElementsMatch(t, unscopedStoreQueries(t), listed)
	})
}

// unscopedStoreReads is the Get, List and Count methods among the unscoped
// queries.
func unscopedStoreReads(t *testing.T) []string {
	t.Helper()
	return slices.DeleteFunc(unscopedStoreQueries(t), func(name string) bool {
		return !strings.HasPrefix(name, "Get") && !strings.HasPrefix(name, "List") && !strings.HasPrefix(name, "Count")
	})
}

// unscopedStoreQueries parses every file of the package for the queries whose
// parameters hold no scope type: the exported methods of Queries that take a
// context, and the exported functions that take a context and a database.
func unscopedStoreQueries(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	scopes := []string{"Scope", "ProjectScope", "TenantScope", "OrgScope", "SystemScope"}
	databases := []string{"DBTX", "pgx.Tx", "OutboxTx", "Querier"}
	var queries []string
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || !fn.Name.IsExported() {
				continue
			}
			var params []string
			for _, field := range fn.Type.Params.List {
				params = append(params, types.ExprString(field.Type))
			}
			if len(params) == 0 || params[0] != "context.Context" {
				continue
			}
			switch {
			case fn.Recv != nil && types.ExprString(fn.Recv.List[0].Type) != "*Queries":
				continue
			case fn.Recv == nil && !slices.ContainsFunc(params, func(p string) bool { return slices.Contains(databases, p) }):
				continue
			case slices.ContainsFunc(params, func(p string) bool { return slices.Contains(scopes, p) }):
				continue
			}
			queries = append(queries, fn.Name.Name)
		}
	}
	require.NotEmpty(t, queries)
	return queries
}
