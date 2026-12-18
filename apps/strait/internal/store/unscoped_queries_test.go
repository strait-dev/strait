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
		"ReadEndpointDispatch",
		"CountActiveEventTriggersByProject", "CountCronJobsByOrg", "CountEnvironmentsByOrg",
		"CountEnvironmentsByProject", "CountExecutingRunsByOrg", "CountLogDrainsByOrg",
		"CountNotificationChannelsByProject", "CountProjectActiveRuns", "CountProjectAdmissionRuns", "CountProjectQueuedRuns",
		"CountWebhookSubscriptionsByOrg", "CountWebhookSubscriptionsByProject", "GetAuditEvent", "GetAuditEventDeadletter", "GetAuditExportRowCap", "GetAuditSigningKey",
		"GetEventTriggerByEventKeyForProject", "GetNotificationChannel", "GetOpenWorkerTaskByAssignment", "GetOpenWorkerTaskByRunID",
		"GetPipelineBySlug",
		"ListAPIKeysByOrg",
		"ListAPIKeysExpiringSoon", "ListAuditEventsDeadletterByProject",
		"ListEnabledNotificationChannels",
		"ListEnabledNotificationChannelsByProjectIDs",
		"ListWebhookSubscriptions",
	},
	// A request that has a project reads these through their scoped forms.
	// A request on the internal secret that named no project still reads by id,
	// and that call would have to name its project before these could go.
	"read by id where the caller may have no project": {
		"GetJob", "GetRun", "GetWebhookSubscription", "GetPipeline", "GetPipelineRun",
	},
	// To convert. The caller checks the tenant of the row it gets or of the parent
	// it names.
	"keyed by the id of a row or of its parent, with no tenant filter of its own": {
		"CountActiveRunsForJob", "CountActivePipelineRunsByVersion", "CountBatchBufferItems",
		"CountNonTerminalStepRuns", "CountRunIterations",
		"CountRunningPipelineRuns", "CountRunsForJobSince",
		"GetDebugBundle", "GetEventTriggerByEventKey",
		"GetEventTriggerByJobRunID", "GetEventTriggerByStepRunID", "GetJobAtVersion",
		"GetJobCostEstimate", "GetJobDependencyListVersion",
		"GetJobHealthStats", "GetJobHealthStatsForWindows", "GetJobSLO",
		"GetLatestCheckpoint", "GetRunByIdempotencyKey",
		"GetRunState", "GetRunStatus", "GetRunTokenState",
		"GetRunWithCacheVersion", "GetRunsByIDs", "GetStepOutputs", "GetStepRunByJobRunID",
		"GetStepRunByPipelineRunAndRef", "GetWebhookSubscriptionSecrets",
		"GetWorkerProjectByID", "GetWorkerTask", "GetPipelineRunWithCacheVersion", "GetPipelineRunsByIDs", "GetPipelineRunsByParent",
		"GetPipelineStepCompletionSummary", "GetPipelineStepRun",
		"GetPipelineVersion", "GetPipelineVersionByVersionID", "ListActivePipelineVersions",
		"GetWorkflowCallRun", "OpenWorkflowCall", "GetWorkflowRetryPolicy", "LockWorkflowChildrenToCancel", "ListWorkflowEventCandidates",
		"ListBatchBufferItems", "ListDependentsByDependencyJob", "ListEvents", "ListEventsAsc", "ListEventsByRunFiltered",
		"ListFailedStepRunRefs", "ListJobDependencies",
		"ListJobSLOs", "ListJobSLOsByJobIDs", "ListRunCheckpoints", "ListRunOutputs",
		"ListRunResourceSnapshots", "ListRunState",
		"ListRunnableStepRunsByPipelineRun", "ListRunningStepRunsByPipelineRun", "ListRunsByJob",
		"ListStepRunStatusesByPipelineRun", "ListStepRunsByPipelineRun", "ListStepsByPipeline",
		"ListStepsByPipelineVersion", "ListUncountedStepRuns", "ListWaitingRunsByJobIDs", "ListPipelineRunLabels",
		"ListPipelineRuns", "ListPipelineStepDecisions", "ListPipelineStepRunsByIDs",
		"ListPipelineVersions",
	},
	// Platform paths: no request reaches these.
	"reads across projects for a background loop and takes no SystemScope": {
		"CountAuditEventsDeadletter", "CountEventTriggersFinishedBefore",
		"CountPendingRetries", "CountPendingWebhookDeliveries",
		"ListAllJobSLOs",
		"ListAuditEventsDeadletter", "ListAuditEventsDeadletterWithAttempts", "ListCronPipelines",
		"ListDLQDepthByJob", "ListDueDebouncePending", "ListDueRuns",
		"ListExpiredRuns",
		"ListFlushableBatches", "ListOrgsWithExecutingRuns", "ListOrphanedStepRuns",
		"ListPendingRunWebhookDeliveries", "ListPendingWebhookRetries", "ListQueueDepthByJob",
		"ListReceivedEventTriggersWithStaleSteps",
		"ListStaleRuns", "ListStaleWorkflowCalls", "ListStalledPipelineRuns",
		"ListWaitingStepRunsWithoutWait",
	},
	// Platform paths: the secret is what finds the tenant.
	"looked up by a secret before the caller has a project": {
		"GetAPIKeyByHash", "GetDeviceCodeByDeviceCode", "GetDeviceCodeByUserCode",
	},
	"reads no tenant row": {
		"GetCacheNamespaceVersion", "GetDeliveryPause", "GetEndpointCircuitState", "GetEndpointHealthScore",
		"GetKnownActor", "GetPlanBaseline", "ListOutboxHistoryPartitions",
	},
	"reads nothing: Postgres serves no such analytics": {
		"GetCostByTrigger", "GetCostForecast", "GetEventLatency", "GetEventVolume", "GetJobComparison",
		"GetJobCostRanking", "GetJobHistory", "GetJobReliability", "GetRunDurationDistribution",
		"GetRunFailureReasons", "GetRunSummary", "GetRunTimeline", "GetRunsByTrigger",
		"GetRunsByVersion", "GetTagCost", "GetTagSummary", "GetTopFailingJobs", "GetTopFailingTags",
		"GetTopFailingWebhooks", "GetWebhookDeliveryStats", "GetWebhookEndpointHealth",
		"GetPipelineCompletionRates", "GetPipelineStepDurations", "GetPipelineSummary",
	},
}

// unscopedStatements is every other query.
var unscopedStatements = map[string][]string{
	"takes the project or organization id as a string": {
		"ApproveDeviceCode", "ApproveDeviceCodeByUserCode", "BulkCountExecutingRunsByOrg", "CreateDeviceCode",
		"CreateJobWithCronScheduleLimit", "CreateLogDrainWithOrgLimit", "CreateWebhookSubscriptionWithLimits",
		"CreateWebhookSubscriptionWithOrgLimit", "CronFireKept", "CronPipelineRunExists", "DLQDepth",
		"DLQDepthByProject", "DeactivateExcessCronJobs", "DeactivateExcessEnvironments",
		"DeactivateExcessLogDrains", "DeactivateExcessNotificationChannelsByProject",
		"DeactivateExcessWebhookSubscriptions", "DeleteAuditEventDeadletter", "DeleteEventSource",
		"DeleteLogDrain", "DeleteResourcePolicy", "DeleteTagPolicy",
		"DropAuditEventDeadletterWithAudit", "EndWorkerStream", "EnforceCronScheduleLimit",
		"KeepCronFire", "LockProjectAdmission", "LockProjectsAdmission", "MarkOpenWorkerTaskResultReceivedByRunID",
		"MaskOldestDLQRow", "RemoveMemberRole", "ReplayAuditEventDeadletter",
		"RequeueOpenWorkerTask", "RequeueOpenWorkerTasks", "ResolveOrgScope",
		"RotateAuditSigningKey", "SeedProjectSystemRoles",
		"SetAuditExportRowCap", "SetProjectContext", "StreamAuditEvents",
		"SumProjectDailyCostMicrousd", "TakeOverWorkerTasks", "TryAcquireCronFire", "UpdateEventSource",
		"UpdateLogDrain", "UserHasProjectAccess", "VerifyAuditChain", "VerifyAuditChainIncremental",
		"RearmWorkflowTimer",
	},
	"writes records that name their own project": {
		"AppendAuditEvents", "AppendAuditEventsUnannounced", "AppendAuditEventsWithCommit", "AssignMemberRole", "ClaimCronFires",
		"ClaimJobKeys",
		"ClaimTriggerKey", "CreateAPIKey", "CreateAuditEventDeadletter", "CreateBatchOperation",
		"CreateCanaryDeployment", "CreateDeploymentVersion", "CreateEventSource", "CreateEventTrigger",
		"CreateJob", "CreateJobWithinLimit", "CreateJobSLO", "CreateLogDrain", "CreateNotificationChannel",
		"CreateNotificationChannelWithProjectLimit", "CreateNotificationDelivery", "CreateNotificationDeliveries", "CreateProjectRole",
		"CreateResourcePolicy", "CreateRotatedAPIKey", "CreateRun", "CreateTagPolicy", "CreateWebhookDelivery",
		"CreateWebhookSubscription", "CreateWorkerTask", "CreatePipeline", "CreatePipelineRun",
		"CreatePipelineRunBootstrap", "DLQDepths", "EnqueueRunWebhook", "FlushWorkerLiveness",
		"LockRunsOfApprovals", "LookupBigValue", "ReleaseBigValues", "TakeBigValues", "TakeEachBigValue",
		"InsertBatchBufferItem", "InsertDebouncePendingIfAbsent", "InsertOutboxEvents", "InsertRun", "InsertRuns",
		"MoveSchedules", "ProvisionProject", "RecordLateWorkerAnswer", "RecordWorkerAnswer", "RegisterWorker", "SetTriggerKeyRun",
		"UpdateClaimedNotificationDelivery", "UpdateClaimedWebhookDeliveries",
		"UpdateWebhookDelivery", "UpsertDebouncePending", "UpsertPipelinePolicy",
		"OpenWorkflowWaits", "SaveWorkflowSteps", "SaveWorkflowStepsTakingValues",
	},
	"keyed by the id of a row or of its parent, with no tenant filter of its own": {
		"AdvanceLogDrain", "AreJobDependenciesSatisfied", "AwaitRunChild", "BatchUpdateHeartbeat",
		"ListRunsWithSatisfiedDependencies",
		"BulkCancelRuns", "CancelActiveRunsForJob", "CancelActiveRunsForJobExcept",
		"CancelDescendantsOfRuns", "CancelEventTriggerByJobRun",
		"CancelJobRunsByPipelineRun", "CancelNonTerminalStepRuns", "CancelRunDescendants",
		"CancelRunsReplacedByCronFire", "ClaimDueDebouncePending", "ClaimDueDebouncePendingInTx", "ClearRetry",
		"CompleteDebouncePending", "CompleteDebouncePendingInTx", "CopyRunState",
		"CreateEventSubscription", "CreateJobDependency", "CreateRunCheckpoint", "CreateRunIteration",
		"CreateRunIterationForActiveRun", "CreateRunResourceSnapshot", "CreatePipelineRunLabels",
		"CreatePipelineStepDecision",
		"CreatePipelineStepDecisions", "CreatePipelineStepRun", "DeadLetterTimer",
		"DeferLogDrain", "DelayTimer", "DeleteBatchBufferItems", "DeleteDebouncePending", "DeleteJobSLO",
		"DeleteRunState", "DeletePipeline", "DisableAPIKeyAutoRotation",
		"DrainBatchBuffer", "DrainBatchBufferInTx", "FindRecentRunByPayload", "FinishSleeps", "HoldRunClaim",
		"IncrementAuditDeadletterAttempt", "IncrementStepRunAttempt", "InsertEvent", "InsertSLOEvaluation",
		"LockRunOfEventWait", "LockRunsOfEventWaits", "LockPipelineRuns", "LockPipelineRunsOfTimers", "LockPipelineStep",
		"LockPipelineStepByJobRunID", "LockPipelineStepsByJobRunIDs", "MarkAPIKeyRotated",
		"MarkAuditDeadletterReclaimed",
		"MarkJobRunsPausedByPipelineRun",
		"MoveRuns", "PinLogDrainBatch", "ReopenWaitingStepRun", "ReopenWaitingStepRuns",
		"RequeuePausedJobRuns", "RequeuePausedRuns", "RescheduleDebouncePending",
		"ResetWorkerTaskFinalizingToResultReceived", "ResolveStepRuns", "ResumeFromReceivedWait",
		"RetryStepAdvances", "ScheduleRetry", "SkipStepRunsByRefs", "SnoozeRunWithLock", "StartStepRuns",
		"SumRunCostMicrousd", "TakeTimers", "TimeOutEventWaits", "TouchAPIKeyLastUsed",
		"TrimRecordChain", "UpdateEventTriggerNotifyStatus",
		"UpdateEventTriggerStatusFrom", "UpdateHeartbeat", "UpdateRunMetadata", "UpdateRunStatus",
		"UpdateRunStatusForActiveRun", "UpdateRunStatusForActiveRunTrimmed", "UpdateRunStatusReturningOld",
		"UpdateRunStatusTrimmed", "UpdateStepRunStatus", "UpdateStepRunStatusFrom", "UpdateWorkerTaskStatus",
		"PublishPipeline", "PublishPipelineDraft", "UpdatePipeline", "UpdatePipelineRunStatus", "UpsertRunOutput",
		"UpsertRunState",
		"CloseLostWorkflowWaits", "CloseWorkflowWaitsOfEndedRuns", "LockWorkflowRuns", "NextWorkflowEventWaits",
		"PassWorkflowEventKeys", "ReadOpenEventWaitsOfRuns", "ReadOpenWorkflowWaits", "ReadWorkflowChildEnds",
		"RearmWorkflowWaitTimers", "ReleaseWorkflowCleanup", "ResolveWorkflowSteps", "ResolveWorkflowWaits",
		"RunsOfWorkflowWaits", "StartWorkflowChild", "StartWorkflowChildAdmitted", "LockWorkflowChildAdmission",
	},
	"works across projects for a background loop and takes no SystemScope": {
		"ActivateDueRuns", "ActivateScheduledRuns", "AggregateCostStatsHourly", "AggregateHourlyStats",
		"ArchiveConsumedOutboxBatch", "ClaimDueWebhookDeliveries",
		"ClaimPendingNotificationDeliveries", "ClaimRecoverableWorkerTaskResults", "CleanupExpiredDeviceCodes",
		"DeleteAuditDeadletterOlderThan", "DeleteAuditDeadletterOlderThanWithAudit",
		"DeleteEventTriggersFinishedBefore", "DeleteExpiredIdempotencyEntries", "DeleteExpiredJobMemory",
		"DeleteOldWebhookDeliveries", "DeleteOutboxHistoryPastRetention", "DeleteStaleOfflineWorkers",
		"EvictStaleWorkers", "EvictStaleWorkersExcept",
		"EvictStaleWorkersExceptRefs", "ListUnhandledTimers", "MaskOldDLQRows", "NextRunDelay", "NextScheduleDelay", "NextTimerDelay",
		"OldestUnmaskedDLQAge",
		"PruneSLOEvaluationsBefore", "PurgeDeadAPIKeys", "PurgeQuarantinedOutboxOlderThan", "QueueStats",
		"QueuedRunsUpTo", "ReadyRetries", "RecoverStaleWorkerTasks",
		"RecoverStaleWorkerTasksExcept", "RecoverStaleWorkerTasksExceptRefs", "ReleaseDueRetries",
		"ResetStuckWebhookDeliveries", "SampleWorkflowHealth", "ScheduleStepRepairs", "TakeDueTimers", "WakeSnoozedRuns",
		"ArmEventMatches", "GetEventPayload", "ListEventCandidates", "NextWaitsOfEvents", "ReceiveEvents",
	},
	"looked up by a secret before the caller has a project": {
		"ExchangeDeviceCode",
	},
	"writes no tenant row, or creates the tenant": {
		"AdvisoryXactLock", "AtomicRecordHealthResult", "AuditEventsDMLRestricted", "BumpCacheNamespaceVersion",
		"CanDispatchEndpoint", "CheckMigrationState", "ClaimEndpointHealthProbe", "CreateProject", "DatabaseTime", "DeliveriesPaused",
		"DropPartitionIfEmptyWithTimeout", "DropPartitionWithTimeout", "EnsureCacheNamespaceVersion",
		"EnsureOutboxHistoryPartitions", "Explain", "IsSessionRevoked", "LockAdmission",
		"PartitionEstimatedRowCount", "PartitionExists", "PartitionRowCount", "PauseDeliveries", "Ping", "PostgresSettings",
		"RecordEndpointCircuitFailure", "RecordEndpointCircuitSuccess", "ReindexIndexConcurrently",
		"ReleaseAdvisoryLock", "ResumeDeliveries", "RevokeSessions", "TryAdvisoryLock", "UpsertEndpointHealthScore",
		"UpsertKnownActor", "UpsertPlanBaseline",
	},
	"runs the caller's statements, or sets the session up for them": {
		"AcquireConn", "CheckPoolScope", "ContextReadingFrom", "ContextWithTx", "ContextWithTxEnd", "Defer",
		"EnterPlatformScope", "LimitSinkWrites", "OutboxScope", "ResetAdmissionTimeouts", "RunInTx", "RunInTxAnnouncingWorkflows", "RunWithAdvisoryLock", "ScanAll", "ScanOne",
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
