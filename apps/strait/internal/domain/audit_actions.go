package domain

// Audit action names. Every call to emitAuditEvent / emitAuditEventAsync in
// the api package MUST reference one of these constants: the AST-based
// TestAuditActionRegistryCoverage test enforces this.
//
// Adding a new action:
//   1. Add a const here in the appropriate section
//   2. Add a short description in audit_schema.go (AuditActionSchemas)
//   3. Use the const from the handler
//
// Renaming an action is a breaking change for downstream consumers: prefer
// adding a new action over renaming.
//
// Naming convention: <resource_type>.<past_tense_verb>. The few historical
// oddities (job.delete, api_key.revoke, api_key.rotate) are kept verbatim so
// existing audit rows continue to match filters in downstream tooling.

//nolint:gosec // G101 false positives: these are audit action name constants, not hardcoded credentials.
const (
	// API keys.
	AuditActionAPIKeyCreated  = "api_key.created"
	AuditActionAPIKeyRevoked  = "api_key.revoke"
	AuditActionAPIKeyRotated  = "api_key.rotate"
	AuditActionAPIKeyListRead = "api_key.list_read"

	// Support grants. A bundle read is staff of the operator reading the debug bundle of a run.
	AuditActionSupportGrantCreated = "support_grant.created"
	AuditActionSupportGrantRevoked = "support_grant.revoked"
	AuditActionSupportBundleRead   = "support_grant.bundle_read"

	// SDK run-token auth.
	AuditActionAuthRunTokenRejected = "auth.run_token.rejected"

	// Audit log self-audit + read access (SOC 2 requires audit of audit reads).
	AuditActionAuditExported      = "audit.exported"
	AuditActionAuditExportCapped  = "audit.export_capped"
	AuditActionAuditListRead      = "audit.list_read"
	AuditActionAuditSingleRead    = "audit.single_read"
	AuditActionAuditChainVerified = "audit.chain_verified"
	AuditActionKeyRotated         = "audit.key_rotated"
	AuditActionRetentionTrimmed   = "audit.retention_trimmed"
	AuditActionRecordPurged       = "audit.record_purged"
	AuditActionDeadletterRead     = "audit.deadletter_read"
	AuditActionDeadletterReplayed = "audit.deadletter_replayed"
	AuditActionDeadletterDropped  = "audit.deadletter_dropped"
	AuditActionDeadletterAged     = "audit.deadletter_aged"
	AuditActionExportCapUpdated   = "audit.export_cap_updated"
	AuditActionRetentionUpdated   = "audit.retention_updated"

	// CLI / device code.
	AuditActionDeviceCodeApproved = "device_code.approved"

	// Projects.
	AuditActionProjectCreated         = "project.created"
	AuditActionProjectRenamed         = "project.renamed"
	AuditActionProjectDeleted         = "project.deleted"
	AuditActionProjectDeleteRequested = "project.delete_requested"
	AuditActionProjectSettingsUpdated = "project_settings.updated"
	AuditActionProjectSuspended       = "project.suspended"
	AuditActionProjectResumed         = "project.resumed"

	// Environments.
	AuditActionEnvironmentCreated = "environment.created"
	AuditActionEnvironmentUpdated = "environment.updated"
	AuditActionEnvironmentDeleted = "environment.deleted"

	AuditActionEnvironmentArchived   = "environment.archived"
	AuditActionEnvironmentUnarchived = "environment.unarchived"

	// Jobs (lifecycle).
	AuditActionJobCreated       = "job.created"
	AuditActionJobUpdated       = "job.updated"
	AuditActionJobCloned        = "job.cloned"
	AuditActionJobDeleted       = "job.delete"
	AuditActionJobPaused        = "job.paused"
	AuditActionJobResumed       = "job.resumed"
	AuditActionJobBatchCreated  = "job.batch_created"
	AuditActionJobBatchEnabled  = "job.batch_enabled"
	AuditActionJobBatchDisabled = "job.batch_disabled"
	AuditActionJobTriggered     = "job.triggered"
	AuditActionJobBulkTriggered = "job.bulk_triggered"
	AuditActionJobsExported     = "jobs.exported"

	// Workflows.
	AuditActionWorkflowTriggered  = "workflow.triggered"
	AuditActionWorkflowUpdated    = "workflow.updated"
	AuditActionWorkflowArchived   = "workflow.archived"
	AuditActionWorkflowUnarchived = "workflow.unarchived"

	// Schedules.
	AuditActionScheduleCreated = "schedule.created"
	AuditActionScheduleUpdated = "schedule.updated"
	AuditActionScheduleDeleted = "schedule.deleted"
	AuditActionSchedulePaused  = "schedule.paused"
	AuditActionScheduleResumed = "schedule.resumed"
	AuditActionCleanupFailed   = "cleanup.failed"

	// Job groups.
	AuditActionJobGroupCreated    = "job_group.created"
	AuditActionJobGroupUpdated    = "job_group.updated"
	AuditActionJobGroupDeleted    = "job_group.deleted"
	AuditActionJobGroupPausedAll  = "job_group.paused_all"
	AuditActionJobGroupResumedAll = "job_group.resumed_all"

	// Job dependencies.
	AuditActionJobDependencyCreated = "job_dependency.created"
	AuditActionJobDependencyDeleted = "job_dependency.deleted"

	// Runs (lifecycle).
	AuditActionRunCancelled              = "run.cancelled"
	AuditActionRunReplayed               = "run.replayed"
	AuditActionRunReplayedDeadletter     = "run.replayed_deadletter"
	AuditActionRunBulkReplayedDeadletter = "run.bulk_replayed_deadletter"
	AuditActionRunDebugModeSet           = "run.debug_mode_set"
	AuditActionRunIdempotencyKeyReset    = "run.idempotency_key_reset"
	AuditActionRunRescheduled            = "run.rescheduled"
	AuditActionRunBulkReplayed           = "run.bulk_replayed"
	AuditActionRunBulkCancelled          = "run.bulk_cancelled"
	AuditActionRunBulkCancelledAll       = "run.bulk_cancelled_all"
	AuditActionRunPaused                 = "run.paused"
	AuditActionRunResumed                = "run.resumed"
	AuditActionRunRestarted              = "run.restarted"
	AuditActionRunsExported              = "runs.exported"

	// Secrets.
	AuditActionSecretCreated  = "secret.created"
	AuditActionSecretDeleted  = "secret.deleted"
	AuditActionSecretListRead = "secret.list_read"
	AuditActionSecretRead     = "secret.read"
	AuditActionSecretUpdated  = "secret.updated"

	// SSE token.
	AuditActionSSETokenCreated = "sse_token.created"

	// RBAC.
	AuditActionRoleCreated           = "role.created"
	AuditActionRoleUpdated           = "role.updated"
	AuditActionRoleDeleted           = "role.deleted"
	AuditActionRoleSystemSeeded      = "role.system_seeded"
	AuditActionPermissionGranted     = "permission.granted"
	AuditActionPermissionRevoked     = "permission.revoked"
	AuditActionOIDCMappingCreated    = "oidc_mapping.created"
	AuditActionOIDCMappingDeleted    = "oidc_mapping.deleted"
	AuditActionResourcePolicyCreated = "resource_policy.created"
	AuditActionResourcePolicyDeleted = "resource_policy.deleted"
	AuditActionTagPolicyCreated      = "tag_policy.created"
	AuditActionTagPolicyDeleted      = "tag_policy.deleted"

	// Pipelines (lifecycle).
	AuditActionPipelineCreated         = "pipeline.created"
	AuditActionPipelineUpdated         = "pipeline.updated"
	AuditActionPipelineUpdatedBreaking = "pipeline.updated_breaking"
	AuditActionPipelineDeleted         = "pipeline.deleted"
	AuditActionPipelineTriggered       = "pipeline.triggered"
	AuditActionPipelineDryRun          = "pipeline.dry_run"
	AuditActionPipelinePlanRequested   = "pipeline.plan_requested"
	AuditActionPipelineCloned          = "pipeline.cloned"
	AuditActionPipelineDraftSaved      = "pipeline.draft_saved"
	AuditActionPipelineDraftDiscarded  = "pipeline.draft_discarded"
	AuditActionPipelinesExported       = "pipelines.exported"

	// Pipeline simulations.
	AuditActionPipelineSimulationSaved        = "pipeline_simulation.saved"
	AuditActionPipelineSimulationShared       = "pipeline_simulation.shared"
	AuditActionPipelineSimulationShareRevoked = "pipeline_simulation.share_revoked"

	// Pipeline runs.
	AuditActionPipelineRunCancelled       = "pipeline_run.cancelled"
	AuditActionPipelineRunPaused          = "pipeline_run.paused"
	AuditActionPipelineRunResumed         = "pipeline_run.resumed"
	AuditActionPipelineDeadLetterReplayed = "pipeline_dead_letter.replayed"
	AuditActionPipelineRunRetried         = "pipeline_run.retried"
	AuditActionPipelineRunSubtreeReplayed = "pipeline_run.subtree_replayed"
	AuditActionPipelineRunBulkCancelled   = "pipeline_run.bulk_cancelled"
	AuditActionPipelineRunBulkReplayed    = "pipeline_run.bulk_replayed"
	AuditActionPipelineRunCompensated     = "pipeline_run.compensated"

	// Pipeline steps.
	AuditActionPipelineStepSkipped        = "pipeline_step.skipped"
	AuditActionPipelineStepForceCompleted = "pipeline_step.force_completed"
	AuditActionPipelineStepRetried        = "pipeline_step.retried"

	// Pipeline policies + canary.
	AuditActionPipelinePolicyUpserted     = "pipeline_policy.upserted"
	AuditActionCanaryDeploymentCreated    = "canary_deployment.created"
	AuditActionCanaryDeploymentUpdated    = "canary_deployment.updated"
	AuditActionCanaryDeploymentRolledBack = "canary_deployment.rolled_back"
	AuditActionJobCanaryCreated           = "job_canary.created"
	AuditActionJobCanaryUpdated           = "job_canary.updated"
	AuditActionJobCanaryRolledBack        = "job_canary.rolled_back"

	// Webhooks.
	AuditActionWebhookTested                   = "webhook.tested"
	AuditActionWebhookDeliveryReplayed         = "webhook.delivery_replayed"
	AuditActionWebhookDeliveryRetried          = "webhook_delivery.retried"
	AuditActionWebhookSubscriptionCreated      = "webhook_subscription.created"
	AuditActionWebhookSubscriptionUpdated      = "webhook_subscription.updated"
	AuditActionWebhookSubscriptionDeleted      = "webhook_subscription.deleted"
	AuditActionWebhookSubscriptionRotateSecret = "webhook_subscription.rotate_secret"
	AuditActionWebhookURLReviewUpdated         = "webhook_url_review.updated"
	AuditActionWebhookURLApproved              = "webhook_url.approved"
	AuditActionProjectWebhookSecretRotated     = "project_webhook_secret.rotated"
	AuditActionWorkerSigningSecretRotated      = "worker_signing_secret.rotated"
	AuditActionWorkerSigningSecretDeleted      = "worker_signing_secret.deleted"
	AuditActionDeliveriesPaused                = "deliveries.paused"
	AuditActionDeliveriesResumed               = "deliveries.resumed"

	// Log drains.
	AuditActionLogDrainCreated = "log_drain.created"
	AuditActionLogDrainUpdated = "log_drain.updated"
	AuditActionLogDrainDeleted = "log_drain.deleted"
	// AuditActionLogDrainRunsDropped records runs a log drain gave up on.
	AuditActionLogDrainRunsDropped = "log_drain.runs_dropped"
	// AuditActionLogDrainStopped records that Strait turned a log drain off because it kept failing.
	AuditActionLogDrainStopped = "log_drain.stopped"

	// Notification channels.
	AuditActionNotificationChannelCreated = "notification_channel.created"
	AuditActionNotificationChannelUpdated = "notification_channel.updated"
	AuditActionNotificationChannelDeleted = "notification_channel.deleted"

	// Approvals. The module writes the entries about an approval itself.
	AuditActionApprovalDecisionRefused  = "approval.decision_refused"
	AuditActionApprovalRouteCreated     = "approval_route.created"
	AuditActionApprovalRouteUpdated     = "approval_route.updated"
	AuditActionApprovalRouteArchived    = "approval_route.archived"
	AuditActionApprovalSettingsReplaced = "approval_settings.replaced"

	// Event sources + subscriptions + triggers.
	AuditActionEventSourceCreated       = "event_source.created"
	AuditActionEventSourceUpdated       = "event_source.updated"
	AuditActionEventSourceDeleted       = "event_source.deleted"
	AuditActionEventSourceSubscribed    = "event_source.subscribed"
	AuditActionEventSourceDispatched    = "event_source.dispatched"
	AuditActionEventSubscriptionUpdated = "event_subscription.updated"
	AuditActionEventSubscriptionDeleted = "event_subscription.deleted"
	AuditActionEventSent                = "event.sent"
	AuditActionEventSentByPrefix        = "event.sent_by_prefix"
	AuditActionEventTriggerCancelled    = "event_trigger.cancelled"
	AuditActionEventTriggerPurged       = "event_trigger.purged"

	// Deployments.
	AuditActionDeploymentVersionCreated    = "deployment_version.created"
	AuditActionDeploymentVersionFinalized  = "deployment_version.finalized"
	AuditActionDeploymentVersionPromoted   = "deployment_version.promoted"
	AuditActionDeploymentVersionRolledBack = "deployment_version.rolled_back"

	// Job endpoints (HMAC signing surface).
	AuditActionEndpointSet      = "endpoint.set"
	AuditActionEndpointVerified = "endpoint.verified"

	// Usage exports, project budgets, and anomaly thresholds.
	AuditActionUsageExported        = "usage.exported"
	AuditActionProjectBudgetUpdated = "project_budget.updated"
	AuditActionCostBudgetUpdated    = "cost_budget.updated"
	AuditActionCostBudgetDeleted    = "cost_budget.deleted"
	AuditActionCostHoldApproved     = "cost_hold.approved"
	// An organization's day and month budgets reset in its time zone.
	AuditActionCostBudgetTimezoneUpdated = "cost_budget.timezone_updated"
	AuditActionAnomalyConfigUpdated      = "anomaly_config.updated"

	// Worker connections (gRPC streaming).
	AuditActionWorkerConnected         = "worker.connected"
	AuditActionWorkerDisconnected      = "worker.disconnected"
	AuditActionWorkerForceDisconnected = "worker.force_disconnected"
	AuditActionWorkerDeleteAcked       = "worker.delete.acked"
	AuditActionWorkerDeleteTimeout     = "worker.delete.timeout"

	// Internal-secret callers that skip the project_id requirement on
	// otherwise project-scoped handlers. Recorded so a leaked
	// X-Internal-Secret header leaves an audit trail naming the gate
	// that was skipped and the resource that was touched.
	AuditActionInternalSecretBypass = "auth.internal_secret_bypass"
	AuditActionInternalSecretWrite  = "auth.internal_secret_write"
	// A read of run data with the internal secret.
	AuditActionInternalSecretRead = "auth.internal_secret_read"
)

// AuditDetailAuthenticatedWith is the detail that says how the request of an entry was authenticated. It is
// set to AuditInternalSecret on every entry of a request made with the internal secret: the actor of such an
// entry is the one the caller named, not one that signed in.
const (
	AuditDetailAuthenticatedWith = "authenticated_with"
	AuditInternalSecret          = "internal_secret"
)

// allAuditActions is the set of every action name the emit path will accept.
// It is built from the const block above so adding a new const automatically
// widens the set. The coverage guard test verifies every handler uses one of
// these constants, so the registry is both the allowlist and the taxonomy.
var allAuditActions = map[string]struct{}{
	AuditActionAPIKeyCreated:                   {},
	AuditActionWorkflowUpdated:                 {},
	AuditActionWorkflowArchived:                {},
	AuditActionWorkflowUnarchived:              {},
	AuditActionScheduleCreated:                 {},
	AuditActionScheduleUpdated:                 {},
	AuditActionScheduleDeleted:                 {},
	AuditActionSchedulePaused:                  {},
	AuditActionScheduleResumed:                 {},
	AuditActionEventSubscriptionUpdated:        {},
	AuditActionProjectWebhookSecretRotated:     {},
	AuditActionWorkerSigningSecretRotated:      {},
	AuditActionWorkerSigningSecretDeleted:      {},
	AuditActionProjectRenamed:                  {},
	AuditActionAPIKeyRevoked:                   {},
	AuditActionAPIKeyRotated:                   {},
	AuditActionAPIKeyListRead:                  {},
	AuditActionSupportGrantCreated:             {},
	AuditActionSupportGrantRevoked:             {},
	AuditActionSupportBundleRead:               {},
	AuditActionAuthRunTokenRejected:            {},
	AuditActionAuditExported:                   {},
	AuditActionAuditExportCapped:               {},
	AuditActionAuditListRead:                   {},
	AuditActionAuditSingleRead:                 {},
	AuditActionAuditChainVerified:              {},
	AuditActionKeyRotated:                      {},
	AuditActionRetentionTrimmed:                {},
	AuditActionRecordPurged:                    {},
	AuditActionDeadletterRead:                  {},
	AuditActionDeadletterReplayed:              {},
	AuditActionDeadletterDropped:               {},
	AuditActionDeadletterAged:                  {},
	AuditActionExportCapUpdated:                {},
	AuditActionRetentionUpdated:                {},
	AuditActionDeviceCodeApproved:              {},
	AuditActionProjectCreated:                  {},
	AuditActionProjectDeleted:                  {},
	AuditActionProjectDeleteRequested:          {},
	AuditActionProjectSettingsUpdated:          {},
	AuditActionProjectSuspended:                {},
	AuditActionProjectResumed:                  {},
	AuditActionEnvironmentCreated:              {},
	AuditActionEnvironmentUpdated:              {},
	AuditActionEnvironmentDeleted:              {},
	AuditActionEnvironmentArchived:             {},
	AuditActionEnvironmentUnarchived:           {},
	AuditActionJobCreated:                      {},
	AuditActionJobUpdated:                      {},
	AuditActionJobCloned:                       {},
	AuditActionJobDeleted:                      {},
	AuditActionJobPaused:                       {},
	AuditActionJobResumed:                      {},
	AuditActionJobBatchCreated:                 {},
	AuditActionJobBatchEnabled:                 {},
	AuditActionJobBatchDisabled:                {},
	AuditActionJobTriggered:                    {},
	AuditActionJobBulkTriggered:                {},
	AuditActionJobsExported:                    {},
	AuditActionWorkflowTriggered:               {},
	AuditActionCleanupFailed:                   {},
	AuditActionJobGroupCreated:                 {},
	AuditActionJobGroupUpdated:                 {},
	AuditActionJobGroupDeleted:                 {},
	AuditActionJobGroupPausedAll:               {},
	AuditActionJobGroupResumedAll:              {},
	AuditActionJobDependencyCreated:            {},
	AuditActionJobDependencyDeleted:            {},
	AuditActionRunCancelled:                    {},
	AuditActionRunReplayed:                     {},
	AuditActionRunReplayedDeadletter:           {},
	AuditActionRunBulkReplayedDeadletter:       {},
	AuditActionRunDebugModeSet:                 {},
	AuditActionRunIdempotencyKeyReset:          {},
	AuditActionRunRescheduled:                  {},
	AuditActionRunBulkReplayed:                 {},
	AuditActionRunBulkCancelled:                {},
	AuditActionRunBulkCancelledAll:             {},
	AuditActionRunPaused:                       {},
	AuditActionRunResumed:                      {},
	AuditActionRunRestarted:                    {},
	AuditActionRunsExported:                    {},
	AuditActionSecretCreated:                   {},
	AuditActionSecretDeleted:                   {},
	AuditActionSecretListRead:                  {},
	AuditActionSecretRead:                      {},
	AuditActionSecretUpdated:                   {},
	AuditActionSSETokenCreated:                 {},
	AuditActionRoleCreated:                     {},
	AuditActionRoleUpdated:                     {},
	AuditActionRoleDeleted:                     {},
	AuditActionRoleSystemSeeded:                {},
	AuditActionPermissionGranted:               {},
	AuditActionPermissionRevoked:               {},
	AuditActionOIDCMappingCreated:              {},
	AuditActionOIDCMappingDeleted:              {},
	AuditActionResourcePolicyCreated:           {},
	AuditActionResourcePolicyDeleted:           {},
	AuditActionTagPolicyCreated:                {},
	AuditActionTagPolicyDeleted:                {},
	AuditActionPipelineCreated:                 {},
	AuditActionPipelineUpdated:                 {},
	AuditActionPipelineUpdatedBreaking:         {},
	AuditActionPipelineDeleted:                 {},
	AuditActionPipelineTriggered:               {},
	AuditActionPipelineDryRun:                  {},
	AuditActionPipelinePlanRequested:           {},
	AuditActionPipelineCloned:                  {},
	AuditActionPipelineSimulationSaved:         {},
	AuditActionPipelineSimulationShared:        {},
	AuditActionPipelineSimulationShareRevoked:  {},
	AuditActionPipelineDraftSaved:              {},
	AuditActionPipelineDraftDiscarded:          {},
	AuditActionPipelinesExported:               {},
	AuditActionPipelineRunCancelled:            {},
	AuditActionPipelineRunPaused:               {},
	AuditActionPipelineRunResumed:              {},
	AuditActionPipelineDeadLetterReplayed:      {},
	AuditActionPipelineRunRetried:              {},
	AuditActionPipelineRunSubtreeReplayed:      {},
	AuditActionPipelineRunBulkCancelled:        {},
	AuditActionPipelineRunBulkReplayed:         {},
	AuditActionPipelineRunCompensated:          {},
	AuditActionPipelineStepSkipped:             {},
	AuditActionPipelineStepForceCompleted:      {},
	AuditActionPipelineStepRetried:             {},
	AuditActionPipelinePolicyUpserted:          {},
	AuditActionCanaryDeploymentCreated:         {},
	AuditActionCanaryDeploymentUpdated:         {},
	AuditActionCanaryDeploymentRolledBack:      {},
	AuditActionJobCanaryCreated:                {},
	AuditActionJobCanaryUpdated:                {},
	AuditActionJobCanaryRolledBack:             {},
	AuditActionWebhookTested:                   {},
	AuditActionWebhookDeliveryReplayed:         {},
	AuditActionWebhookDeliveryRetried:          {},
	AuditActionWebhookSubscriptionCreated:      {},
	AuditActionWebhookSubscriptionUpdated:      {},
	AuditActionWebhookSubscriptionDeleted:      {},
	AuditActionWebhookSubscriptionRotateSecret: {},
	AuditActionWebhookURLReviewUpdated:         {},
	AuditActionWebhookURLApproved:              {},
	AuditActionDeliveriesPaused:                {},
	AuditActionDeliveriesResumed:               {},
	AuditActionLogDrainCreated:                 {},
	AuditActionLogDrainUpdated:                 {},
	AuditActionLogDrainDeleted:                 {},
	AuditActionLogDrainRunsDropped:             {},
	AuditActionLogDrainStopped:                 {},
	AuditActionNotificationChannelCreated:      {},
	AuditActionNotificationChannelUpdated:      {},
	AuditActionNotificationChannelDeleted:      {},
	AuditActionApprovalDecisionRefused:         {},
	AuditActionApprovalRouteCreated:            {},
	AuditActionApprovalRouteUpdated:            {},
	AuditActionApprovalRouteArchived:           {},
	AuditActionApprovalSettingsReplaced:        {},
	AuditActionEventSourceCreated:              {},
	AuditActionEventSourceUpdated:              {},
	AuditActionEventSourceDeleted:              {},
	AuditActionEventSourceSubscribed:           {},
	AuditActionEventSourceDispatched:           {},
	AuditActionEventSubscriptionDeleted:        {},
	AuditActionEventSent:                       {},
	AuditActionEventSentByPrefix:               {},
	AuditActionEventTriggerCancelled:           {},
	AuditActionEventTriggerPurged:              {},
	AuditActionDeploymentVersionCreated:        {},
	AuditActionDeploymentVersionFinalized:      {},
	AuditActionDeploymentVersionPromoted:       {},
	AuditActionDeploymentVersionRolledBack:     {},
	AuditActionEndpointSet:                     {},
	AuditActionEndpointVerified:                {},
	AuditActionUsageExported:                   {},
	AuditActionProjectBudgetUpdated:            {},
	AuditActionCostBudgetUpdated:               {},
	AuditActionCostBudgetDeleted:               {},
	AuditActionCostHoldApproved:                {},
	AuditActionCostBudgetTimezoneUpdated:       {},
	AuditActionAnomalyConfigUpdated:            {},
	AuditActionWorkerConnected:                 {},
	AuditActionWorkerDisconnected:              {},
	AuditActionWorkerForceDisconnected:         {},
	AuditActionWorkerDeleteAcked:               {},
	AuditActionWorkerDeleteTimeout:             {},
	AuditActionInternalSecretBypass:            {},
	AuditActionInternalSecretWrite:             {},
	AuditActionInternalSecretRead:              {},
}

// IsKnownAuditAction reports whether action is a registered audit action.
// The emit path calls this to reject typos at runtime before they reach
// the database.
func IsKnownAuditAction(action string) bool {
	_, ok := allAuditActions[action]
	return ok
}

// KnownAuditActions returns a copy of the registered action set. Useful for
// tests and for the JSON schema generator.
func KnownAuditActions() []string {
	out := make([]string, 0, len(allAuditActions))
	for a := range allAuditActions {
		out = append(out, a)
	}
	return out
}
