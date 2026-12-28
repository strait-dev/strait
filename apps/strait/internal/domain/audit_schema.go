package domain

// AuditActionSchema describes the expected shape of an audit event's details
// payload for a given action. Required keys must be present and non-zero
// when the event is emitted. Forbidden keys must never be present, even if
// empty: they exist as a defense-in-depth control against leaking secret
// values by name (e.g. details["password"] = "..." would fail the test even
// if the value is empty).
//
// This schema is the authoritative contract for downstream consumers. The
// tests in internal/rest/audit_detail_schema_test.go enforce it.
type AuditActionSchema struct {
	// Required keys that must appear in details with a non-zero value.
	Required []string
	// Forbidden keys that must never appear in details. Values are
	// irrelevant: presence alone is a failure.
	Forbidden []string
	// Description is a short human-readable summary of the action for
	// compliance reports and SIEM integrations.
	Description string
}

// commonForbiddenKeys is the baseline set of keys no audit event should
// ever carry. Any action schema's Forbidden list is unioned with this set.
//
//nolint:goconst // A table of audit field names.
var commonForbiddenKeys = []string{
	"secret",
	"value",
	"password",
	"private_key",
	"auth_header",
	"webhook_secret",
	"endpoint_signing_secret",
	"signing_secret",
	"api_key_plaintext",
	"raw_key",
	"token",
	"bearer",
}

// AuditActionSchemas maps every registered audit action to its schema.
// Every action in allAuditActions must have an entry here (enforced by
// TestAuditActionSchemas_ComplereCoverage). Adding a new action requires
// adding both the const (audit_actions.go) and the schema (here).
//
//nolint:goconst // A table of audit field names.
var AuditActionSchemas = map[string]AuditActionSchema{
	// API keys.
	AuditActionAPIKeyCreated: {
		Required:    []string{"name", "key_prefix"},
		Forbidden:   []string{"key", "rawKey"},
		Description: "API key created; records name, prefix, scopes, expiry, never the plaintext.",
	},
	AuditActionAPIKeyRevoked: {
		Description: "API key revoked.",
	},
	AuditActionAPIKeyRotated: {
		Required:    []string{"new_key_id"},
		Forbidden:   []string{"key", "rawKey"},
		Description: "API key rotated to a new key id; old key retained for a grace period.",
	},
	AuditActionAPIKeyListRead: {
		Description: "API key list read.",
	},
	AuditActionSupportGrantCreated: {
		Required:    []string{"name", "key_prefix", "expires_at", "values_allowed"},
		Forbidden:   []string{"key", "rawKey"},
		Description: "An admin let support staff read the debug bundles of the project until expires_at. values_allowed says whether they see payloads and outputs.",
	},
	AuditActionSupportGrantRevoked: {
		Description: "A support grant was revoked.",
	},
	AuditActionSupportBundleRead: {
		Required:    []string{"grant_id", "values_allowed"},
		Description: "Support staff read the debug bundle of a run with a support grant.",
	},
	AuditActionAuthRunTokenRejected: {
		Required:    []string{"reason", "run_id"},
		Description: "SDK run-token authentication rejected before run-scoped API access.",
	},

	// Audit.
	AuditActionAuditExported: {
		Required:    []string{"from", "to", "format"},
		Description: "Audit log exported by a caller with audit:export scope.",
	},
	AuditActionAuditExportCapped: {
		Required:    []string{"exported"},
		Description: "Audit export terminated early due to row cap.",
	},
	AuditActionAuditListRead: {
		Description: "Audit log list read.",
	},
	AuditActionAuditSingleRead: {
		Required:    []string{"target_id"},
		Description: "Single audit event read.",
	},
	AuditActionAuditChainVerified: {
		Description: "Audit chain verification endpoint was invoked.",
	},
	AuditActionKeyRotated: {
		Required:    []string{"previous_epoch", "new_epoch", "rotated_by"},
		Forbidden:   []string{"key", "new_key", "secret_material"},
		Description: "Audit HMAC signing key rotation; writes a forensic anchor row that boundary-stitches the chain across epochs.",
	},
	AuditActionRetentionTrimmed: {
		Required:    []string{"deleted_count", "trimmed_before", "anchor_seq", "anchor_hash"},
		Description: "Retention trimmed the oldest entries of a chain: how many, the cutoff, and the seq and hash of the last removed entry, which the retention anchor holds.",
	},
	AuditActionRecordPurged: {
		Required:    []string{"project_id", "last_seq", "last_hash"},
		Description: "The Record of a purged project was deleted; written to the platform chain with the seq and hash the deleted chain ended at.",
	},
	AuditActionDeadletterRead: {
		Required:    []string{"filter"},
		Description: "Admin operator listed audit deadletter queue entries. Filter records the serialized query params with any secret-shaped values redacted.",
	},
	AuditActionDeadletterReplayed: {
		Required:    []string{"deadletter_id", "new_event_id"},
		Description: "Admin operator manually replayed a deadletter entry into the audit chain; DLQ row deleted on success.",
	},
	AuditActionDeadletterDropped: {
		Required:    []string{"deadletter_id", "reason"},
		Description: "Admin operator permanently dropped a deadletter entry, accepting data loss.",
	},
	AuditActionDeadletterAged: {
		Required:    []string{"dropped_count", "reason"},
		Description: "Audit deadletter retention reaper dropped rows older than the configured AUDIT_DLQ_MAX_AGE_DAYS window; reason carries the trigger (e.g. max_age_exceeded).",
	},
	AuditActionExportCapUpdated: {
		Required:    []string{"old_cap", "new_cap"},
		Description: "Admin operator updated the per-project audit export row cap. old_cap and new_cap are BIGINT values; 0 denotes inherit-from-default.",
	},
	AuditActionRetentionUpdated: {
		Required:    []string{"old_days", "new_days"},
		Description: "Admin operator updated the per-project audit retention window (days). 0 keeps every event.",
	},

	// Device code.
	AuditActionDeviceCodeApproved: {
		Required:    []string{"user_code", "api_key_id"},
		Description: "CLI device code approved; a new API key is issued.",
	},

	// Projects.
	AuditActionProjectCreated: {
		Required:    []string{"name", "org_id"},
		Description: "Project created.",
	},
	AuditActionProjectRenamed: {
		Required:    []string{"name"},
		Description: "Name of a project changed.",
	},
	AuditActionProjectDeleted: {
		Description: "Project deleted.",
	},
	AuditActionProjectDeleteRequested: {
		Required:    []string{"project_id", "deleted_at", "erase_after"},
		Description: "The database saw a project deleted; written to the platform chain, which outlives the project's own chain.",
	},
	AuditActionProjectSuspended: {
		Description: "Project suspended: it takes no new runs or writes.",
	},
	AuditActionProjectResumed: {
		Description: "Project suspension lifted.",
	},
	AuditActionProjectSettingsUpdated: {
		Required:    []string{"changes"},
		Description: "Project-level settings updated (default region, key lifetime, etc.).",
	},

	// Environments.
	AuditActionEnvironmentCreated: {
		Required:    []string{"name", "slug"},
		Forbidden:   []string{"variables"},
		Description: "Environment created. Variable keys only are recorded, never values.",
	},
	AuditActionEnvironmentUpdated: {
		Required:    []string{"changed_fields"},
		Forbidden:   []string{"variables"},
		Description: "Environment updated.",
	},
	AuditActionEnvironmentDeleted: {
		Description: "Environment deleted.",
	},
	AuditActionEnvironmentArchived: {
		Description: "Environment archived: its jobs are paused.",
	},
	AuditActionEnvironmentUnarchived: {
		Description: "Environment restored from the archive.",
	},

	// Jobs.
	AuditActionJobCreated: {
		Required:    []string{"name", "slug", "execution_mode"},
		Description: "Job definition created.",
	},
	AuditActionJobUpdated: {
		Required:    []string{"changes"},
		Description: "Job definition updated.",
	},
	AuditActionJobCloned: {
		Required:    []string{"source_job_id", "new_name", "new_slug"},
		Description: "Job cloned from an existing definition.",
	},
	AuditActionJobDeleted: {
		Description: "Job deleted.",
	},
	AuditActionJobPaused: {
		Description: "Job paused.",
	},
	AuditActionJobResumed: {
		Description: "Job resumed.",
	},
	AuditActionJobBatchCreated: {
		Required:    []string{"count"},
		Description: "Batch job creation.",
	},
	AuditActionJobBatchEnabled: {
		Required:    []string{"count"},
		Description: "Batch job enablement.",
	},
	AuditActionJobBatchDisabled: {
		Required:    []string{"count"},
		Description: "Batch job disablement.",
	},
	AuditActionJobTriggered: {
		Description: "Job triggered via API (hot path, async audit). It names the run with run_id, or the batch or debounce window that will start one, which has no run yet.",
	},
	AuditActionJobBulkTriggered: {
		Required:    []string{"batch_id", "total"},
		Description: "Bulk job triggering (hot path, async audit).",
	},
	AuditActionCleanupFailed: {
		Required:    []string{"run_id", "parent_run_id", "state"},
		Description: "A cleanup run ended and left a cleanup of its workflow run undone; records both runs and how it ended, never the error.",
	},
	AuditActionWorkflowTriggered: {
		Required:    []string{"run_id", "workflow_id", "created"},
		Description: "Workflow run triggered via API (hot path, async audit). created is false when an idempotency key returned an earlier run.",
	},
	AuditActionWorkflowUpdated: {
		Required:    []string{"changed_fields"},
		Description: "Workflow turned on or off.",
	},
	AuditActionWorkflowArchived:   {Description: "Workflow archived: it takes no trigger and its schedules do not fire."},
	AuditActionWorkflowUnarchived: {Description: "Workflow taken back from the archive."},

	// Schedules. A payload is customer data and is not recorded.
	AuditActionScheduleCreated: {
		Required:    []string{"target_kind", "target_id", "name", "cron"},
		Forbidden:   []string{"payload"},
		Description: "Schedule created for a job, a pipeline or a workflow.",
	},
	AuditActionScheduleUpdated: {
		Required:    []string{"changed_fields"},
		Forbidden:   []string{"payload"},
		Description: "Schedule changed; records the names of the fields.",
	},
	AuditActionScheduleDeleted: {
		Required:    []string{"target_kind", "target_id", "name"},
		Description: "Schedule deleted.",
	},
	AuditActionSchedulePaused:  {Description: "Schedule paused, with the reason when one was given."},
	AuditActionScheduleResumed: {Description: "Schedule resumed."},
	AuditActionJobsExported: {
		Required:    []string{"format", "project_id"},
		Description: "Job definitions exported as a stream.",
	},

	// Job groups.
	AuditActionJobGroupCreated: {
		Required:    []string{"name", "slug"},
		Description: "Job group created.",
	},
	AuditActionJobGroupUpdated: {
		Description: "Job group updated.",
	},
	AuditActionJobGroupDeleted: {
		Description: "Job group deleted.",
	},
	AuditActionJobGroupPausedAll: {
		Description: "Every job in a group paused.",
	},
	AuditActionJobGroupResumedAll: {
		Description: "Every job in a group resumed.",
	},

	// Job dependencies.
	AuditActionJobDependencyCreated: {
		Required:    []string{"job_id", "depends_on_job_id", "condition"},
		Description: "Job dependency edge created.",
	},
	AuditActionJobDependencyDeleted: {
		Required:    []string{"job_id"},
		Description: "Job dependency edge deleted.",
	},

	// Runs.
	AuditActionRunCancelled: {
		Required:    []string{"job_id"},
		Description: "Run cancelled by user.",
	},
	AuditActionRunReplayed: {
		Required:    []string{"original_run_id", "job_id"},
		Description: "Run replayed.",
	},
	AuditActionRunReplayedDeadletter: {
		Required:    []string{"job_id"},
		Description: "Dead-lettered run replayed.",
	},
	AuditActionRunBulkReplayedDeadletter: {
		Required:    []string{"count"},
		Description: "Bulk dead-letter replay.",
	},
	AuditActionRunDebugModeSet: {
		Required:    []string{"enabled"},
		Description: "Run debug mode toggled.",
	},
	AuditActionRunIdempotencyKeyReset: {
		Description: "Run idempotency key reset so the same key can be reused.",
	},
	AuditActionRunRescheduled: {
		Required:    []string{"job_id", "new_scheduled_at"},
		Description: "Run rescheduled.",
	},
	AuditActionRunBulkReplayed: {
		Required:    []string{"count"},
		Description: "Bulk run replay.",
	},
	AuditActionRunBulkCancelled: {
		Required:    []string{"total"},
		Description: "Bulk run cancellation by explicit id list.",
	},
	AuditActionRunBulkCancelledAll: {
		Required:    []string{"project_id"},
		Description: "Bulk run cancellation by filter.",
	},
	AuditActionRunPaused: {
		Required:    []string{"job_id"},
		Description: "Run paused.",
	},
	AuditActionRunResumed: {
		Required:    []string{"job_id"},
		Description: "Run resumed.",
	},
	AuditActionRunRestarted: {
		Required:    []string{"job_id"},
		Description: "Run restarted.",
	},
	AuditActionRunsExported: {
		Required:    []string{"format", "from", "to", "project_id"},
		Description: "Job run history exported as a stream.",
	},

	// Secrets.
	AuditActionSecretCreated: {
		Required:    []string{"secret_key"},
		Forbidden:   []string{"value", "encrypted_value", "plaintext"},
		Description: "Secret created. Key name only; never the value.",
	},
	AuditActionSecretDeleted: {
		Required:    []string{"secret_key"},
		Forbidden:   []string{"value", "encrypted_value", "plaintext"},
		Description: "Secret deleted.",
	},
	AuditActionSecretListRead: {
		Description: "Secret list read.",
	},
	AuditActionSecretUpdated: {
		Required:    []string{"secret_key"},
		Forbidden:   []string{"value", "encrypted_value", "plaintext"},
		Description: "Secret value replaced. Key name only; never the value.",
	},
	AuditActionSecretRead: {
		Required:    []string{"secret_id", "name"},
		Forbidden:   []string{"value", "encrypted_value", "plaintext", "key", "key_material"},
		Description: "Single secret metadata read (never the decrypted value).",
	},

	// SSE.
	AuditActionSSETokenCreated: {
		Required:    []string{"expires_at"},
		Forbidden:   []string{"token"},
		Description: "Short-lived SSE token issued.",
	},

	// RBAC.
	AuditActionRoleCreated: {
		Required:    []string{"name", "permissions"},
		Description: "RBAC role created.",
	},
	AuditActionRoleUpdated: {
		Required:    []string{"changes"},
		Description: "RBAC role updated.",
	},
	AuditActionRoleDeleted: {
		Description: "RBAC role deleted.",
	},
	AuditActionRoleSystemSeeded: {
		Required:    []string{"project_id"},
		Description: "System roles seeded for a project.",
	},
	AuditActionPermissionGranted: {
		Required:    []string{"user_id", "project_id"},
		Description: "Role assigned to a member (permission grant).",
	},
	AuditActionPermissionRevoked: {
		Required:    []string{"user_id", "project_id"},
		Description: "Role removed from a member (permission revocation).",
	},
	AuditActionOIDCMappingCreated: {
		Required:    []string{"claim_name", "claim_value", "role_id", "scopes"},
		Description: "Machine tokens carrying a claim value were let into a project.",
	},
	AuditActionOIDCMappingDeleted: {
		Description: "A claim mapping for machine tokens was removed.",
	},
	AuditActionResourcePolicyCreated: {
		Required:    []string{"resource_type", "resource_id", "user_id", "actions"},
		Description: "Resource-level policy created.",
	},
	AuditActionResourcePolicyDeleted: {
		Description: "Resource-level policy deleted.",
	},
	AuditActionTagPolicyCreated: {
		Required:    []string{"tag_key", "resource_type", "user_id", "actions"},
		Description: "Tag-based policy created.",
	},
	AuditActionTagPolicyDeleted: {
		Description: "Tag-based policy deleted.",
	},

	// Pipelines.
	AuditActionPipelineCreated: {
		Required:    []string{"name", "slug"},
		Description: "Pipeline DAG created.",
	},
	AuditActionPipelineUpdated: {
		Required:    []string{"new_version"},
		Description: "Pipeline updated (non-breaking).",
	},
	AuditActionPipelineUpdatedBreaking: {
		Required:    []string{"previous_version_id", "new_version"},
		Description: "Pipeline updated with a breaking change while active runs exist on the previous version.",
	},
	AuditActionPipelineDeleted: {
		Description: "Pipeline deleted.",
	},
	AuditActionPipelineTriggered: {
		Required:    []string{"run_id"},
		Description: "Pipeline run triggered (hot path, async audit).",
	},
	AuditActionPipelineDryRun: {
		Description: "Pipeline DAG dry-run validation.",
	},
	AuditActionPipelinePlanRequested: {
		Description: "Pipeline execution plan requested.",
	},
	AuditActionPipelineCloned: {
		Required:    []string{"source_pipeline_id", "new_name"},
		Description: "Pipeline cloned from an existing definition.",
	},
	AuditActionPipelineDraftSaved: {
		Required:    []string{"base_version"},
		Description: "Draft of a pipeline saved. No version was made.",
	},
	AuditActionPipelineDraftDiscarded: {
		Description: "Draft of a pipeline discarded.",
	},
	AuditActionPipelinesExported: {
		Required:    []string{"format", "project_id"},
		Description: "Pipeline definitions exported as a stream.",
	},

	// Pipeline simulations.
	AuditActionPipelineSimulationSaved: {
		Required:    []string{"pipeline_id", "mode"},
		Description: "Pipeline simulation saved.",
	},
	AuditActionPipelineSimulationShared: {
		Required:    []string{"pipeline_id", "expires_at"},
		Description: "Pipeline simulation shared inside its project.",
	},
	AuditActionPipelineSimulationShareRevoked: {
		Required:    []string{"pipeline_id"},
		Description: "Pipeline simulation share revoked.",
	},

	// Pipeline dead letters.
	AuditActionPipelineDeadLetterReplayed: {
		Required:    []string{"kind", "subject_id"},
		Description: "Pipeline dead letter replayed.",
	},

	// Pipeline runs.
	AuditActionPipelineRunCancelled: {
		Required:    []string{"pipeline_id"},
		Description: "Pipeline run cancelled.",
	},
	AuditActionPipelineRunPaused: {
		Required:    []string{"pipeline_id"},
		Description: "Pipeline run paused.",
	},
	AuditActionPipelineRunResumed: {
		Required:    []string{"pipeline_id"},
		Description: "Pipeline run resumed.",
	},
	AuditActionPipelineRunRetried: {
		Required:    []string{"original_run_id"},
		Description: "Pipeline run retried into a new run id.",
	},
	AuditActionPipelineRunSubtreeReplayed: {
		Required:    []string{"from_step_ref"},
		Description: "Pipeline subtree replayed from a specific step.",
	},
	AuditActionPipelineRunBulkCancelled: {
		Required:    []string{"total"},
		Description: "Bulk pipeline run cancellation.",
	},
	AuditActionPipelineRunBulkReplayed: {
		Required:    []string{"total"},
		Description: "Bulk pipeline run replay.",
	},
	AuditActionPipelineRunCompensated: {
		Required:    []string{"pipeline_id"},
		Description: "Pipeline compensation (saga rollback) triggered.",
	},

	// Pipeline steps.
	AuditActionPipelineStepSkipped: {
		Required:    []string{"pipeline_run_id", "step_ref"},
		Description: "Pipeline step skipped.",
	},
	AuditActionPipelineStepForceCompleted: {
		Required:    []string{"pipeline_run_id", "step_ref"},
		Description: "Pipeline step force-completed by an operator.",
	},
	AuditActionPipelineStepRetried: {
		Required:    []string{"pipeline_run_id", "step_ref"},
		Description: "Pipeline step retried.",
	},

	// Pipeline policies + canary.
	AuditActionPipelinePolicyUpserted: {
		Required:    []string{"project_id"},
		Description: "Pipeline DAG policy upserted.",
	},
	AuditActionCanaryDeploymentCreated: {
		Required:    []string{"pipeline_id", "source_version", "target_version", "traffic_pct"},
		Description: "Pipeline canary deployment created.",
	},
	AuditActionCanaryDeploymentUpdated: {
		Required:    []string{"pipeline_id", "traffic_pct"},
		Description: "Pipeline canary traffic adjusted.",
	},
	AuditActionCanaryDeploymentRolledBack: {
		Required:    []string{"pipeline_id"},
		Description: "Pipeline canary rolled back.",
	},
	AuditActionJobCanaryCreated: {
		Required:    []string{"job_id", "source_version", "target_version", "traffic_pct"},
		Description: "Job canary created.",
	},
	AuditActionJobCanaryUpdated: {
		Required:    []string{"job_id", "traffic_pct"},
		Description: "Job canary traffic adjusted.",
	},
	AuditActionJobCanaryRolledBack: {
		Required:    []string{"job_id"},
		Description: "Job canary rolled back.",
	},

	// Webhooks.
	AuditActionWebhookTested: {
		Required:    []string{"url_host"},
		Forbidden:   []string{"url", "secret"},
		Description: "Webhook URL tested. Host only, never full URL or secret.",
	},
	AuditActionWebhookDeliveryReplayed: {
		Description: "Webhook delivery replayed.",
	},
	AuditActionWebhookDeliveryRetried: {
		Required:    []string{"subscription_id"},
		Description: "Webhook delivery manually retried.",
	},
	AuditActionWebhookSubscriptionCreated: {
		Required:    []string{"url_host", "event_types"},
		Forbidden:   []string{"url", "secret", "webhook_secret"},
		Description: "Webhook subscription created.",
	},
	AuditActionWebhookSubscriptionUpdated: {
		Required:    []string{"url_host", "event_types"},
		Forbidden:   []string{"url", "secret", "webhook_secret"},
		Description: "Fields of a webhook subscription changed, by a request or by the apply of a bundle.",
	},
	AuditActionWebhookSubscriptionDeleted: {
		Required:    []string{"url_host"},
		Forbidden:   []string{"url", "secret"},
		Description: "Webhook subscription deleted.",
	},
	AuditActionWebhookSubscriptionRotateSecret: {
		Required:    []string{"grace_expires_at", "grace_period_minutes"},
		Forbidden:   []string{"secret", "new_secret"},
		Description: "Webhook signing secret rotated.",
	},
	AuditActionWebhookURLReviewUpdated: {
		Required:    []string{"enabled"},
		Description: "Review of new webhook URLs turned on or off for the project. Turning it on approves the URLs in use.",
	},
	AuditActionWebhookURLApproved: {
		Required:    []string{"url_host"},
		Forbidden:   []string{"url"},
		Description: "Webhook URL approved and its waiting deliveries released. Host only; the resource id is made from the project and the URL.",
	},
	AuditActionProjectWebhookSecretRotated: {
		Description: "Webhook secret of the project made or rotated; records how long the one before it still signs, never a secret.",
	},
	AuditActionWorkerSigningSecretRotated: {
		Description: "Signing secret of the workers of an environment made or rotated; records how long the one before it still signs, never a secret.",
	},
	AuditActionWorkerSigningSecretDeleted: {
		Description: "Signing secret of the workers of an environment deleted; workflow calls to them are not signed any more.",
	},
	AuditActionDeliveriesPaused: {
		Required:    []string{"reason"},
		Description: "Every delivery to customers paused by an operator; written to the platform chain.",
	},
	AuditActionDeliveriesResumed: {
		Description: "Delivery pause lifted by an operator; written to the platform chain.",
	},

	// Log drains.
	AuditActionLogDrainCreated: {
		Required:    []string{"name", "drain_type"},
		Forbidden:   []string{"endpoint_url", "auth_config", "auth_token"},
		Description: "Log drain created. Endpoint host only, auth config redacted.",
	},
	AuditActionLogDrainUpdated: {
		Required:    []string{"changed_fields"},
		Forbidden:   []string{"endpoint_url", "auth_config", "auth_token"},
		Description: "Log drain updated.",
	},
	AuditActionLogDrainDeleted: {
		Description: "Log drain deleted.",
	},
	AuditActionLogDrainRunsDropped: {
		Required:    []string{"run_count", "reason"},
		Forbidden:   []string{"endpoint_url", "auth_config", "auth_token"},
		Description: "A log drain gave up on runs and passed them without sending their events. run_ids names the first 100; reason is endpoint_refused, server_error_outlasted_retries or older_than_retention.",
	},
	AuditActionLogDrainStopped: {
		Required:    []string{"drain_name", "failing_since", "last_error"},
		Forbidden:   []string{"endpoint_url", "auth_config", "auth_token"},
		Description: "Strait turned a log drain off because it failed for 7 days. Its unsent runs wait until they are 7 days old; a person turns the drain on again.",
	},

	// Notification channels.
	AuditActionNotificationChannelCreated: {
		Required:    []string{"name", "channel_type"},
		Forbidden:   []string{"config", "webhook_url", "bot_token"},
		Description: "Notification channel created.",
	},
	AuditActionNotificationChannelUpdated: {
		Required:    []string{"name", "channel_type"},
		Forbidden:   []string{"config", "webhook_url", "bot_token"},
		Description: "Notification channel updated.",
	},
	AuditActionNotificationChannelDeleted: {
		Description: "Notification channel deleted.",
	},

	// Approvals.
	AuditActionApprovalDecisionRefused: {
		Required:    []string{"verdict"},
		Description: "Somebody who may not decide an approval tried to.",
	},
	AuditActionApprovalRouteCreated: {
		Required:    []string{"name", "approvers"},
		Description: "Approval route created; records who decides.",
	},
	AuditActionApprovalRouteUpdated: {
		Required:    []string{"name", "approvers"},
		Description: "Approval route replaced; records who decides from now on.",
	},
	AuditActionApprovalRouteArchived: {
		Description: "Approval route archived; new approvals no longer use it.",
	},
	AuditActionApprovalSettingsReplaced: {
		Required:    []string{"changed_fields"},
		Description: "Approval settings replaced; records whether self approval is allowed.",
	},

	// Event sources + subscriptions + triggers.
	AuditActionEventSourceCreated: {
		Required:    []string{"name"},
		Forbidden:   []string{"signature_secret", "signature_secret_enc"},
		Description: "Event source created.",
	},
	AuditActionEventSourceUpdated: {
		Required:    []string{"changed_fields"},
		Forbidden:   []string{"signature_secret", "signature_secret_enc"},
		Description: "Event source updated.",
	},
	AuditActionEventSourceDeleted: {
		Description: "Event source deleted.",
	},
	AuditActionEventSourceSubscribed: {
		Required:    []string{"subscription_id", "target_type", "target_id"},
		Description: "Target subscribed to an event source.",
	},
	AuditActionEventSourceDispatched: {
		Required:    []string{"source_name", "dispatched"},
		Description: "Event dispatched to subscribers (hot path, async audit).",
	},
	AuditActionEventSubscriptionUpdated: {
		Required:    []string{"source_id", "changed_fields"},
		Description: "Event trigger changed; records the names of the fields, and the target when it is another one.",
	},
	AuditActionEventSubscriptionDeleted: {
		Required:    []string{"source_id"},
		Description: "Event subscription deleted.",
	},
	AuditActionEventSent: {
		Required:    []string{"event_key"},
		Forbidden:   []string{"payload"},
		Description: "Event stored for the waits on a key.",
	},
	AuditActionEventSentByPrefix: {
		Required:    []string{"prefix"},
		Forbidden:   []string{"payload"},
		Description: "Events sent to the open waits whose key has a prefix.",
	},
	AuditActionEventTriggerCancelled: {
		Required:    []string{"event_key"},
		Description: "Event trigger cancelled.",
	},
	AuditActionEventTriggerPurged: {
		Required:    []string{"older_than_days"},
		Description: "Event triggers purged.",
	},

	// Deployment versions.
	AuditActionDeploymentVersionCreated: {
		Required:    []string{"environment"},
		Description: "Artifact deployment version created.",
	},
	AuditActionDeploymentVersionFinalized: {
		Required:    []string{"environment"},
		Description: "Artifact deployment version finalized.",
	},
	AuditActionDeploymentVersionPromoted: {
		Required:    []string{"environment"},
		Description: "Artifact deployment version promoted.",
	},
	AuditActionDeploymentVersionRolledBack: {
		Required:    []string{"environment"},
		Description: "Artifact deployment version rolled back.",
	},

	// Job endpoints.
	AuditActionEndpointSet: {
		Required:    []string{"job_id", "endpoint_url_host"},
		Forbidden:   []string{"endpoint_signing_secret", "signing_secret"},
		Description: "Job HTTP endpoint URL updated; a fresh HMAC signing secret was generated.",
	},
	AuditActionEndpointVerified: {
		Required:    []string{"job_id", "endpoint_url_host", "success"},
		Forbidden:   []string{"endpoint_signing_secret", "signing_secret"},
		Description: "Signed test ping sent to the job endpoint; result recorded.",
	},

	// Usage exports, project budgets, and anomaly thresholds.
	AuditActionUsageExported: {
		Required:    []string{"format", "from", "to"},
		Description: "Org usage report exported.",
	},
	AuditActionProjectBudgetUpdated: {
		Required:    []string{"budget_microusd", "action"},
		Description: "Project budget updated.",
	},
	AuditActionCostBudgetUpdated: {
		Required:    []string{"period", "limit_microusd", "on_breach"},
		Description: "Cost budget created or changed.",
	},
	AuditActionCostBudgetDeleted: {
		Required:    []string{"scope"},
		Description: "Cost budget deleted.",
	},
	AuditActionCostHoldApproved: {
		Required:    []string{"project_id"},
		Description: "Run held by a cost budget approved.",
	},
	AuditActionCostBudgetTimezoneUpdated: {
		Required:    []string{"timezone"},
		Description: "Time zone of an organization's cost budgets changed.",
	},
	AuditActionAnomalyConfigUpdated: {
		Required:    []string{"warning_threshold", "critical_threshold"},
		Description: "Anomaly detection thresholds updated.",
	},

	// Worker connections (gRPC streaming).
	AuditActionWorkerConnected: {
		Required:    []string{"worker_id", "hostname"},
		Description: "Worker connected via gRPC streaming.",
	},
	AuditActionWorkerDisconnected: {
		Required:    []string{"worker_id"},
		Description: "Worker disconnected from gRPC stream.",
	},
	AuditActionWorkerForceDisconnected: {
		Required:    []string{"worker_id", "reason"},
		Description: "Worker force-disconnected by operator or revocation broadcast.",
	},
	AuditActionWorkerDeleteAcked: {
		Required:    []string{"worker_id"},
		Description: "Worker force-disconnect request was acknowledged by the worker-plane replica.",
	},
	AuditActionWorkerDeleteTimeout: {
		Required:    []string{"worker_id", "timeout_ms"},
		Description: "Worker force-disconnect request timed out waiting for worker-plane acknowledgement.",
	},

	// Internal-secret bypass.
	AuditActionInternalSecretBypass: {
		Required:    []string{"gate", "caller", "handler"},
		Description: "Project-scoped handler entered via X-Internal-Secret without a project context. gate names the skipped check, caller is the sender identity (api-key:<id> or 'unknown'), handler names the entry point.",
	},
	AuditActionInternalSecretWrite: {
		Required:    []string{"method", "route", "path", "status"},
		Description: "A write the management secret authenticated that the handler did not audit itself, or one that ended in a server error. A request refused with a 4xx changed nothing and is not recorded.",
	},
	AuditActionInternalSecretRead: {
		Required:    []string{"method", "route", "path", "status"},
		Description: "A read of run data with the internal secret: runs of every kind, dead letters, exports and event waits. A refused read showed nothing and is not recorded.",
	},
}

// ForbiddenKeysFor returns the union of the action-specific forbidden keys
// and commonForbiddenKeys. Used by TestAuditDetailSchema.
func ForbiddenKeysFor(action string) []string {
	schema, ok := AuditActionSchemas[action]
	if !ok {
		return append([]string(nil), commonForbiddenKeys...)
	}
	out := make([]string, 0, len(schema.Forbidden)+len(commonForbiddenKeys))
	out = append(out, schema.Forbidden...)
	out = append(out, commonForbiddenKeys...)
	return out
}
