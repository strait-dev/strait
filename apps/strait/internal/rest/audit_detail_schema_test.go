package rest

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestAuditActionSchemas_CompleteCoverage asserts every registered audit
// action has a corresponding schema entry. New actions must add both the
// const (audit_actions.go) and the schema (audit_schema.go).
func TestAuditActionSchemas_CompleteCoverage(t *testing.T) {
	t.Parallel()

	missing := []string{}
	for _, action := range domain.KnownAuditActions() {
		if _, ok := domain.AuditActionSchemas[action]; !ok {
			missing = append(missing, action)
		}
	}
	require.Empty(t, missing)

	// And the reverse: no stale schema entries.
	stale := []string{}
	for action := range domain.AuditActionSchemas {
		if !domain.IsKnownAuditAction(action) {
			stale = append(stale, action)
		}
	}
	require.Empty(t, stale)
}

// handlerActionPayloads maps every action to a realistic detail payload
// (matching the schema's Required keys). Used to validate that every action
// name is emittable and round-trips through the emit path with the schema
// satisfied.
var handlerActionPayloads = map[string]map[string]any{
	domain.AuditActionAPIKeyCreated:                   {"name": "CLI Key", "key_prefix": "strait_abc123"},
	domain.AuditActionAPIKeyRevoked:                   nil,
	domain.AuditActionWorkflowUpdated:                 {"changed_fields": []string{"enabled"}},
	domain.AuditActionWorkflowArchived:                nil,
	domain.AuditActionWorkflowUnarchived:              nil,
	domain.AuditActionScheduleCreated:                 {"target_kind": "job", "target_id": "job-1", "name": "nightly", "cron": "0 3 * * *"},
	domain.AuditActionScheduleUpdated:                 {"changed_fields": []string{"cron"}},
	domain.AuditActionScheduleDeleted:                 {"target_kind": "job", "target_id": "job-1", "name": "nightly"},
	domain.AuditActionSchedulePaused:                  {"reason": "maintenance"},
	domain.AuditActionScheduleResumed:                 nil,
	domain.AuditActionEventSubscriptionUpdated:        {"source_id": "src-1", "changed_fields": []string{"enabled"}},
	domain.AuditActionProjectWebhookSecretRotated:     {"grace_period_secs": 3600},
	domain.AuditActionWorkerSigningSecretRotated:      {"grace_period_secs": 86400, "environment_id": "env-1"},
	domain.AuditActionWorkerSigningSecretDeleted:      {"environment_id": "env-1"},
	domain.AuditActionProjectRenamed:                  {"name": "Shop"},
	domain.AuditActionAPIKeyRotated:                   {"new_key_id": "key-new", "grace_expires_at": "2026-04-11T12:00:00Z", "grace_period_minute": 60},
	domain.AuditActionAPIKeyListRead:                  {"count": 5},
	domain.AuditActionSupportGrantCreated:             {"name": "ticket 41", "key_prefix": "strait_support_abc12", "expires_at": "2026-04-11T12:00:00Z", "values_allowed": false},
	domain.AuditActionSupportGrantRevoked:             nil,
	domain.AuditActionSupportBundleRead:               {"grant_id": "grant-1", "values_allowed": false},
	domain.AuditActionAuthRunTokenRejected:            {"reason": "bad_issuer", "run_id": "run-1", "issuer_present": true},
	domain.AuditActionAuditExported:                   {"from": "2026-04-01", "to": "2026-04-11", "format": "csv"},
	domain.AuditActionAuditExportCapped:               {"exported": 1000000},
	domain.AuditActionAuditListRead:                   {"count": 100},
	domain.AuditActionAuditSingleRead:                 {"target_id": "ev-1"},
	domain.AuditActionAuditChainVerified:              {"events_checked": 500, "valid": true},
	domain.AuditActionKeyRotated:                      {"previous_epoch": 1, "new_epoch": 2, "rotated_by": "actor-1"},
	domain.AuditActionRetentionTrimmed:                {"deleted_count": 42, "trimmed_before": "2026-04-01T00:00:00Z", "anchor_seq": 42, "anchor_hash": "abc123"},
	domain.AuditActionDeadletterRead:                  {"filter": "project_id=proj-1&limit=50&cursor=", "count": 3},
	domain.AuditActionRecordPurged:                    {"project_id": "proj-1", "last_seq": 12, "last_hash": "ab"},
	domain.AuditActionProjectDeleteRequested:          {"project_id": "proj-1", "deleted_at": "2026-01-01T00:00:00Z", "erase_after": "2026-01-31T00:00:00Z"},
	domain.AuditActionDeadletterReplayed:              {"deadletter_id": "dlq-1", "new_event_id": "ev-new-1"},
	domain.AuditActionDeadletterDropped:               {"deadletter_id": "dlq-1", "reason": "operator_drop"},
	domain.AuditActionDeadletterAged:                  {"dropped_count": int64(7), "reason": "max_age_exceeded"},
	domain.AuditActionExportCapUpdated:                {"old_cap": int64(1000), "new_cap": int64(500)},
	domain.AuditActionRetentionUpdated:                {"old_days": 365, "new_days": 30},
	domain.AuditActionDeviceCodeApproved:              {"user_code": "ABCD-1234", "api_key_id": "key-1"},
	domain.AuditActionProjectCreated:                  {"name": "My Project", "org_id": "org-1"},
	domain.AuditActionProjectDeleted:                  nil,
	domain.AuditActionProjectSuspended:                nil,
	domain.AuditActionProjectResumed:                  nil,
	domain.AuditActionProjectSettingsUpdated:          {"changes": map[string]any{"default_region": "iad"}},
	domain.AuditActionEnvironmentCreated:              {"name": "prod", "slug": "prod", "parent_id": "", "variable_keys": []string{"DATABASE_URL"}},
	domain.AuditActionEnvironmentUpdated:              {"changed_fields": []string{"name"}, "name": "prod", "variable_keys": []string{"DATABASE_URL"}},
	domain.AuditActionEnvironmentDeleted:              {"name": "prod"},
	domain.AuditActionEnvironmentArchived:             {"name": "prod"},
	domain.AuditActionEnvironmentUnarchived:           {"name": "prod"},
	domain.AuditActionJobCreated:                      {"name": "Daily", "slug": "daily", "execution_mode": "http"},
	domain.AuditActionJobUpdated:                      {"changes": map[string]any{"name": "New"}},
	domain.AuditActionJobCloned:                       {"source_job_id": "job-1", "new_name": "Daily Copy", "new_slug": "daily-copy"},
	domain.AuditActionJobDeleted:                      nil,
	domain.AuditActionJobPaused:                       {"reason": "maintenance"},
	domain.AuditActionJobResumed:                      nil,
	domain.AuditActionJobBatchCreated:                 {"count": 10, "job_ids": []string{"job-1", "job-2"}},
	domain.AuditActionJobBatchEnabled:                 {"count": 5, "job_ids": []string{"job-1"}},
	domain.AuditActionJobBatchDisabled:                {"count": 5, "job_ids": []string{"job-1"}},
	domain.AuditActionJobTriggered:                    {"run_id": "run-1"},
	domain.AuditActionJobBulkTriggered:                {"batch_id": "batch-1", "total": 100, "created": 100},
	domain.AuditActionCleanupFailed:                   {"run_id": "run-2", "parent_run_id": "run-1", "state": "failed"},
	domain.AuditActionWorkflowTriggered:               {"run_id": "run-1", "workflow_id": "wf-1", "created": true},
	domain.AuditActionJobsExported:                    {"format": "ndjson", "project_id": "proj-1"},
	domain.AuditActionJobGroupCreated:                 {"name": "daily-group", "slug": "daily"},
	domain.AuditActionJobGroupUpdated:                 {"changes": map[string]any{"name": "new"}, "name": "new"},
	domain.AuditActionJobGroupDeleted:                 {"name": "g1", "slug": "g1"},
	domain.AuditActionJobGroupPausedAll:               {"name": "g1"},
	domain.AuditActionJobGroupResumedAll:              {"name": "g1"},
	domain.AuditActionJobDependencyCreated:            {"job_id": "job-1", "depends_on_job_id": "job-2", "condition": "completed"},
	domain.AuditActionJobDependencyDeleted:            {"job_id": "job-1", "depends_on_job_id": "job-2"},
	domain.AuditActionRunCancelled:                    {"job_id": "job-1", "previous_status": "running", "children_canceled": int64(0)},
	domain.AuditActionRunReplayed:                     {"original_run_id": "run-old", "job_id": "job-1"},
	domain.AuditActionRunReplayedDeadletter:           {"original_run_id": "run-old", "job_id": "job-1"},
	domain.AuditActionRunBulkReplayedDeadletter:       {"count": 5, "project_id": "proj-1"},
	domain.AuditActionRunDebugModeSet:                 {"enabled": true},
	domain.AuditActionRunIdempotencyKeyReset:          nil,
	domain.AuditActionRunRescheduled:                  {"job_id": "job-1", "new_scheduled_at": "2026-04-11T13:00:00Z"},
	domain.AuditActionRunBulkReplayed:                 {"count": 5, "total": 5},
	domain.AuditActionRunBulkCancelled:                {"total": 5, "canceled": 5, "failed": 0},
	domain.AuditActionRunBulkCancelledAll:             {"project_id": "proj-1", "canceled": 10},
	domain.AuditActionRunPaused:                       {"job_id": "job-1"},
	domain.AuditActionRunResumed:                      {"job_id": "job-1"},
	domain.AuditActionRunRestarted:                    {"job_id": "job-1"},
	domain.AuditActionRunsExported:                    {"format": "csv", "from": "2026-04-01", "to": "2026-04-11", "project_id": "proj-1"},
	domain.AuditActionSecretCreated:                   {"secret_key": "DATABASE_URL", "environment": "prod"},
	domain.AuditActionSecretDeleted:                   {"secret_key": "DATABASE_URL", "environment": "prod"},
	domain.AuditActionSecretListRead:                  {"count": 5},
	domain.AuditActionSecretUpdated:                   {"secret_key": "DATABASE_URL", "environment": "prod"},
	domain.AuditActionSecretRead:                      {"secret_id": "sec-1", "name": "DATABASE_URL", "secret_key": "DATABASE_URL"},
	domain.AuditActionSSETokenCreated:                 {"expires_at": "2026-04-11T12:05:00Z", "scope_count": 3},
	domain.AuditActionRoleCreated:                     {"name": "admin", "permissions": []string{"*"}},
	domain.AuditActionRoleUpdated:                     {"changes": map[string]any{"before": map[string]any{}, "after": map[string]any{}}},
	domain.AuditActionRoleDeleted:                     nil,
	domain.AuditActionRoleSystemSeeded:                {"project_id": "proj-1"},
	domain.AuditActionPermissionGranted:               {"user_id": "user-1", "project_id": "proj-1"},
	domain.AuditActionPermissionRevoked:               {"user_id": "user-1", "project_id": "proj-1", "role_id": "role-1"},
	domain.AuditActionResourcePolicyCreated:           {"resource_type": "job", "resource_id": "job-1", "user_id": "user-1", "actions": []string{"read"}},
	domain.AuditActionResourcePolicyDeleted:           {"affected_user": "user-1"},
	domain.AuditActionTagPolicyCreated:                {"tag_key": "env", "tag_value": "prod", "resource_type": "job", "user_id": "user-1", "actions": []string{"read"}},
	domain.AuditActionTagPolicyDeleted:                nil,
	domain.AuditActionPipelineCreated:                 {"name": "Pipeline", "slug": "pipeline", "step_count": 3},
	domain.AuditActionPipelineUpdated:                 {"new_version": 2, "name": "Pipeline"},
	domain.AuditActionPipelineUpdatedBreaking:         {"previous_version_id": "v1", "active_runs_on_previous_version": 5, "new_version": 2},
	domain.AuditActionPipelineDeleted:                 {"name": "Pipeline"},
	domain.AuditActionPipelineTriggered:               {"run_id": "wf-run-1"},
	domain.AuditActionPipelineDryRun:                  {"step_count": 3},
	domain.AuditActionPipelinePlanRequested:           {"step_count": 3},
	domain.AuditActionPipelineSimulationSaved:         {"pipeline_id": "wf-1", "mode": "dry_run"},
	domain.AuditActionPipelineSimulationShared:        {"pipeline_id": "wf-1", "expires_at": "2026-01-02T00:00:00Z"},
	domain.AuditActionPipelineSimulationShareRevoked:  {"pipeline_id": "wf-1"},
	domain.AuditActionPipelineDraftSaved:              {"base_version": 1},
	domain.AuditActionPipelineDraftDiscarded:          {"name": "p"},
	domain.AuditActionPipelineCloned:                  {"source_pipeline_id": "wf-1", "new_name": "Pipeline Copy"},
	domain.AuditActionPipelinesExported:               {"format": "ndjson", "project_id": "proj-1"},
	domain.AuditActionPipelineRunCancelled:            {"pipeline_id": "wf-1"},
	domain.AuditActionPipelineRunPaused:               {"pipeline_id": "wf-1"},
	domain.AuditActionPipelineRunResumed:              {"pipeline_id": "wf-1"},
	domain.AuditActionPipelineDeadLetterReplayed:      {"kind": "sleep", "subject_id": "subject-1"},
	domain.AuditActionPipelineRunRetried:              {"original_run_id": "wf-run-old"},
	domain.AuditActionPipelineRunSubtreeReplayed:      {"original_run_id": "wf-run-old", "from_step_ref": "step-a"},
	domain.AuditActionPipelineRunBulkCancelled:        {"total": 5, "count": 5},
	domain.AuditActionPipelineRunBulkReplayed:         {"total": 5, "count": 5},
	domain.AuditActionPipelineRunCompensated:          {"pipeline_id": "wf-1"},
	domain.AuditActionPipelineStepSkipped:             {"pipeline_run_id": "wfr-1", "step_ref": "skip-me"},
	domain.AuditActionPipelineStepForceCompleted:      {"pipeline_run_id": "wfr-1", "step_ref": "stuck"},
	domain.AuditActionPipelineStepRetried:             {"pipeline_run_id": "wfr-1", "step_ref": "flaky"},
	domain.AuditActionPipelinePolicyUpserted:          {"project_id": "proj-1"},
	domain.AuditActionCanaryDeploymentCreated:         {"pipeline_id": "wf-1", "source_version": 1, "target_version": 2, "traffic_pct": 10},
	domain.AuditActionCanaryDeploymentUpdated:         {"pipeline_id": "wf-1", "traffic_pct": 50},
	domain.AuditActionCanaryDeploymentRolledBack:      {"pipeline_id": "wf-1"},
	domain.AuditActionWebhookTested:                   {"url_host": "example.com"},
	domain.AuditActionWebhookDeliveryReplayed:         {"original_delivery_id": "d-1"},
	domain.AuditActionWebhookDeliveryRetried:          {"subscription_id": "sub-1"},
	domain.AuditActionWebhookSubscriptionCreated:      {"url_host": "example.com", "event_types": []string{"run.completed"}},
	domain.AuditActionWebhookSubscriptionUpdated:      {"url_host": "example.com", "event_types": []string{"run.completed"}},
	domain.AuditActionWebhookSubscriptionDeleted:      {"url_host": "example.com"},
	domain.AuditActionWebhookURLReviewUpdated:         {"enabled": true},
	domain.AuditActionWebhookURLApproved:              {"url_host": "h"},
	domain.AuditActionDeliveriesPaused:                {"reason": "incident"},
	domain.AuditActionWebhookSubscriptionRotateSecret: {"grace_expires_at": "2026-04-12", "grace_period_minutes": 60},
	domain.AuditActionLogDrainCreated:                 {"name": "datadog", "drain_type": "datadog", "endpoint_host": "logs.datadoghq.com"},
	domain.AuditActionLogDrainUpdated:                 {"changed_fields": []string{"endpoint_url"}, "endpoint_host": "logs2.datadoghq.com"},
	domain.AuditActionLogDrainDeleted:                 nil,
	domain.AuditActionLogDrainRunsDropped:             {"run_count": 1, "reason": "endpoint_refused", "run_ids": []string{"run-1"}},
	domain.AuditActionLogDrainStopped:                 {"drain_name": "datadog", "failing_since": "2026-01-01T00:00:00Z", "last_error": "the endpoint answered 503"},
	domain.AuditActionNotificationChannelCreated:      {"name": "#alerts", "channel_type": "slack"},
	domain.AuditActionNotificationChannelUpdated:      {"name": "#alerts", "channel_type": "slack"},
	domain.AuditActionNotificationChannelDeleted:      nil,
	domain.AuditActionApprovalDecisionRefused:         {"verdict": "approve"},
	domain.AuditActionApprovalRouteCreated:            {"name": "critical actions", "approvers": []string{"user-1"}},
	domain.AuditActionApprovalRouteUpdated:            {"name": "critical actions", "approvers": []string{"user-1"}},
	domain.AuditActionApprovalRouteArchived:           nil,
	domain.AuditActionApprovalSettingsReplaced:        {"changed_fields": []string{"allow_self_approval"}, "allow_self_approval": true},
	domain.AuditActionEventSourceCreated:              {"name": "github-webhook"},
	domain.AuditActionEventSourceUpdated:              {"changed_fields": []string{"name"}},
	domain.AuditActionEventSourceDeleted:              nil,
	domain.AuditActionEventSourceSubscribed:           {"subscription_id": "sub-1", "target_type": "job", "target_id": "job-1"},
	domain.AuditActionEventSourceDispatched:           {"source_name": "github", "dispatched": 3, "payload_size": 1024},
	domain.AuditActionEventSubscriptionDeleted:        {"source_id": "src-1"},
	domain.AuditActionEventSent:                       {"event_key": "order.paid", "source_type": "pipeline_step"},
	domain.AuditActionEventSentByPrefix:               {"prefix": "order.", "trigger_count": 5},
	domain.AuditActionEventTriggerCancelled:           {"event_key": "order.paid"},
	domain.AuditActionEventTriggerPurged:              {"older_than_days": 30, "deleted": 100},
	domain.AuditActionEndpointSet:                     {"job_id": "job-1", "endpoint_url_host": "example.com"},
	domain.AuditActionEndpointVerified:                {"job_id": "job-1", "endpoint_url_host": "example.com", "success": true},
	domain.AuditActionUsageExported:                   {"format": "csv", "from": "2026-04-01", "to": "2026-04-11"},
	domain.AuditActionProjectBudgetUpdated:            {"budget_microusd": int64(5000000), "action": "warn"},
	domain.AuditActionCostBudgetUpdated:               {"period": "day", "limit_microusd": int64(5000000), "on_breach": "hold"},
	domain.AuditActionCostBudgetDeleted:               {"scope": "project"},
	domain.AuditActionCostHoldApproved:                {"project_id": "proj-1"},
	domain.AuditActionCostBudgetTimezoneUpdated:       {"timezone": "Asia/Tokyo"},
	domain.AuditActionAnomalyConfigUpdated:            {"warning_threshold": 1.5, "critical_threshold": 2.0},
	domain.AuditActionWorkerConnected:                 {"worker_id": "wkr-1", "hostname": "host-a"},
	domain.AuditActionWorkerDisconnected:              {"worker_id": "wkr-1"},
	domain.AuditActionWorkerForceDisconnected:         {"worker_id": "wkr-1", "reason": "operator_disconnect"},
	domain.AuditActionWorkerDeleteAcked:               {"worker_id": "wkr-1"},
	domain.AuditActionWorkerDeleteTimeout:             {"worker_id": "wkr-1", "timeout_ms": float64(5000)},
	domain.AuditActionOIDCMappingCreated:              {"claim_name": "azp", "claim_value": "deploy-bot", "role_id": "role-1", "scopes": []string{"jobs:read"}},
	domain.AuditActionOIDCMappingDeleted:              nil,
	domain.AuditActionInternalSecretBypass:            {"gate": "batch_enable_jobs.project_match", "caller": "internal_secret", "handler": "handleBatchEnableJobs"},
	domain.AuditActionJobCanaryCreated:                {"job_id": "job-1", "source_version": 1, "target_version": 2, "traffic_pct": 10},
	domain.AuditActionJobCanaryUpdated:                {"job_id": "job-1", "traffic_pct": 50},
	domain.AuditActionJobCanaryRolledBack:             {"job_id": "job-1"},
	domain.AuditActionInternalSecretWrite:             {"method": "POST", "route": "/v2/projects/", "path": "/v2/projects", "status": 201},
	domain.AuditActionInternalSecretRead:              {"method": "GET", "route": "/v2/runs/{run_id}", "path": "/v2/runs/run-1", "status": 200},
	domain.AuditActionDeploymentVersionCreated:        {"environment": "prod"},
	domain.AuditActionDeploymentVersionFinalized:      {"environment": "prod"},
	domain.AuditActionDeploymentVersionPromoted:       {"environment": "prod"},
	domain.AuditActionDeploymentVersionRolledBack:     {"environment": "prod"},
}

// TestAuditDetailSchema_RequiredKeysPresent exercises every registered
// action through the emit path with a realistic payload and asserts the
// captured event's details contain every schema-required key.
func TestAuditDetailSchema_RequiredKeysPresent(t *testing.T) {
	t.Parallel()

	var (
		mu       sync.Mutex
		captured = map[string]*domain.AuditEvent{}
	)
	ms := &APIStoreMock{
		AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
			mu.Lock()
			defer mu.Unlock()
			clone := *ev
			captured[ev.Action] = &clone
			return nil
		}),
	}

	srv := newTestServer(t, ms, nil, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-schema")
	ctx = context.WithValue(ctx, ctxActorIDKey, "actor-schema")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "user")

	for _, action := range domain.KnownAuditActions() {
		payload := handlerActionPayloads[action]
		srv.emitAuditEvent(ctx, action, "schema_probe", "probe-1", payload)
	}

	mu.Lock()
	defer mu.Unlock()

	for _, action := range domain.KnownAuditActions() {
		ev, ok := captured[action]
		if !ok {
			assert.Failf(t, "test failure",

				"action %q did not produce a captured event", action)
			continue
		}
		schema := domain.AuditActionSchemas[action]

		var details map[string]any
		if len(ev.Details) > 0 {
			if err := json.Unmarshal(ev.Details, &details); err != nil {
				assert.Failf(t, "test failure",

					"action %q: details unmarshal: %v", action, err)
				continue
			}
		}

		// Required keys must be present and non-zero.
		for _, key := range schema.Required {
			v, present := details[key]
			if !present {
				assert.Failf(t, "test failure",

					"action %q: missing required details key %q (have: %v)",
					action, key, keysOf(details))
				continue
			}
			assert.False(
				t, isZero(v))
		}

		// Forbidden keys must be absent.
		for _, key := range domain.ForbiddenKeysFor(action) {
			if _, present := details[key]; present {
				assert.Failf(t, "test failure",

					"action %q: forbidden details key %q is present (defense-in-depth violation)",
					action, key)
			}
		}
	}
}

// keysOf returns the sorted keys of a map for human-friendly error messages.
func keysOf(m map[string]any) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// isZero reports whether v is a go zero value for its type: nil, "",
// 0, false, or an empty slice/map. Used to reject empty required keys.
func isZero(v any) bool {
	if v == nil {
		return true
	}
	switch x := v.(type) {
	case string:
		return x == ""
	case bool:
		return false // a present bool is non-zero by presence alone (false is meaningful)
	case float64:
		return x == 0
	case int:
		return x == 0
	case int64:
		return x == 0
	case []any:
		return len(x) == 0
	case map[string]any:
		return len(x) == 0
	}
	return false
}
