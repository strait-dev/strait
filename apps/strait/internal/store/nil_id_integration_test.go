//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// DOM-012: the nil UUID parses, and no record has it. A getter of one record
// says its not-found error. A lookup that asks whether a record has something
// says there is nothing, as it does for any other id. A getter that is added
// belongs in one of these tables.
func TestNilIDIsNeverFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	// Rows to find, so that a getter that ignores its id would return one.
	job := mustCreateJob(t, ctx, q, newID())
	mustCreateRun(t, ctx, q, job)
	p := scopedProject(job.ProjectID)
	project := job.ProjectID
	nilID := uuid.Nil.String()

	records := []struct {
		name string
		want error
		get  func() (any, error)
	}{
		{"GetAPIKeyByID", store.ErrAPIKeyNotFound, func() (any, error) { return q.GetAPIKeyByID(ctx, p, nilID) }},
		{"GetActiveCanaryDeployment", store.ErrCanaryNotFound, func() (any, error) { return q.GetActiveCanaryDeployment(ctx, p, nilID) }},
		{"GetAuditEvent", store.ErrAuditEventNotFound, func() (any, error) { return q.GetAuditEvent(ctx, project, nilID) }},
		{"GetAuditEventDeadletter", store.ErrAuditDeadletterNotFound, func() (any, error) { return q.GetAuditEventDeadletter(ctx, nilID, project) }},
		{"GetAuditEventScoped", store.ErrAuditEventNotFound, func() (any, error) { return q.GetAuditEventScoped(ctx, p, nilID) }},
		{"GetBatchOperation", store.ErrBatchOperationNotFound, func() (any, error) { return q.GetBatchOperation(ctx, p, nilID) }},
		{"GetConnection", store.ErrConnectionNotFound, func() (any, error) { return q.GetConnection(ctx, p, nilID) }},
		{"GetCostHold", store.ErrCostHoldNotFound, func() (any, error) { return q.GetCostHold(ctx, p, nilID) }},
		{"GetDebugBundle", store.ErrRunNotFound, func() (any, error) { return q.GetDebugBundle(ctx, nilID) }},
		{"GetDeploymentVersionScoped", store.ErrDeploymentVersionNotFound, func() (any, error) { return q.GetDeploymentVersionScoped(ctx, p, nilID) }},
		{"GetEnvironment", store.ErrEnvironmentNotFound, func() (any, error) { return q.GetEnvironment(ctx, p, nilID) }},
		{"GetEventSourceScoped", store.ErrEventSourceNotFound, func() (any, error) { return q.GetEventSourceScoped(ctx, p, nilID) }},
		{"GetEventSubscription", store.ErrEventSubscriptionNotFound, func() (any, error) { return q.GetEventSubscription(ctx, p, nilID) }},
		{"GetInboundEvent", store.ErrInboundEventNotFound, func() (any, error) { return q.GetInboundEvent(ctx, p, nilID) }},
		{"GetJob", store.ErrJobNotFound, func() (any, error) { return q.GetJob(ctx, nilID) }},
		{"GetJobAtVersion", store.ErrJobNotFound, func() (any, error) { return q.GetJobAtVersion(ctx, nilID, 1) }},
		{"GetJobAtVersionScoped", store.ErrJobNotFound, func() (any, error) { return q.GetJobAtVersionScoped(ctx, p, nilID, 1) }},
		{"GetJobDependency", store.ErrJobDependencyNotFound, func() (any, error) { return q.GetJobDependency(ctx, p, nilID) }},
		{"GetJobGroup", store.ErrJobGroupNotFound, func() (any, error) { return q.GetJobGroup(ctx, p, nilID) }},
		{"GetJobGroupStats", store.ErrJobGroupNotFound, func() (any, error) { return q.GetJobGroupStats(ctx, p, nilID) }},
		{"GetJobMemoryForActiveRun", store.ErrRunNotFound, func() (any, error) { return q.GetJobMemoryForActiveRun(ctx, p, nilID, nilID, "k", 1) }},
		{"GetJobSLO", store.ErrJobSLONotFound, func() (any, error) { return q.GetJobSLO(ctx, nilID) }},
		{"GetJobScoped", store.ErrJobNotFound, func() (any, error) { return q.GetJobScoped(ctx, p, nilID) }},
		{"GetJobSecret", store.ErrJobSecretNotFound, func() (any, error) { return q.GetJobSecret(ctx, p, nilID) }},
		{"GetJobVersionByVersionID", store.ErrJobVersionNotFound, func() (any, error) { return q.GetJobVersionByVersionID(ctx, p, job.ID, nilID) }},
		{"GetKnownActor", store.ErrKnownActorNotFound, func() (any, error) { return q.GetKnownActor(ctx, nilID) }},
		{"GetLatestJobCanary", store.ErrCanaryNotFound, func() (any, error) { return q.GetLatestJobCanary(ctx, p, nilID) }},
		{"GetLatestWorkflowCanary", store.ErrCanaryNotFound, func() (any, error) { return q.GetLatestWorkflowCanary(ctx, p, nilID) }},
		{"GetLogDrainScoped", store.ErrLogDrainNotFound, func() (any, error) { return q.GetLogDrainScoped(ctx, p, nilID) }},
		{"GetNotificationChannel", store.ErrNotificationChannelNotFound, func() (any, error) { return q.GetNotificationChannel(ctx, nilID, project) }},
		{"GetProjectRole", store.ErrRoleNotFound, func() (any, error) { return q.GetProjectRole(ctx, p, nilID) }},
		{"GetQuarantinedOutbox", store.ErrOutboxRowNotFound, func() (any, error) { return q.GetQuarantinedOutbox(ctx, project, nilID) }},
		{"GetResolvedEnvironmentVariables", store.ErrEnvironmentNotFound, func() (any, error) { return q.GetResolvedEnvironmentVariables(ctx, p, nilID) }},
		{"GetRun", store.ErrRunNotFound, func() (any, error) { return q.GetRun(ctx, nilID) }},
		{"GetRunEnvironmentID", store.ErrRunNotFound, func() (any, error) { return q.GetRunEnvironmentID(ctx, p, nilID) }},
		{"GetRunScoped", store.ErrRunNotFound, func() (any, error) { return q.GetRunScoped(ctx, p, nilID) }},
		{"GetRunStateForActiveRun", store.ErrRunNotFound, func() (any, error) { return q.GetRunStateForActiveRun(ctx, p, nilID, "k", 1) }},
		{"GetRunStatus", store.ErrRunNotFound, func() (any, error) { return q.GetRunStatus(ctx, nilID) }},
		{"GetRunTokenState", store.ErrRunNotFound, func() (any, error) { return q.GetRunTokenState(ctx, nilID) }},
		{"GetRunWithCacheVersion", store.ErrRunNotFound, func() (any, error) { run, _, err := q.GetRunWithCacheVersion(ctx, nilID); return run, err }},
		{"GetStepRunByWorkflowRunAndRef", store.ErrWorkflowStepRunNotFound, func() (any, error) { return q.GetStepRunByWorkflowRunAndRef(ctx, nilID, "a") }},
		{"GetStepRunByWorkflowRunAndRefScoped", store.ErrWorkflowStepRunNotFound, func() (any, error) { return q.GetStepRunByWorkflowRunAndRefScoped(ctx, p, nilID, "a") }},
		{"GetWebhookDeliveryScoped", store.ErrWebhookDeliveryNotFound, func() (any, error) { return q.GetWebhookDeliveryScoped(ctx, p, nilID) }},
		{"GetWebhookSubscription", store.ErrWebhookSubscriptionNotFound, func() (any, error) { return q.GetWebhookSubscription(ctx, nilID) }},
		{"GetWebhookSubscriptionScoped", store.ErrWebhookSubscriptionNotFound, func() (any, error) { return q.GetWebhookSubscriptionScoped(ctx, p, nilID) }},
		{"GetWebhookSubscriptionSecrets", store.ErrWebhookSubscriptionNotFound, func() (any, error) {
			secret, _, _, err := q.GetWebhookSubscriptionSecrets(ctx, nilID)
			return secret, err
		}},
		{"GetWorkerScoped", store.ErrWorkerNotFound, func() (any, error) { return q.GetWorkerScoped(ctx, p, nilID) }},
		{"GetWorkerTask", store.ErrWorkerTaskNotFound, func() (any, error) { return q.GetWorkerTask(ctx, nilID) }},
		{"GetWorkflow", store.ErrWorkflowNotFound, func() (any, error) { return q.GetWorkflow(ctx, nilID) }},
		{"GetWorkflowRun", store.ErrWorkflowRunNotFound, func() (any, error) { return q.GetWorkflowRun(ctx, nilID) }},
		{"GetWorkflowRunScoped", store.ErrWorkflowRunNotFound, func() (any, error) { return q.GetWorkflowRunScoped(ctx, p, nilID) }},
		{"GetWorkflowRunWithCacheVersion", store.ErrWorkflowRunNotFound, func() (any, error) {
			run, _, err := q.GetWorkflowRunWithCacheVersion(ctx, nilID)
			return run, err
		}},
		{"GetWorkflowScoped", store.ErrWorkflowNotFound, func() (any, error) { return q.GetWorkflowScoped(ctx, p, nilID) }},
		{"GetWorkflowSnapshot", store.ErrWorkflowSnapshotNotFound, func() (any, error) { return q.GetWorkflowSnapshot(ctx, project, nilID) }},
		{"GetWorkflowSnapshotScoped", store.ErrWorkflowSnapshotNotFound, func() (any, error) { return q.GetWorkflowSnapshotScoped(ctx, p, nilID) }},
		{"GetWorkflowStep", store.ErrWorkflowStepNotFound, func() (any, error) { return q.GetWorkflowStep(ctx, nilID) }},
		{"GetWorkflowStepRun", store.ErrWorkflowStepRunNotFound, func() (any, error) { return q.GetWorkflowStepRun(ctx, nilID) }},
		{"GetWorkflowStepRunScoped", store.ErrWorkflowStepRunNotFound, func() (any, error) { return q.GetWorkflowStepRunScoped(ctx, p, nilID) }},
		{"GetWorkflowVersion", store.ErrWorkflowNotFound, func() (any, error) { return q.GetWorkflowVersion(ctx, nilID, 1) }},
		{"GetWorkflowVersionByVersionID", store.ErrWorkflowVersionNotFound, func() (any, error) { return q.GetWorkflowVersionByVersionID(ctx, nilID, nilID) }},
		{"GetWorkflowVersionByVersionIDScoped", store.ErrWorkflowVersionNotFound, func() (any, error) { return q.GetWorkflowVersionByVersionIDScoped(ctx, p, nilID, nilID) }},
		{"GetWorkflowVersionScoped", store.ErrWorkflowNotFound, func() (any, error) { return q.GetWorkflowVersionScoped(ctx, p, nilID, 1) }},
	}
	for _, tc := range records {
		t.Run("DOM-012 "+tc.name+" says not found", func(t *testing.T) {
			got, err := tc.get()

			require.ErrorIs(t, err, tc.want)
			assert.Empty(t, got)
		})
	}

	optional := []struct {
		name string
		get  func() (any, error)
	}{
		{"FindRecentRunByPayload", func() (any, error) {
			return q.FindRecentRunByPayload(ctx, nilID, []byte(`{}`), time.Now().Add(-time.Hour))
		}},
		{"GetCostGateDefaultAction", func() (any, error) { return q.GetCostGateDefaultAction(ctx, nilID) }},
		{"GetCostGateDefaultActionScoped", func() (any, error) { return q.GetCostGateDefaultActionScoped(ctx, p, nilID) }},
		{"GetEventTriggerByJobRunID", func() (any, error) { return q.GetEventTriggerByJobRunID(ctx, nilID) }},
		{"GetEventTriggerByStepRunID", func() (any, error) { return q.GetEventTriggerByStepRunID(ctx, nilID) }},
		{"GetEventTriggerByStepRunIDScoped", func() (any, error) { return q.GetEventTriggerByStepRunIDScoped(ctx, p, nilID) }},
		{"GetJobMemory", func() (any, error) { return q.GetJobMemory(ctx, p, nilID, "k") }},
		{"GetLatestCheckpoint", func() (any, error) { return q.GetLatestCheckpoint(ctx, nilID) }},
		{"GetLatestCheckpointScoped", func() (any, error) { return q.GetLatestCheckpointScoped(ctx, p, nilID) }},
		{"GetMemberRoleScoped", func() (any, error) { return q.GetMemberRoleScoped(ctx, p, nilID) }},
		{"GetOpenWorkerTaskByAssignment", func() (any, error) { return q.GetOpenWorkerTaskByAssignment(ctx, nilID, nilID, project, nilID, 1) }},
		{"GetOpenWorkerTaskByRunID", func() (any, error) { return q.GetOpenWorkerTaskByRunID(ctx, nilID, project, nilID) }},
		{"GetRunByIdempotencyKey", func() (any, error) { return q.GetRunByIdempotencyKey(ctx, nilID, "k") }},
		{"GetRunState", func() (any, error) { return q.GetRunState(ctx, nilID, "k") }},
		{"GetRunsByIDs", func() (any, error) { return q.GetRunsByIDs(ctx, []string{nilID}) }},
		{"GetRunsByIDsScoped", func() (any, error) { return q.GetRunsByIDsScoped(ctx, p, []string{nilID}) }},
		{"GetStepRunByJobRunID", func() (any, error) { return q.GetStepRunByJobRunID(ctx, nilID) }},
		{"GetWorkerProjectByID", func() (any, error) {
			owner, found, err := q.GetWorkerProjectByID(ctx, nilID)
			assert.False(t, found)
			return owner, err
		}},
		{"GetWorkflowStepApprovalByStepRunID", func() (any, error) { return q.GetWorkflowStepApprovalByStepRunID(ctx, nilID) }},
		{"GetWorkflowStepApprovalByStepRunIDScoped", func() (any, error) { return q.GetWorkflowStepApprovalByStepRunIDScoped(ctx, p, nilID) }},
	}
	for _, tc := range optional {
		t.Run("DOM-012 "+tc.name+" has nothing", func(t *testing.T) {
			got, err := tc.get()

			require.NoError(t, err)
			assert.Empty(t, got)
		})
	}

	// The nil UUID marks rows that belong to no project, so it is refused as a
	// tenant before any statement (DB-014) rather than looked up.
	t.Run("DOM-012 the nil project is refused as a scope", func(t *testing.T) {
		_, err := q.GetProject(ctx, scopedProject(nilID))

		var invalid *domain.InvalidIDError
		require.ErrorAs(t, err, &invalid)
	})
}
