package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	scalar "github.com/MarceloPetrucio/go-scalar-api-reference"
	"github.com/alitto/pond/v2"
	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
	"github.com/go-playground/validator/v10"
	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/access"
	straitcache "strait/internal/cache"
	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/health"
	"strait/internal/httputil"
	"strait/internal/pubsub"
	"strait/internal/queue"
	"strait/internal/ratelimit"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/schemas"
)

// APIStore is the subset of store operations needed by the API handlers.
// Composed of smaller, focused interfaces for each domain.
// ProjectContextSetter changes which rows row level security shows the current
// transaction: one project's, or, for a caller allowed over several, every
// project's.
type ProjectContextSetter interface {
	SetProjectContext(ctx context.Context, projectID string) error
	EnterPlatformScope(ctx context.Context) error
}

//go:generate moq -stub -out mock_apistore_test.go -pkg api . APIStore
type APIStore interface {
	activeRunMutationStore
	JobStore
	RunStore
	WorkflowStore
	DeploymentStore
	EventTriggerStore
	AuthStore
	RBACStore
	LogDrainStore
	EventSourceStore
	ProjectStore
	NotificationChannelStore
	WorkerStore
}

// WorkerStore handles worker read operations needed by the API.
type WorkerStore interface {
	GetWorkerScoped(ctx context.Context, scope store.TenantScope, workerID string) (*domain.Worker, error)
	ListWorkersScoped(ctx context.Context, scope store.TenantScope, queueName string, limit, offset int) ([]domain.Worker, error)
	ListWorkerTasksByWorkerScoped(ctx context.Context, scope store.TenantScope, workerID string, status domain.WorkerTaskStatus, limit, offset int) ([]domain.WorkerTask, error)
}

// ProjectStore handles project CRUD operations.
type ProjectStore interface {
	ProvisionProject(ctx context.Context, project *domain.Project, admit func(ctx context.Context) error) (bool, error)
	SetProjectSuspended(ctx context.Context, scope store.ProjectScope, suspended bool) (*domain.Project, error)
	GetProjectState(ctx context.Context, scope store.ProjectScope) (store.ProjectState, error)
	GetProjectSettings(ctx context.Context, scope store.ProjectScope) (domain.ProjectSettings, error)
	UpdateProjectSettings(ctx context.Context, scope store.ProjectScope, patch domain.ProjectSettingsPatch) error
	AddOrgMember(ctx context.Context, org store.OrgScope, userID string, role domain.OrgRole) error
	GetOrgMembership(ctx context.Context, scope store.ProjectScope, userID string) (domain.OrgMembership, error)
	RemoveOrgMember(ctx context.Context, org store.OrgScope, userID string) error
	SyncOrgMembers(ctx context.Context, org store.OrgScope, members []domain.OrgMember) ([]string, error)
	GetProject(ctx context.Context, scope store.ProjectScope) (*domain.Project, error)
	ListProjectsByOrg(ctx context.Context, org store.OrgScope) ([]domain.Project, error)
	ResolveOrgScope(ctx context.Context, orgID string) (store.OrgScope, error)
	DeleteProject(ctx context.Context, scope store.ProjectScope) error
}

// JobStore handles job CRUD, groups, environments, secrets, and dependencies.
type JobStore interface {
	CreateJob(ctx context.Context, job *domain.Job) error
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetJobScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.Job, error)
	GetJobBySlug(ctx context.Context, scope store.TenantScope, slug string) (*domain.Job, error)
	ListJobs(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
	UpdateJob(ctx context.Context, scope store.TenantScope, job *domain.Job) error
	DeleteJob(ctx context.Context, scope store.TenantScope, id string) error
	BatchUpdateJobsEnabled(ctx context.Context, scope store.TenantScope, ids []string, enabled bool) (int64, error)
	ListJobsByTag(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
	ListJobVersionsByJob(ctx context.Context, scope store.TenantScope, jobID string, limit int, cursor *domain.PageCursor) ([]domain.JobVersion, error)
	GetJobVersionByVersionID(ctx context.Context, scope store.TenantScope, jobID, versionID string) (*domain.JobVersion, error)
	GetJobHealthStatsScoped(ctx context.Context, scope store.ProjectScope, jobID string, since time.Time) (*store.JobHealthStats, error)
	CreateJobGroup(ctx context.Context, scope store.ProjectScope, group *domain.JobGroup) error
	GetJobGroup(ctx context.Context, scope store.ProjectScope, id string) (*domain.JobGroup, error)
	ListJobGroups(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.JobGroup, error)
	UpdateJobGroup(ctx context.Context, scope store.ProjectScope, group *domain.JobGroup) error
	DeleteJobGroup(ctx context.Context, scope store.ProjectScope, id string) error
	ListJobsByGroup(ctx context.Context, scope store.ProjectScope, groupID string, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
	PauseJobsByGroup(ctx context.Context, scope store.ProjectScope, groupID string) error
	ResumeJobsByGroup(ctx context.Context, scope store.ProjectScope, groupID string) error
	GetJobGroupStats(ctx context.Context, scope store.ProjectScope, groupID string) (*store.JobGroupStats, error)
	CreateEnvironment(ctx context.Context, scope store.ProjectScope, env *domain.Environment) error
	GetEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
	ListEnvironments(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Environment, error)
	UpdateEnvironment(ctx context.Context, scope store.TenantScope, env *domain.Environment) error
	DeleteEnvironment(ctx context.Context, scope store.TenantScope, id string) error
	GetResolvedEnvironmentVariables(ctx context.Context, scope store.TenantScope, id string) (map[string]string, error)
	ListResolvedEnvironmentVariableNames(ctx context.Context, scope store.TenantScope, id string) ([]string, error)
	ArchiveEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
	UnarchiveEnvironment(ctx context.Context, scope store.TenantScope, id string) (*domain.Environment, error)
	CreateJobSecret(ctx context.Context, scope store.TenantScope, secret *domain.JobSecret) error
	ListJobSecrets(ctx context.Context, scope store.TenantScope, jobID, environment string, limit int, cursor *domain.PageCursor) ([]domain.JobSecret, error)
	GetJobSecret(ctx context.Context, scope store.TenantScope, id string) (*domain.JobSecret, error)
	UpdateJobSecretValue(ctx context.Context, scope store.TenantScope, id string, value crypto.Secret) (*domain.JobSecret, error)
	DeleteJobSecret(ctx context.Context, scope store.TenantScope, id string) error
	ListJobSecretsByJob(ctx context.Context, scope store.ProjectScope, jobID, environment string) ([]domain.JobSecret, error)
	CreateJobDependency(ctx context.Context, dep *domain.JobDependency) error
	GetJobDependency(ctx context.Context, scope store.TenantScope, id string) (*domain.JobDependency, error)
	ListJobDependenciesScoped(ctx context.Context, scope store.ProjectScope, jobID string, limit int, cursor *domain.PageCursor) ([]domain.JobDependency, error)
	GetJobDependencyListVersionScoped(ctx context.Context, scope store.ProjectScope, jobID string) (int64, error)
	DeleteJobDependency(ctx context.Context, scope store.TenantScope, id string) error
	AreJobDependenciesSatisfied(ctx context.Context, run *domain.JobRun) (bool, error)
	GetProjectQuota(ctx context.Context, scope store.ProjectScope) (*store.ProjectQuota, error)
	UpdateProjectDefaultRegion(ctx context.Context, scope store.ProjectScope, defaultRegion string) error
	ListAPIKeysExpiringSoon(ctx context.Context, projectID string, withinDays int) ([]domain.APIKey, error)
	PauseJob(ctx context.Context, scope store.TenantScope, id, reason string) error
	ResumeJob(ctx context.Context, scope store.TenantScope, id string) error
	UpdateJobEndpoint(ctx context.Context, scope store.TenantScope, jobID, endpointURL, fallbackURL, signingSecret string) error
}

// RunStore keeps the existing API store contract while grouping run-related
// operations by workflow. The smaller embedded interfaces make handler
// dependencies easier to scan without changing the method set.
type RunStore interface {
	RunLifecycleStore
	RunEventStore
	RunWebhookStore
	RunAnalyticsStore
	RunIdempotencyStore
	RunBatchStore
	RunStateStore
	RunResourceStore
}

// RunLifecycleStore handles run lookup, creation, transitions, replay, and DLQ
// operations.
type RunLifecycleStore interface {
	GetRun(ctx context.Context, id string) (*domain.JobRun, error)
	GetRunScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.JobRun, error)
	GetRunStatus(ctx context.Context, id string) (domain.RunStateName, error)
	CreateRun(ctx context.Context, run *domain.JobRun) error
	GetRunByIdempotencyKey(ctx context.Context, jobID, idempotencyKey string) (*domain.JobRun, error)
	FindRecentRunByPayload(ctx context.Context, jobID string, payload json.RawMessage, since time.Time) (*domain.JobRun, error)
	CountRunsForJobSince(ctx context.Context, jobID string, since time.Time) (int, error)
	ListRunsByProjectScoped(ctx context.Context, scope store.TenantScope, filter store.RunListFilter) ([]domain.JobRun, error)
	ListDeadLetterRunsScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	ListDeadLetterRunsFilteredScoped(ctx context.Context, scope store.TenantScope, jobID *string, masked *bool, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	ListChildRunsScoped(ctx context.Context, scope store.TenantScope, parentRunID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	CountChildRunsForUpdate(ctx context.Context, scope store.ProjectScope, parentRunID string) (int, error)
	GetRunEnvironmentID(ctx context.Context, scope store.ProjectScope, runID string) (string, error)
	AwaitRunChild(ctx context.Context, runID string) error
	ListRunLineageScoped(ctx context.Context, scope store.TenantScope, runID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	ListDeadLetterRunIDs(ctx context.Context, scope store.TenantScope, limit int) ([]string, error)
	ReplayDeadLetter(ctx context.Context, scope store.TenantScope, runID string, audit *domain.AuditEvent, enqueue func(context.Context, store.DBTX) error) error
	LockDeadLetterRuns(ctx context.Context, scope store.ProjectScope, runIDs []string) error
	UpdateRunStatusScoped(ctx context.Context, scope store.TenantScope, id string, from, to domain.RunStateName, fields map[string]any) error
	UpdateRunDebugMode(ctx context.Context, scope store.TenantScope, runID string, debugMode bool) error
	UnmaskDLQRun(ctx context.Context, scope store.TenantScope, runID string) error
	PurgeDLQRun(ctx context.Context, scope store.TenantScope, runID string) error
	GetDebugBundle(ctx context.Context, runID string) (*domain.DebugBundle, error)
	RescheduleRun(ctx context.Context, scope store.TenantScope, runID string, scheduledAt time.Time, payload json.RawMessage) error
	GetRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.JobRun, error)
	GetRunsByIDsScoped(ctx context.Context, scope store.TenantScope, ids []string) (map[string]*domain.JobRun, error)
	BulkCancelRunsScoped(ctx context.Context, scope store.TenantScope, ids []string, finishedAt time.Time, reason string) ([]store.BulkCancelResult, error)
	CancelChildRunsByParentIDsScoped(ctx context.Context, scope store.ProjectScope, parentIDs []string, finishedAt time.Time, reason string) (int64, error)
	ResetRunIdempotencyKey(ctx context.Context, scope store.TenantScope, runID string) error
}

// RunEventStore handles event, checkpoint, and output data.
type RunEventStore interface {
	CreateRunCheckpoint(ctx context.Context, checkpoint *domain.RunCheckpoint) error
	ListRunCheckpoints(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunCheckpoint, error)
	ListRunOutputs(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunOutput, error)
	ListEvents(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunEvent, error)
	ListEventsByRunFiltered(ctx context.Context, runID string, level, eventType string, limit int, cursor *domain.PageCursor) ([]domain.RunEvent, error)
}

// RunWebhookStore handles webhook subscriptions and delivery retries.
type RunWebhookStore interface {
	ListWebhookDeliveriesScoped(ctx context.Context, scope store.TenantScope, status string, limit int, cursor *domain.PageCursor) ([]domain.WebhookDelivery, error)
	GetWebhookDeliveryScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.WebhookDelivery, error)
	RetryWebhookDeliveryScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.WebhookDelivery, error)
	UpdateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
	CreateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
	ReplayWebhookDeliveryScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.WebhookDelivery, error)
	CreateWebhookSubscription(ctx context.Context, sub *domain.WebhookSubscription) error
	ListWebhookSubscriptions(ctx context.Context, projectID string) ([]domain.WebhookSubscription, error)
	GetWebhookSubscription(ctx context.Context, id string) (*domain.WebhookSubscription, error)
	GetWebhookSubscriptionScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WebhookSubscription, error)
	DeleteWebhookSubscription(ctx context.Context, scope store.ProjectScope, id string) error
	RotateWebhookSecret(ctx context.Context, scope store.ProjectScope, id, newSecret string, graceExpiresAt time.Time) error
	GetWebhookSubscriptionSecrets(ctx context.Context, subscriptionID string) (string, string, *time.Time, error)
}

// RunAnalyticsStore handles run, queue, cost, and approval analytics.
type RunAnalyticsStore interface {
	SumRunCostMicrousd(ctx context.Context, runID string) (int64, error)
	SumProjectDailyCostMicrousd(ctx context.Context, projectID string, timezone string) (int64, error)
	GetProjectQuota(ctx context.Context, scope store.ProjectScope) (*store.ProjectQuota, error)
	CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error)
	CountProjectActiveRuns(ctx context.Context, projectID string) (int, error)
	QueueStats(ctx context.Context) (*store.QueueStats, error)
	GetQueueStatsScoped(ctx context.Context, scope store.TenantScope) (*store.QueueStats, error)
	GetPerformanceAnalyticsScoped(ctx context.Context, scope store.ProjectScope, periodHours int) (*store.PerformanceAnalytics, error)
	GetCostAnalyticsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.CostAnalytics, error)
	GetCostTrendsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) ([]store.CostTrendPoint, error)
	GetTopCostsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, limit int) ([]store.TopCostItem, error)
	GetApprovalStatsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.ApprovalStats, error)
	GetCostOutliersScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, threshold float64) ([]store.CostOutlier, error)
	AggregateCostStatsHourly(ctx context.Context, hour time.Time) error
}

// RunIdempotencyStore handles general-purpose idempotency keys that are not
// tied to a specific run row.
type RunIdempotencyStore interface {
	TryAcquireIdempotencyKey(ctx context.Context, scope store.ProjectScope, key, requestHash string, ttl time.Duration) (string, int, http.Header, []byte, error)
	CompleteIdempotencyKey(ctx context.Context, scope store.ProjectScope, key string, responseStatus int, responseHeaders http.Header, responseBody []byte) error
	DeleteIdempotencyKey(ctx context.Context, scope store.ProjectScope, key string) (int64, error)
}

// RunBatchStore handles batch operations, debouncing, and bulk cancellation.
type RunBatchStore interface {
	CreateBatchOperation(ctx context.Context, op *domain.BatchOperation) error
	FinalizeBatchOperation(ctx context.Context, scope store.ProjectScope, batchID string, createdCount int) error
	GetBatchOperation(ctx context.Context, scope store.TenantScope, batchID string) (*domain.BatchOperation, error)
	ListBatchOperations(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.BatchOperation, error)
	BulkCancelByFilterScoped(ctx context.Context, scope store.TenantScope, f store.BulkCancelFilter, now time.Time, reason string) ([]string, error)
	UpsertDebouncePending(ctx context.Context, d *domain.DebouncePending) error
	InsertBatchBufferItem(ctx context.Context, item *domain.BatchBufferItem) error
	CountBatchBufferItems(ctx context.Context, jobID, batchKey string) (int, error)
	DrainBatchBuffer(ctx context.Context, jobID, batchKey string, limit int) ([]domain.BatchBufferItem, error)
}

// RunStateStore handles SDK run state documents.
type RunStateStore interface {
	ListRunStateScoped(ctx context.Context, scope store.ProjectScope, runID string) ([]domain.RunState, error)
}

// RunResourceStore handles resource snapshots, iterations, and counters.
type RunResourceStore interface {
	ListRunResourceSnapshots(ctx context.Context, runID string, from, to *time.Time, limit int) ([]domain.RunResourceSnapshot, error)
	CountRunIterations(ctx context.Context, runID string) (int, error)
	CreateRunIteration(ctx context.Context, iter *domain.RunIteration) error
}

type LogDrainStore interface {
	CreateLogDrain(ctx context.Context, drain *domain.LogDrain) error
	GetLogDrainScoped(ctx context.Context, scope store.ProjectScope, drainID string) (*domain.LogDrain, error)
	ListLogDrainsScoped(ctx context.Context, scope store.ProjectScope) ([]domain.LogDrain, error)
	UpdateLogDrain(ctx context.Context, drainID, projectID string, patch map[string]any) error
	DeleteLogDrain(ctx context.Context, drainID, projectID string) error
}

// EventSourceStore handles event source and subscription operations.
type EventSourceStore interface {
	CreateEventSource(ctx context.Context, src *domain.EventSource) error
	GetEventSourceScoped(ctx context.Context, scope store.ProjectScope, sourceID string) (*domain.EventSource, error)
	GetEventSourceByNameScoped(ctx context.Context, scope store.ProjectScope, name string) (*domain.EventSource, error)
	ListEventSourcesScoped(ctx context.Context, scope store.ProjectScope) ([]domain.EventSource, error)
	UpdateEventSource(ctx context.Context, sourceID, projectID string, patch map[string]any) error
	DeleteEventSource(ctx context.Context, sourceID, projectID string) error
	CreateEventSubscription(ctx context.Context, sub *domain.EventSubscription) error
	GetEventSubscription(ctx context.Context, scope store.TenantScope, subID string) (*domain.EventSubscription, error)
	ListEventSubscriptionsBySource(ctx context.Context, scope store.TenantScope, sourceID string) ([]domain.EventSubscription, error)
	DeleteEventSubscription(ctx context.Context, scope store.TenantScope, subID string) error
	AcceptEvent(ctx context.Context, scope store.ProjectScope, event *domain.InboundEvent, window time.Duration) (bool, error)
	SetEventOutcomes(ctx context.Context, scope store.ProjectScope, eventID string, outcomes []domain.InboundEventOutcome) error
}

// WorkflowStore handles workflows, steps, runs, and approvals.
type WorkflowStore interface {
	CreateWorkflow(ctx context.Context, w *domain.Workflow) error
	GetWorkflow(ctx context.Context, id string) (*domain.Workflow, error)
	GetWorkflowScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.Workflow, error)
	GetWorkflowBySlug(ctx context.Context, projectID, slug string) (*domain.Workflow, error)
	ListWorkflowsScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Workflow, error)
	ListWorkflowsByTagScoped(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.Workflow, error)
	UpdateWorkflow(ctx context.Context, w *domain.Workflow) error
	DeleteWorkflow(ctx context.Context, id string) error
	CreateWorkflowVersionSnapshot(ctx context.Context, workflowID string, version int) error
	CreateWorkflowStep(ctx context.Context, step *domain.WorkflowStep) error
	ListStepsByWorkflowScoped(ctx context.Context, scope store.ProjectScope, workflowID string) ([]domain.WorkflowStep, error)
	ListStepsByWorkflowVersionScoped(ctx context.Context, scope store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error)
	DeleteStepsByWorkflow(ctx context.Context, workflowID string) error
	GetWorkflowRun(ctx context.Context, id string) (*domain.WorkflowRun, error)
	GetWorkflowRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WorkflowRun, error)
	ListWorkflowRunsScoped(ctx context.Context, scope store.TenantScope, workflowID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error)
	ListWorkflowRunsByProjectScoped(ctx context.Context, scope store.TenantScope, status *domain.WorkflowRunStatus, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error)
	ListWorkflowRunsByTagScoped(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowRun, error)
	ListStepRunsByWorkflowRunScoped(ctx context.Context, scope store.TenantScope, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error)
	CreateWorkflowRunLabels(ctx context.Context, workflowRunID string, labels map[string]string) error
	ListWorkflowRunLabels(ctx context.Context, workflowRunID string) (map[string]string, error)
	UpdateWorkflowRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error
	UpdateStepRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, status domain.StepRunStatus, fields map[string]any) error
	GetStepRunByWorkflowRunAndRefScoped(ctx context.Context, scope store.ProjectScope, workflowRunID, stepRef string) (*domain.WorkflowStepRun, error)
	ListWorkflowStepDecisions(
		ctx context.Context,
		workflowRunID, stepRef, decisionType string,
		limit int,
		cursor *domain.PageCursor,
	) ([]domain.WorkflowStepDecision, error)
	GetWorkflowStepApprovalByStepRunID(ctx context.Context, stepRunID string) (*domain.WorkflowStepApproval, error)
	UpdateWorkflowStepApproval(ctx context.Context, id string, status string, approvedBy string, approvedAt *time.Time, errMsg string) error
	ListWorkflowVersionsScoped(ctx context.Context, scope store.ProjectScope, workflowID string, limit int) ([]domain.WorkflowVersion, error)
	GetWorkflowVersionByVersionIDScoped(ctx context.Context, scope store.ProjectScope, workflowID, versionID string) (*domain.WorkflowVersion, error)
	UpsertWorkflowPolicy(ctx context.Context, p *domain.WorkflowPolicy) error
	GetWorkflowPolicyByProjectScoped(ctx context.Context, scope store.ProjectScope) (*domain.WorkflowPolicy, error)
	CancelNonTerminalStepRunsScoped(ctx context.Context, scope store.ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
	CancelJobRunsByWorkflowRunScoped(ctx context.Context, scope store.ProjectScope, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
	LockWorkflowRunLimits(ctx context.Context, scope store.ProjectScope, workflowIDs []string) error
	MarkJobRunsPausedByWorkflowRun(ctx context.Context, workflowRunID string) (int64, error)
	RequeuePausedJobRuns(ctx context.Context, workflowRunID string) (int64, error)
	CountActiveWorkflowRunsByVersion(ctx context.Context, workflowID, versionID string) (int, error)
	CountRunningWorkflowRuns(ctx context.Context, workflowID string) (int, error)
	ListActiveWorkflowVersionsScoped(ctx context.Context, scope store.ProjectScope, workflowID string) ([]store.ActiveVersion, error)

	// Workflow events that used up their retries.
	ListWorkflowDeadLetters(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.WorkflowDeadLetter, error)
	ReplayWorkflowDeadLetter(ctx context.Context, scope store.ProjectScope, id string) (*domain.WorkflowDeadLetter, error)

	// Canary deployments.
	CreateCanaryDeployment(ctx context.Context, canary *domain.CanaryDeployment) error
	GetActiveCanaryDeployment(ctx context.Context, scope store.ProjectScope, workflowID string) (*domain.CanaryDeployment, error)
	GetLatestWorkflowCanary(ctx context.Context, scope store.ProjectScope, workflowID string) (*domain.CanaryDeployment, error)
	UpdateCanaryDeploymentTraffic(ctx context.Context, scope store.ProjectScope, workflowID string, trafficPct int) error
	CompleteCanaryDeployment(ctx context.Context, scope store.ProjectScope, workflowID, status string) error
}

// DeploymentStore handles deployment version lifecycle operations.
type DeploymentStore interface {
	CreateDeploymentVersion(ctx context.Context, deployment *domain.DeploymentVersion) error
	GetDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID string) (*domain.DeploymentVersion, error)
	ListDeploymentVersionsScoped(ctx context.Context, scope store.TenantScope, environment string, limit int, cursor *domain.PageCursor) ([]domain.DeploymentVersion, error)
	FinalizeDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID, updatedBy string) (*domain.DeploymentVersion, error)
	PromoteDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error)
	RollbackDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error)
}

// EventTriggerStore handles event trigger operations.
type EventTriggerStore interface {
	CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error
	GetEventTriggerByEventKey(ctx context.Context, eventKey string) (*domain.EventTrigger, error)
	GetEventTriggerByEventKeyForProject(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error)
	UpdateEventTriggerStatus(ctx context.Context, id string, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error
	UpdateEventTriggerStatusFromScoped(
		ctx context.Context,
		scope store.TenantScope,
		id string,
		from string,
		status string,
		responsePayload json.RawMessage,
		receivedAt *time.Time,
		errMsg string,
	) error
	ListEventTriggersByProjectScoped(
		ctx context.Context,
		scope store.TenantScope,
		status, workflowRunID, sourceType string,
		limit int,
		cursor *domain.PageCursor,
	) ([]domain.EventTrigger, error)
	ListEventTriggersByKeyPrefixScoped(ctx context.Context, scope store.ProjectScope, prefix string) ([]domain.EventTrigger, error)
	CancelEventTriggersByWorkflowRunScoped(ctx context.Context, scope store.TenantScope, workflowRunID string) (int64, error)
	ReceiveEventAndCompleteStep(ctx context.Context, scope store.TenantScope, triggerID string, payload json.RawMessage, receivedAt time.Time, stepRunID string) error
	ReceiveEventAndRequeueRun(ctx context.Context, scope store.TenantScope, triggerID string, payload json.RawMessage, receivedAt time.Time, jobRunID string) error
	SetEventTriggerSentBy(ctx context.Context, scope store.TenantScope, id, sentBy string) error
	GetEventTriggerStatsScoped(ctx context.Context, scope store.TenantScope) (*store.EventTriggerStats, error)
	BatchReceiveEventTriggers(ctx context.Context, scope store.TenantScope, triggerIDs []string, payload json.RawMessage, receivedAt time.Time, sentBy string) ([]string, error)
	DeleteEventTriggersFinishedBeforeForProject(ctx context.Context, scope store.TenantScope, before time.Time, limit int) (int64, error)
	CountEventTriggersFinishedBeforeForProject(ctx context.Context, scope store.TenantScope, before time.Time) (int64, error)
	CountActiveEventTriggersByProject(ctx context.Context, projectID string) (int, error)
}

// AuthStore handles API keys and authentication.
type AuthStore interface {
	CreateAPIKey(ctx context.Context, key *domain.APIKey) error
	ListAPIKeysByProjectScoped(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.APIKey, error)
	ListAPIKeysByOrg(ctx context.Context, orgID string, limit int, cursor *domain.PageCursor) ([]domain.APIKey, error)
	RevokeAPIKey(ctx context.Context, scope store.ProjectScope, id string) error
	GetAPIKeyByHash(ctx context.Context, keyHash string) (*domain.APIKey, error)
	GetAPIKeyByID(ctx context.Context, scope store.ProjectScope, id string) (*domain.APIKey, error)
	MarkAPIKeyRotated(ctx context.Context, oldKeyID, newKeyID string, graceExpiresAt time.Time) error
	CreateRotatedAPIKeyScoped(ctx context.Context, scope store.ProjectScope, oldKeyID string, newKey *domain.APIKey, graceExpiresAt time.Time) error
	TouchAPIKeyLastUsed(ctx context.Context, id string) error
	CreateOIDCClaimMapping(ctx context.Context, scope store.ProjectScope, mapping *domain.OIDCClaimMapping) error
	ListOIDCClaimMappings(ctx context.Context, scope store.ProjectScope) ([]domain.OIDCClaimMapping, error)
	DeleteOIDCClaimMapping(ctx context.Context, scope store.ProjectScope, id string) error
	HasOrgMembershipRecord(ctx context.Context, scope store.ProjectScope, userID string) (bool, error)
	GetOrgRole(ctx context.Context, org store.OrgScope, userID string) (domain.OrgRole, error)
	IsSessionRevoked(ctx context.Context, sessionID string) (bool, error)
	RevokeSessions(ctx context.Context, sessionIDs []string, until time.Time) error
	ListRunsByOrg(ctx context.Context, org store.OrgScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	ListJobsByOrg(ctx context.Context, org store.OrgScope, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
	CountCronJobsByOrg(ctx context.Context, orgID string) (int, error)
	CountEnvironmentsByProject(ctx context.Context, projectID string) (int, error)
	CountEnvironmentsByOrg(ctx context.Context, orgID string) (int, error)
	CountWebhookSubscriptionsByProject(ctx context.Context, projectID string) (int, error)
	CountWebhookSubscriptionsByOrg(ctx context.Context, orgID string) (int, error)
	CountLogDrainsByOrg(ctx context.Context, orgID string) (int, error)
	CountNotificationChannelsByProject(ctx context.Context, projectID string) (int, error)
	CreateDeviceCode(ctx context.Context, deviceCode, userCode, projectID string, scopes []string, expiresAt time.Time) error
	GetDeviceCodeByDeviceCode(ctx context.Context, deviceCode string) (*store.DeviceCodeRow, error)
	GetDeviceCodeByUserCode(ctx context.Context, userCode string) (*store.DeviceCodeRow, error)
	ApproveDeviceCode(ctx context.Context, deviceCode, apiKeyID, rawAPIKey, projectID string, scopes []string) error
	ApproveDeviceCodeByUserCode(ctx context.Context, userCode, apiKeyID, rawAPIKey, projectID string, scopes []string) error
	ExchangeDeviceCode(ctx context.Context, deviceCode string) (string, error)
	CleanupExpiredDeviceCodes(ctx context.Context) (int64, error)
}

// RBACStore handles role-based access control.
type RBACStore interface {
	GetUserPermissionsScoped(ctx context.Context, scope store.ProjectScope, userID string) ([]string, error)
	UserHasProjectAccess(ctx context.Context, userID, projectID string) (bool, error)
	CreateProjectRole(ctx context.Context, role *domain.ProjectRole) error
	GetProjectRole(ctx context.Context, scope store.ProjectScope, id string) (*domain.ProjectRole, error)
	UpdateProjectRole(ctx context.Context, scope store.ProjectScope, role *domain.ProjectRole) error
	ListProjectRolesScoped(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.ProjectRole, error)
	DeleteProjectRole(ctx context.Context, scope store.ProjectScope, id string) error
	AssignMemberRole(ctx context.Context, m *domain.ProjectMemberRole) error
	GetMemberRoleScoped(ctx context.Context, scope store.ProjectScope, userID string) (*domain.ProjectMemberRole, error)
	RemoveMemberRole(ctx context.Context, projectID, userID string) error
	ListProjectMembersScoped(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.ProjectMemberRole, error)
	ListMemberUserIDsByRolesScoped(ctx context.Context, scope store.ProjectScope, roleIDs []string) ([]string, error)
	SeedProjectSystemRoles(ctx context.Context, projectID string) error
	CreateResourcePolicy(ctx context.Context, p *domain.ResourcePolicy) error
	GetResourcePoliciesScoped(ctx context.Context, scope store.ProjectScope, resourceType, resourceID, userID string) ([]string, error)
	DeleteResourcePolicy(ctx context.Context, projectID, id string) (deletedProjectID, userID string, err error)
	ListResourcePoliciesScoped(ctx context.Context, scope store.ProjectScope, resourceType, resourceID string, limit int, cursor *domain.PageCursor) ([]domain.ResourcePolicy, error)
	CreateTagPolicy(ctx context.Context, p *domain.TagPolicy) error
	ListTagPoliciesScoped(ctx context.Context, scope store.ProjectScope, resourceType, userID string, limit int, cursor *domain.PageCursor) ([]domain.TagPolicy, error)
	DeleteTagPolicy(ctx context.Context, projectID, id string) (deletedProjectID, userID string, err error)
	GetTagPolicyActionsScoped(ctx context.Context, scope store.ProjectScope, resourceType, userID string, tags map[string]string) ([]string, error)
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
	CreateAuditEventDeadletter(ctx context.Context, ev *domain.AuditEvent, lastErr string, retryCount int) error
	CountAuditEventsDeadletter(ctx context.Context) (int64, error)
	ListAuditEventsDeadletterByProject(ctx context.Context, projectID string, limit int, cursor string) ([]domain.AuditEvent, []string, []string, error)
	GetAuditEventDeadletter(ctx context.Context, id, projectID string) (*domain.AuditEvent, error)
	DeleteAuditEventDeadletter(ctx context.Context, id, projectID string) error
	MarkAuditDeadletterReclaimed(ctx context.Context, dlqID, newEventID string) error
	ListAuditEventsScoped(
		ctx context.Context,
		scope store.ProjectScope,
		actorID, resourceType, resourceID string,
		limit int,
		cursor *domain.PageCursor, from, to *time.Time,
		ascending bool,
	) ([]domain.AuditEvent, error)
	GetAuditEventScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.AuditEvent, error)
	StreamAuditEvents(ctx context.Context, projectID string, filter store.AuditStreamFilter, fn func(*domain.AuditEvent) error) error
	GetRecordHead(ctx context.Context, scope store.ProjectScope) (store.RecordHead, error)
	VerifyAuditChain(ctx context.Context, projectID string) (*domain.AuditChainVerification, error)
	VerifyAuditChainIncremental(ctx context.Context, projectID string) (*domain.AuditChainVerification, error)
	GetAuditExportRowCap(ctx context.Context, projectID string) (int64, error)
	SetAuditExportRowCap(ctx context.Context, projectID string, rowCap int64) error
	RotateAuditSigningKey(ctx context.Context, projectID, actorID string) (int, error)

	// Data export streaming.
	StreamJobsScoped(ctx context.Context, scope store.TenantScope, fn func(*domain.Job) error) error
	StreamRunsScoped(ctx context.Context, scope store.TenantScope, from, to time.Time, fn func(*domain.JobRun) error) error
	StreamWorkflowsScoped(ctx context.Context, scope store.TenantScope, fn func(*domain.Workflow) error) error
}

// NotificationChannelStore handles notification channel and delivery operations.
type NotificationChannelStore interface {
	CreateNotificationChannel(ctx context.Context, ch *domain.NotificationChannel) error
	GetNotificationChannelScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.NotificationChannel, error)
	ListNotificationChannelsScoped(ctx context.Context, scope store.TenantScope) ([]domain.NotificationChannel, error)
	UpdateNotificationChannelScoped(ctx context.Context, scope store.TenantScope, ch *domain.NotificationChannel) error
	DeleteNotificationChannelScoped(ctx context.Context, scope store.TenantScope, id string) error
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
	ListNotificationDeliveriesScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.NotificationDelivery, error)
}

// ActorSyncer lazily persists actor profile information from request headers.
type ActorSyncer interface {
	UpsertKnownActor(ctx context.Context, id, email, name string) error
}

// WorkflowCallback is called after a run reaches a terminal state via SDK or cancel.
type WorkflowCallback interface {
	OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error
	OnEventReceived(ctx context.Context, trigger *domain.EventTrigger) error
	OnStepFailed(ctx context.Context, workflowRunID string, stepRunID string)
	ApproveStep(ctx context.Context, workflowRunID, stepRef, approver string) error
	ResumeWorkflowRun(ctx context.Context, workflowRunID string) error
	EndRuns(ctx context.Context, scope store.ProjectScope, ids []string, end domain.WorkflowRunEnd) ([]string, error)
	ReopenSteps(ctx context.Context, workflowRunID string, stepRefs []string) (int, error)
	SkipStep(ctx context.Context, workflowRunID, stepRef, reason, actor string) error
	ForceCompleteStep(ctx context.Context, workflowRunID, stepRef string, result json.RawMessage) error
}

type WorkflowTrigger interface {
	TriggerWorkflow(
		ctx context.Context,
		workflowID, projectID string,
		payload json.RawMessage,
		triggeredBy string,
		stepOverrides []domain.StepOverride,
		extraTags map[string]string,
	) (*domain.WorkflowRun, error)
	RetryWorkflowRun(ctx context.Context, originalRunID string) (*domain.WorkflowRun, error)
}

const (
	defaultPageLimit = 50
	maxPageLimit     = 100
)

// ErrorResponse is the canonical error envelope returned by every API
// endpoint. The OpenAPI spec is generated from this exact shape -- see
// huma_error.go for the Huma override that wires it in.
type ErrorResponse struct {
	Error     *APIError `json:"error" doc:"Structured error payload"`
	RequestID string    `json:"request_id,omitempty" doc:"Server-assigned request identifier; useful for support and log correlation"`
}

// APIError describes a single error with a machine-readable code, a
// human-readable message, and optional supplemental detail strings.
type APIError struct {
	Code string `json:"code" enum:"bad_request,authentication_required,forbidden,not_found,conflict,invalid_run_state,validation_failed,rate_limited,limit_exceeded,enqueue_throttled,internal_error,service_unavailable,service_degraded,method_not_allowed,gateway_timeout" doc:"Canonical Strait error code"`

	Message string   `json:"message" doc:"Human-readable error message"`
	Details []string `json:"details,omitempty" doc:"Optional supplemental error details (e.g. per-field validation messages)"`

	// The fields below are set only on a limit_exceeded error.
	Kind    string     `json:"kind,omitempty" doc:"The limit that was reached, such as runs_per_month or jobs"`
	Limit   *int64     `json:"limit,omitempty" doc:"The configured limit"`
	Current *int64     `json:"current,omitempty" doc:"The amount used when the call was refused"`
	ResetAt *time.Time `json:"reset_at,omitempty" doc:"When the limit window resets. Absent for a counted resource, which has no period"`

	// The fields below are set only on an invalid_run_state error.
	State     string `json:"state,omitempty" doc:"The state the run is in"`
	Operation string `json:"operation,omitempty" doc:"The operation the run's state refuses"`
}

// Canonical error codes. Each maps 1:1 to a default HTTP status via
// defaultErrorCode -- see also the OpenAPI enum on APIError.Code.
const (
	ErrorCodeBadRequest             = "bad_request"
	ErrorCodeAuthenticationRequired = "authentication_required"
	ErrorCodeForbidden              = "forbidden"
	ErrorCodeNotFound               = "not_found"
	ErrorCodeConflict               = "conflict"
	ErrorCodeInvalidRunState        = "invalid_run_state"
	ErrorCodeValidationFailed       = "validation_failed"
	ErrorCodeRateLimited            = "rate_limited"
	ErrorCodeLimitExceeded          = "limit_exceeded"
	ErrorCodeEnqueueThrottled       = "enqueue_throttled"
	ErrorCodeInternalError          = "internal_error"
	ErrorCodeServiceUnavailable     = "service_unavailable"
	ErrorCodeServiceDegraded        = "service_degraded"
	ErrorCodeMethodNotAllowed       = "method_not_allowed"
	ErrorCodeGatewayTimeout         = "gateway_timeout"
)

// AnalyticsStore is the subset of analytics query methods that can be backed
// by either Postgres (store.Queries) or ClickHouse (clickhouse.AnalyticsStore).
//
//go:generate moq -stub -out mock_analyticsstore_test.go -pkg api . AnalyticsStore
type AnalyticsStore interface {
	GetPerformanceAnalyticsScoped(ctx context.Context, scope store.ProjectScope, periodHours int) (*store.PerformanceAnalytics, error)
	GetCostAnalyticsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.CostAnalytics, error)
	GetCostTrendsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) ([]store.CostTrendPoint, error)
	GetTopCostsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, limit int) ([]store.TopCostItem, error)
	GetCostOutliersScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, threshold float64) ([]store.CostOutlier, error)
	GetApprovalStatsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.ApprovalStats, error)

	// Run analytics
	GetRunTimeline(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.RunTimelineBucket, error)
	GetRunDurationDistribution(ctx context.Context, projectID string, from, to time.Time) ([]store.RunDurationBucket, error)
	GetRunFailureReasons(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.RunFailureReason, error)
	GetRunSummary(ctx context.Context, projectID string, from, to time.Time) (*store.RunSummary, error)
	GetRunsByTrigger(ctx context.Context, projectID string, from, to time.Time) ([]store.RunsByTrigger, error)

	// Job analytics
	GetJobHistory(ctx context.Context, projectID, jobID string, from, to time.Time, bucket string) ([]store.JobHistoryBucket, error)
	GetJobComparison(ctx context.Context, projectID string, jobIDs []string, from, to time.Time) ([]store.JobComparison, error)
	GetJobReliability(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.JobReliability, error)
	GetRunsByVersion(ctx context.Context, projectID, jobID string, from, to time.Time) ([]store.RunsByVersion, error)
	GetJobCostRanking(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.JobCostRanking, error)
	GetTopFailingJobs(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopFailingJob, error)

	// Tag analytics
	GetTagSummary(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TagSummary, error)
	GetTopFailingTags(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopFailingTag, error)
	GetTagCost(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TagCost, error)

	// Workflow analytics
	GetWorkflowStepDurations(ctx context.Context, projectID, workflowID string, from, to time.Time) ([]store.StepDuration, error)
	GetWorkflowCompletionRates(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.WorkflowCompletionBucket, error)
	GetWorkflowSummary(ctx context.Context, projectID string, from, to time.Time) (*store.WorkflowSummary, error)

	// Webhook analytics
	GetWebhookDeliveryStats(ctx context.Context, projectID string, from, to time.Time) ([]store.WebhookEndpointStats, error)
	GetWebhookEndpointHealth(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.WebhookHealthBucket, error)
	GetTopFailingWebhooks(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopFailingEndpoint, error)

	// Event analytics
	GetEventVolume(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.EventVolumeBucket, error)
	GetEventLatency(ctx context.Context, projectID string, from, to time.Time) (*store.EventLatencyStats, error)

	// Cost analytics (new)
	GetCostForecast(ctx context.Context, projectID string, from, to time.Time) (*store.CostForecast, error)
	GetCostByTrigger(ctx context.Context, projectID string, from, to time.Time) ([]store.CostByTrigger, error)
}

type Server struct {
	router           chi.Router
	store            APIStore
	outboxAdminStore outboxAdminStore
	analyticsStore   AnalyticsStore
	queue            queue.Queue
	// enqueueAdmitter takes a project's enqueue token before the request
	// transaction begins. Nil when the queue has no token bucket.
	enqueueAdmitter enqueueAdmitter
	// leasePreparer tops a project's rate limit lease up before a workflow trigger begins its
	// transaction. Nil when the queue has no token bucket.
	leasePreparer              leasePreparer
	enqueueAdmissions          metric.Int64Counter
	pubsub                     pubsub.Publisher
	config                     *config.Config
	metrics                    *telemetry.Metrics
	metricsHandler             http.Handler
	healthSampler              *health.Sampler
	streamsDone                chan struct{}
	endStreamsOnce             sync.Once
	workflowCallback           WorkflowCallback
	workflowEngine             WorkflowTrigger
	txPool                     store.TxBeginner
	actorSyncer                ActorSyncer
	actorSyncs                 store.Cooldown
	validate                   *validator.Validate
	maxRequestBodySize         int64
	poolStatter                PoolStatter
	analyticsDB                store.DBTX
	ignoredReadFailures        metric.Int64Counter
	poolBackpressure           *poolBackpressureSampler
	dbAdmission                *dbAdmissionGate
	permCache                  *permissionCache
	quotaCache                 *quotaCache
	apiKeyCache                *apiKeyCache
	apiJobCache                *apiJobCache
	jobDependencyCache         *jobDependencyCache
	projectStates              *projectStateCache
	cacheBus                   *straitcache.Bus
	workerJobBarrier           *straitcache.Tier[string, struct{}]
	runStatusReadModel         *straitcache.ReadModel[*domain.JobRun]
	workflowRunStatusReadModel *straitcache.ReadModel[*domain.WorkflowRun]
	oidcVerifier               *oidcVerifier
	sessions                   *access.SessionVerifier
	bgPool                     pond.Pool // bounded pool for fire-and-forget background tasks (API key touch, actor sync)
	runInTx                    func(ctx context.Context, fn func(s APIStore) error) error
	rateLimiter                *ratelimit.RedisRateLimiter
	authLimiter                *ratelimit.AuthLimiter
	encryptor                  Encryptor
	projectLimit               ProjectCreateLimit
	costService                CostService
	budgetService              BudgetService
	usageReader                UsageReader
	runAdmission               queue.RunAdmission
	resourceLimit              ResourceLimit
	retentionLimit             RetentionLimit
	anomalyService             AnomalyService
	priorityLimit              DispatchPriorityLimit
	chExporter                 *clickhouse.Exporter
	version                    string
	startedAt                  time.Time
	authClock                  func() time.Time
	cachedOpenAPISpec          []byte
	cachedOpenAPISpecGzip      []byte

	// trustedProxies is the parsed CIDR list of reverse proxies whose
	// X-Forwarded-For header is trusted for client IP attribution. Empty
	// means XFF is ignored entirely (fail-safe default).
	trustedProxies []net.IPNet

	// logDrainAllow lists the private destinations a log drain endpoint may
	// name (LOG_DRAIN_ALLOWED_PRIVATE_HOSTS). Nil refuses every one. It applies
	// to log drains only.
	logDrainAllow *httputil.PrivateAllowlist

	// profilingAllowedCIDRs is an optional allowlist for /debug/pprof.
	// Empty means any authenticated caller may access pprof.
	profilingAllowedCIDRs []net.IPNet

	// SSE connection limiters to prevent goroutine/connection exhaustion.
	sseGlobalConns  atomic.Int64
	sseProjectConns sync.Map // map[string]*atomic.Int64

	// The audit group committer for hot-path handlers (job trigger, bulk
	// trigger). A single goroutine reads from auditAsyncCh and appends what waits
	// there to the Record in batches, preserving HMAC chain ordering.
	//
	// drainCtx is a long-lived context that scopes every append the committer
	// issues. stopAuditAsyncDrain closes the channel, waits for the committer to
	// finish what is queued, then calls drainCancel to terminate any straggling
	// DB call still in flight, which bounds total shutdown time.
	auditAsyncCh       chan *domain.AuditEvent
	auditAsyncDone     chan struct{}
	auditAsyncMu       sync.RWMutex
	auditAsyncStopOnce sync.Once
	auditAsyncStopped  bool
	// auditAsyncSenders counts the emitters handing an event to the committer.
	// auditAsyncCloser closes the queue once they are done.
	auditAsyncSenders sync.WaitGroup
	auditAsyncCloser  conc.WaitGroup
	// auditAsyncWaiters maps a queued event to the channel closed once it is
	// written, for the emitters that wait under backpressure.
	auditAsyncWaiters sync.Map
	// auditSpillDeadline is set when a shutdown cancels the drain.
	auditSpillDeadline   time.Time
	auditAsyncBufferSize int // 0 means use the package-level constant default
	// auditAsyncLinger is how long the audit drainer waits for more events when its
	// batch is small; zero waits for nothing.
	auditAsyncLinger time.Duration
	drainCtx         context.Context //nolint:containedctx // The life of the audit drainer goroutine; Close cancels it.
	drainCancel      context.CancelFunc
}

func atomicIncrementBelow(counter *atomic.Int64, limit int64) bool {
	for {
		current := counter.Load()
		if current >= limit {
			return false
		}
		if counter.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

// Encryptor encrypts and decrypts byte slices (used for event source signature secrets).
type Encryptor interface {
	Encrypt(plaintext []byte) ([]byte, error)
	Decrypt(ciphertext []byte) ([]byte, error)
}

// ServerDeps holds all dependencies required to construct a Server.
type ServerDeps struct {
	Config           *config.Config
	Store            APIStore
	AnalyticsStore   AnalyticsStore // Optional: ClickHouse-backed analytics queries.
	Queue            queue.Queue
	PubSub           pubsub.Publisher
	MetricsHandler   http.Handler
	HealthRegistry   *health.Registry
	WorkflowCallback WorkflowCallback
	WorkflowEngine   WorkflowTrigger
	Metrics          *telemetry.Metrics
	TxPool           store.TxBeginner // Optional: enables transactional event trigger sends.
	ActorSyncer      ActorSyncer
	PoolStatter      PoolStatter // Optional: enables DB pool backpressure middleware.
	// AnalyticsDB, when set, is the pool /v1/analytics reads run on.
	AnalyticsDB          store.DBTX
	RedisClient          *redis.Client         // Required in production startup; enables rate limiting.
	CacheBus             *straitcache.Bus      // Optional: enables cross-replica cache update/invalidation publishing.
	CacheRegistry        *straitcache.Registry // Optional: registers API cache namespaces for cachebus fanout.
	Encryptor            Encryptor             // Optional: enables event source signature encryption.
	ProjectLimit         ProjectCreateLimit    // Optional: limit seam consulted before a project is created.
	CostService          CostService           // Optional: run cost history and exports.
	BudgetService        BudgetService         // Optional: cost budgets and held runs.
	UsageReader          UsageReader           // Optional: per-project usage meters and limit standing.
	ResourceLimit        ResourceLimit         // Optional: limit seam consulted before a counted resource is created.
	RetentionLimit       RetentionLimit        // Optional: configured retention a project setting cannot exceed.
	RunAdmission         queue.RunAdmission    // Optional: meters a run the API stores without the queue (a run waiting on dependencies).
	AnomalyService       AnomalyService        // Optional: cost spike detection and thresholds.
	PriorityLimit        DispatchPriorityLimit // Optional: limit seam consulted for non-zero dispatch priorities.
	CHExporter           *clickhouse.Exporter  // Optional: enables ClickHouse analytics export from API handlers.
	Version              string                // Build version (injected via ldflags).
	AuditAsyncBufferSize int                   // Optional: overrides the audit async channel capacity (default 16384, minimum 256).
	AuditAsyncLinger     time.Duration         // Optional: how long the audit drainer waits for more events when its batch is small (default 20ms, negative for none).
	// LogDrainAllowlist is LOG_DRAIN_ALLOWED_PRIVATE_HOSTS, parsed once at
	// startup: the private destinations a log drain endpoint may name. Nil
	// refuses every one. It applies to log drains only.
	LogDrainAllowlist *httputil.PrivateAllowlist
}

// PoolStatter provides connection pool statistics for backpressure.
type PoolStatter interface {
	AcquiredConns() int32
	MaxConns() int32
	EmptyAcquireCount() int64
	EmptyAcquireWaitTime() time.Duration
}

// PoolBackpressureStats is a single consistent pool-stat snapshot used by the
// admission-control hot path.
type PoolBackpressureStats struct {
	AcquiredConns        int32
	MaxConns             int32
	EmptyAcquireCount    int64
	EmptyAcquireWaitTime time.Duration
}

// PoolBackpressureSnapshotter lets real pool adapters expose all backpressure
// fields from one Stat() call. PoolStatter remains for lightweight tests and
// adapters that do not have a native snapshot API.
type PoolBackpressureSnapshotter interface {
	BackpressureStats() PoolBackpressureStats
}

const (
	defaultMaxRequestBodyBytes = 1 << 20
	// backgroundWorkers is the size of the server's pool for work that
	// outlives its request.
	backgroundWorkers = 4
	// minAuditAsyncBufferSize is the smallest configured audit buffer used.
	minAuditAsyncBufferSize = 256
	defaultPermCacheTTL     = 30 * time.Second
	defaultQuotaCacheTTL    = 60 * time.Second
)

// NewServer creates a new HTTP API server with the given dependencies.
func NewServer(deps ServerDeps) *Server {
	maxBody := deps.Config.MaxRequestBodySize
	if maxBody <= 0 {
		maxBody = defaultMaxRequestBodyBytes
	}

	srv := &Server{
		streamsDone:        make(chan struct{}),
		store:              deps.Store,
		outboxAdminStore:   resolveOutboxAdminStore(deps.Store),
		analyticsStore:     deps.AnalyticsStore,
		logDrainAllow:      deps.LogDrainAllowlist,
		queue:              deps.Queue,
		pubsub:             deps.PubSub,
		config:             deps.Config,
		metrics:            deps.Metrics,
		metricsHandler:     deps.MetricsHandler,
		workflowCallback:   deps.WorkflowCallback,
		workflowEngine:     deps.WorkflowEngine,
		txPool:             deps.TxPool,
		actorSyncer:        deps.ActorSyncer,
		validate:           newRequestValidator(),
		maxRequestBodySize: maxBody,
		poolStatter:        deps.PoolStatter,
		analyticsDB:        deps.AnalyticsDB,
		cacheBus:           deps.CacheBus,
		workerJobBarrier:   newWorkerJobBarrier(workerJobBarrierTTL(deps.Config), deps.RedisClient),
		oidcVerifier:       oidcVerifierOrDisabled(deps.Config),
		sessions:           newSessionVerifier(deps.Config),
		bgPool:             pond.NewPool(backgroundWorkers),
		rateLimiter:        ratelimit.NewRedisRateLimiter(deps.RedisClient, deps.RedisClient != nil),
		authLimiter:        ratelimit.NewAuthLimiter(deps.RedisClient, deps.RedisClient != nil),
		encryptor:          deps.Encryptor,
		chExporter:         deps.CHExporter,
		version:            deps.Version,
		startedAt:          time.Now(),
	}
	srv.actorSyncs.SetWindow(actorSyncCooldown)

	srv.initCaches(deps)
	srv.setUsageDeps(deps)

	// The instrument is a no-op when it cannot be made.
	srv.ignoredReadFailures, _ = otel.Meter("strait").Int64Counter("strait_api_ignored_read_failures_total")
	srv.setQueueHooks(deps.Queue)

	srv.initProjectStates(deps.CacheRegistry)

	srv.setNetworkAllowlists(deps.Config)

	srv.runInTx = srv.txRunner(deps)

	srv.setAuditAsync(deps)

	srv.startSamplers(deps)

	srv.router = srv.routes()
	srv.startAuditAsyncDrain()
	return srv
}

// oidcVerifierOrDisabled turns OIDC authentication off when it cannot be set
// up.
func oidcVerifierOrDisabled(cfg *config.Config) *oidcVerifier {
	verifier, err := newOIDCVerifier(cfg)
	if err != nil {
		slog.Warn("failed to initialize OIDC verifier; disabling OIDC auth", fieldError, err)
		return &oidcVerifier{enabled: false}
	}
	return verifier
}

func validOccupancy(value, fallback float64) float64 {
	if value <= 0 || value > 1 {
		return fallback
	}
	return value
}

type dbBackpressureReason string

const (
	dbBackpressureReasonNone        dbBackpressureReason = ""
	dbBackpressureReasonOccupancy   dbBackpressureReason = "occupancy"
	dbBackpressureReasonAcquireWait dbBackpressureReason = "acquire_wait"
)

func poolBackpressureStats(ps PoolStatter) PoolBackpressureStats {
	if ps == nil {
		return PoolBackpressureStats{}
	}
	if snapshotter, ok := ps.(PoolBackpressureSnapshotter); ok {
		return snapshotter.BackpressureStats()
	}
	return PoolBackpressureStats{
		AcquiredConns:        ps.AcquiredConns(),
		MaxConns:             ps.MaxConns(),
		EmptyAcquireCount:    ps.EmptyAcquireCount(),
		EmptyAcquireWaitTime: ps.EmptyAcquireWaitTime(),
	}
}

func permCacheTTL(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.PermissionCacheTTL > 0 {
		return cfg.PermissionCacheTTL
	}
	return defaultPermCacheTTL
}

func quotaCacheTTL(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.ProjectQuotaCacheTTL > 0 {
		return cfg.ProjectQuotaCacheTTL
	}
	return defaultQuotaCacheTTL
}

func apiKeyCacheTTL(cfg *config.Config) time.Duration {
	if cfg != nil {
		return cfg.APIKeyCacheTTL
	}
	return time.Minute
}

const defaultStatusReadModelTTL = 5 * time.Minute

func jobDepsCacheTTL(cfg *config.Config) time.Duration {
	if cfg != nil {
		return cfg.JobDepsCacheTTL
	}
	return defaultJobCacheTTL
}

func statusReadModelTTL(cfg *config.Config) time.Duration {
	if cfg != nil {
		return cfg.StatusReadModelTTL
	}
	return defaultStatusReadModelTTL
}

// EndStreams tells every open SSE handler to return. A shutdown calls it first,
// so that http.Server.Shutdown, which waits for open requests, is not held up by
// streams that never end on their own.
func (s *Server) EndStreams() {
	s.endStreams()
}

// Close releases resources held by the server (e.g. background goroutines).
// Call it when shutting down, after http.Server.Shutdown has returned: requests
// still running emit audit entries and use the caches and the background pool
// that Close stops.
func (s *Server) Close() {
	s.endStreams()
	if s.permCache != nil {
		s.permCache.Stop()
	}
	if s.quotaCache != nil {
		s.quotaCache.Stop()
	}
	if s.apiKeyCache != nil {
		s.apiKeyCache.Stop()
	}
	if s.apiJobCache != nil {
		s.apiJobCache.Stop()
	}
	if s.jobDependencyCache != nil {
		s.jobDependencyCache.Stop()
	}
	if s.workerJobBarrier != nil {
		s.workerJobBarrier.Stop()
	}
	if s.poolBackpressure != nil {
		s.poolBackpressure.Stop()
	}
	if s.healthSampler != nil {
		s.healthSampler.Stop()
	}
	if s.bgPool != nil {
		s.bgPool.StopAndWait()
	}
	s.stopAuditAsyncDrain()
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.router.ServeHTTP(w, r)
}

func (s *Server) initCaches(deps ServerDeps) {
	statusModels := newStatusReadModels(deps.RedisClient, statusReadModelTTL(deps.Config))
	cacheDeps := apiCacheDeps{
		Redis:    deps.RedisClient,
		Bus:      deps.CacheBus,
		Registry: deps.CacheRegistry,
	}
	var apiJobLoader func(context.Context, string) (*domain.Job, error)
	if deps.Store != nil {
		apiJobLoader = deps.Store.GetJob
	}
	s.permCache = newPermissionCache(permCacheTTL(deps.Config), cacheDeps)
	s.quotaCache = newQuotaCache(quotaCacheTTL(deps.Config), func(ctx context.Context, projectID string) (*store.ProjectQuota, error) {
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			return nil, err
		}
		return deps.Store.GetProjectQuota(ctx, scope)
	}, cacheDeps)
	s.apiKeyCache = newAPIKeyCache(apiKeyCacheTTL(deps.Config), cacheDeps)
	s.apiJobCache = newAPIJobCache(apiJobCacheTTL(deps.Config), apiJobLoader, cacheDeps)
	s.jobDependencyCache = newJobDependencyCache(jobDepsCacheTTL(deps.Config), cacheDeps)
	s.runStatusReadModel = statusModels.run
	s.workflowRunStatusReadModel = statusModels.workflowRun
}

func (s *Server) setUsageDeps(deps ServerDeps) {
	s.projectLimit = deps.ProjectLimit
	s.costService = deps.CostService
	s.budgetService = deps.BudgetService
	s.usageReader = deps.UsageReader
	s.runAdmission = deps.RunAdmission
	s.resourceLimit = deps.ResourceLimit
	s.retentionLimit = deps.RetentionLimit
	s.anomalyService = deps.AnomalyService
	s.priorityLimit = deps.PriorityLimit
}

// setQueueHooks takes the optional steps a queue offers around an enqueue.
func (s *Server) setQueueHooks(q any) {
	if preparer, ok := q.(leasePreparer); ok {
		s.leasePreparer = preparer
	}
	if admitter, ok := q.(enqueueAdmitter); ok {
		s.enqueueAdmitter = admitter
		s.enqueueAdmissions, _ = otel.Meter("strait").Int64Counter("strait_api_enqueue_admissions_total")
	}
}

func (s *Server) setNetworkAllowlists(cfg *config.Config) {
	if cfg == nil {
		return
	}
	s.trustedProxies = parseTrustedProxies(cfg.TrustedProxies)
	if len(cfg.TrustedProxies) > 0 && len(s.trustedProxies) == 0 {
		slog.Warn("TRUSTED_PROXIES configured but no valid CIDR/IP entries parsed; X-Forwarded-For will be ignored")
	}
	s.profilingAllowedCIDRs = parseTrustedProxies(cfg.ProfilingAllowedCIDRs)
	if len(cfg.ProfilingAllowedCIDRs) > 0 && len(s.profilingAllowedCIDRs) == 0 {
		slog.Warn("STRAIT_PROFILING_ALLOWED_CIDRS configured but no valid CIDR/IP entries parsed; pprof CIDR allowlist disabled")
	}
}

// txRunner runs a function over a store in one transaction, or directly when
// the server has no pool.
func (s *Server) txRunner(deps ServerDeps) func(context.Context, func(APIStore) error) error {
	if deps.TxPool == nil {
		return func(_ context.Context, fn func(s APIStore) error) error {
			return fn(s.store)
		}
	}
	if configuredStore, ok := deps.Store.(*store.Queries); ok {
		return func(ctx context.Context, fn func(s APIStore) error) error {
			return configuredStore.WithTxQueries(ctx, func(q *store.Queries) error {
				return fn(q)
			})
		}
	}
	return func(ctx context.Context, fn func(s APIStore) error) error {
		return store.WithTx(ctx, deps.TxPool, func(q *store.Queries) error {
			return fn(q)
		})
	}
}

func (s *Server) setAuditAsync(deps ServerDeps) {
	s.auditAsyncBufferSize = deps.AuditAsyncBufferSize
	if s.auditAsyncBufferSize < minAuditAsyncBufferSize {
		s.auditAsyncBufferSize = auditAsyncBufferSize // fallback to constant default
	}
	switch {
	case deps.AuditAsyncLinger > 0:
		s.auditAsyncLinger = deps.AuditAsyncLinger
	case deps.AuditAsyncLinger == 0:
		s.auditAsyncLinger = auditAsyncLinger
	}
}

// startSamplers starts the pool backpressure and health samplers.
func (s *Server) startSamplers(deps ServerDeps) {
	if s.poolStatter != nil && !deps.Config.DBBackpressureDisabled {
		s.poolBackpressure = newPoolBackpressureSampler(
			s.poolStatter,
			deps.Config.DBBackpressureSampleInterval,
			deps.Config.DBBackpressureAcquireWaitThreshold,
		)
		s.poolBackpressure.Start()
		s.dbAdmission = newDBAdmissionGate(s.dbAdmissionConfig())
	}

	if deps.HealthRegistry != nil {
		s.healthSampler = health.NewSampler(deps.HealthRegistry, health.SamplerConfig{
			Interval: deps.Config.HealthSampleInterval,
			Timeout:  deps.Config.HealthCheckTimeout,
		})
		s.healthSampler.Start()
	}
}

func (s *Server) initProjectStates(registry *straitcache.Registry) {
	s.projectStates = newProjectStateCache(func(ctx context.Context, scope store.ProjectScope) (store.ProjectState, error) {
		return s.store.GetProjectState(ctx, scope)
	})
	s.projectStates.register(registry)
}

// acquireSSEConn attempts to reserve an SSE connection slot for the given project.
// Returns false if either the global or per-project limit would be exceeded.
func (s *Server) acquireSSEConn(projectID string) bool {
	maxGlobal := s.config.SSEMaxConns
	if maxGlobal <= 0 {
		maxGlobal = 5000
	}
	maxProject := s.config.SSEMaxConnsPerProject
	if maxProject <= 0 {
		maxProject = 100
	}

	if !atomicIncrementBelow(&s.sseGlobalConns, maxGlobal) {
		return false
	}

	counter := s.projectSSECounter(projectID)
	if !atomicIncrementBelow(counter, maxProject) {
		s.sseGlobalConns.Add(-1)
		return false
	}
	return true
}

// releaseSSEConn releases an SSE connection slot for the given project.
func (s *Server) releaseSSEConn(projectID string) {
	s.sseGlobalConns.Add(-1)
	counter := s.projectSSECounter(projectID)
	counter.Add(-1)
}

// projectSSECounter returns the per-project SSE connection counter,
// creating one if it does not exist.
func (s *Server) projectSSECounter(projectID string) *atomic.Int64 {
	val, _ := s.sseProjectConns.LoadOrStore(projectID, &atomic.Int64{})
	return val.(*atomic.Int64) //nolint:forcetypeassert // LoadOrStore above is the only writer of this map.
}

// analytics returns the ClickHouse analytics store when available, falling back to Postgres.
func (s *Server) analytics() AnalyticsStore {
	if s.analyticsStore != nil {
		return s.analyticsStore
	}
	if as, ok := s.store.(AnalyticsStore); ok {
		return as
	}
	return nil
}

// requireAnalytics returns the analytics store or an error suitable for huma
// handlers when no analytics backend is configured.
func (s *Server) requireAnalytics() (AnalyticsStore, error) {
	a := s.analytics()
	if a == nil {
		return nil, huma.Error503ServiceUnavailable("analytics store unavailable")
	}
	return a, nil
}

func (s *Server) dbBackpressure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isOperationalHealthPath(r.URL.Path) || s.dbAdmission == nil {
			next.ServeHTTP(w, r)
			return
		}
		class := dbAdmissionClassOf(r)
		if s.poolBackpressure != nil && s.poolBackpressure.Shedding() {
			// The pool is already slow to hand out connections, so waiting in
			// line would only add to it.
			s.shedForDatabase(w, r, class, dbAdmissionVerdict{
				Reason:            dbBackpressureReasonAcquireWait,
				RetryAfterSeconds: s.dbAdmission.retryAfter(class),
			})
			return
		}
		ticket, verdict := s.dbAdmission.acquire(r.Context(), class)
		s.recordDBAdmission(r.Context(), class, verdict)
		if !verdict.Admitted {
			if verdict.Reason == dbBackpressureReasonCanceled {
				return
			}
			s.shedForDatabase(w, r, class, verdict)
			return
		}
		defer ticket.Release()
		next.ServeHTTP(&dbAdmissionWriter{ResponseWriter: w, ticket: ticket}, r)
	})
}

func (s *Server) shedForDatabase(w http.ResponseWriter, r *http.Request, class dbAdmissionClass, verdict dbAdmissionVerdict) {
	if s.metrics != nil && s.metrics.DBBackpressureShed != nil {
		s.metrics.DBBackpressureShed.Add(r.Context(), 1, metric.WithAttributes(
			attribute.String(fieldReason, string(verdict.Reason)),
			attribute.String("class", class.String()),
		))
	}
	retryAfter := max(verdict.RetryAfterSeconds, 1)
	w.Header().Set(headerRetryAfter, strconv.Itoa(retryAfter))
	respondError(w, r, http.StatusTooManyRequests, APIError{
		Code:    ErrorCodeRateLimited,
		Message: "database admission control throttled",
		Details: []string{
			"retry_after_seconds=" + strconv.Itoa(retryAfter),
		},
	})
}

func (s *Server) recordDBAdmission(ctx context.Context, class dbAdmissionClass, verdict dbAdmissionVerdict) {
	if s.metrics == nil || verdict.Reason == dbBackpressureReasonCanceled {
		return
	}
	classAttr := attribute.String("class", class.String())
	if verdict.Waited > 0 && s.metrics.DBAdmissionWait != nil {
		outcome := "shed"
		if verdict.Admitted {
			outcome = "admitted"
		}
		s.metrics.DBAdmissionWait.Record(ctx, verdict.Waited.Seconds(),
			metric.WithAttributes(classAttr, attribute.String("outcome", outcome)))
	}
	if verdict.Waited > 0 && s.metrics.DBAdmissionQueueDepth != nil {
		s.metrics.DBAdmissionQueueDepth.Record(ctx, int64(verdict.QueueDepth), metric.WithAttributes(classAttr))
	}
}

func (s *Server) dbAdmissionConfig() dbAdmissionConfig {
	cfg := dbAdmissionConfig{
		Stats:          func() PoolBackpressureStats { return poolBackpressureStats(s.poolStatter) },
		ReadThreshold:  0.85,
		WriteThreshold: 0.9,
	}
	if s.config != nil {
		cfg.ReadThreshold = validOccupancy(s.config.DBBackpressureReadOccupancyThreshold, cfg.ReadThreshold)
		cfg.WriteThreshold = validOccupancy(s.config.DBBackpressureOccupancyThreshold, cfg.WriteThreshold)
		cfg.MaxWait = s.config.DBBackpressureMaxWait
	}
	return cfg
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	// RFC 8288 Link headers for agent discovery.
	w.Header().Set(
		"Link",
		`</reference/openapi.json>; rel="service-desc", </reference>; rel="service-doc", </.well-known/oauth-protected-resource>; rel="oauth-protected-resource"`,
	)

	resp := map[string]any{
		fieldStatus:  "ok",
		fieldVersion: s.version,
		"timestamp":  time.Now().UTC().Format(time.RFC3339),
	}

	// Detailed subsystem checks are only exposed to authenticated internal callers.
	// The public endpoint returns a minimal status to prevent infrastructure fingerprinting.
	secret := r.Header.Get("X-Internal-Secret")
	isInternal := secret != "" && crypto.ConstantTimeEqualString(secret, s.config.InternalSecret)

	// Liveness reads the newest sample and nothing else: a slow or absent
	// dependency must never get the process restarted.
	if s.healthSampler != nil {
		result, sampled := s.healthSampler.Last()

		if sampled && result.Status != health.StatusUp {
			resp[fieldStatus] = string(result.Status)
		}

		if isInternal {
			resp["uptime_seconds"] = int(time.Since(s.startedAt).Seconds())
			subsystems := make(map[string]string)
			for _, c := range result.Components {
				subsystems[c.Name] = string(c.Status)
			}
			resp["subsystems"] = subsystems
		}
	}

	respondJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHealthReady(w http.ResponseWriter, r *http.Request) {
	// Detailed subsystem inventory (db, redis, clickhouse, ...) and per-
	// component status is only exposed to authenticated internal callers.
	// The public endpoint returns a minimal {status} body so an
	// unauthenticated probe cannot fingerprint our infrastructure or
	// learn which dependency is currently degraded.
	secret := r.Header.Get("X-Internal-Secret")
	isInternal := secret != "" && s.config != nil && s.config.InternalSecret != "" &&
		crypto.ConstantTimeEqualString(secret, s.config.InternalSecret)

	if s.healthSampler == nil {
		respondJSON(w, http.StatusOK, map[string]string{fieldStatus: "ready"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.healthSampler.Timeout())
	defer cancel()
	result := s.healthSampler.Verdict(ctx)
	if result.Status == health.StatusDown {
		if isInternal {
			respondJSON(w, http.StatusServiceUnavailable, result)
			return
		}
		respondJSON(w, http.StatusServiceUnavailable, map[string]string{fieldStatus: "not_ready"})
		return
	}
	if isInternal {
		respondJSON(w, http.StatusOK, result)
		return
	}
	respondJSON(w, http.StatusOK, map[string]string{fieldStatus: "ready"})
}

func respondJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", mediaTypeJSON)
	w.WriteHeader(status)
	if data != nil {
		if err := json.NewEncoder(w).Encode(data); err != nil {
			http.Error(w, "internal server error", http.StatusInternalServerError)
		}
	}
}

func respondError(w http.ResponseWriter, r *http.Request, status int, errInput any) {
	respondJSON(w, status, ErrorResponse{
		Error:     normalizeAPIError(status, errInput),
		RequestID: requestIDOf(r),
	})
}

// normalizeAPIError coerces any caller-supplied error input into the canonical
// *APIError shape. Bare strings/errors are wrapped using the default code for
// the response status so the wire format is identical for every endpoint.
func normalizeAPIError(status int, errInput any) *APIError {
	switch v := errInput.(type) {
	case APIError:
		return withErrorDefaults(status, v)
	case *APIError:
		if v == nil {
			return &APIError{Code: defaultErrorCode(status), Message: http.StatusText(status)}
		}
		return withErrorDefaults(status, *v)
	case error:
		if v == nil {
			return &APIError{Code: defaultErrorCode(status), Message: http.StatusText(status)}
		}
		return &APIError{Code: defaultErrorCode(status), Message: v.Error()}
	case string:
		if v == "" {
			return &APIError{Code: defaultErrorCode(status), Message: http.StatusText(status)}
		}
		return &APIError{Code: defaultErrorCode(status), Message: v}
	default:
		return &APIError{Code: defaultErrorCode(status), Message: http.StatusText(status)}
	}
}

// withErrorDefaults fills the code and message an error leaves out.
func withErrorDefaults(status int, apiErr APIError) *APIError {
	if apiErr.Code == "" {
		apiErr.Code = defaultErrorCode(status)
	}
	if apiErr.Message == "" {
		apiErr.Message = http.StatusText(status)
	}
	return &apiErr
}

func defaultErrorCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return ErrorCodeBadRequest
	case http.StatusUnauthorized:
		return ErrorCodeAuthenticationRequired
	case http.StatusForbidden:
		return ErrorCodeForbidden
	case http.StatusNotFound:
		return ErrorCodeNotFound
	case http.StatusConflict:
		return ErrorCodeConflict
	case http.StatusUnprocessableEntity:
		return ErrorCodeValidationFailed
	case http.StatusTooManyRequests:
		return ErrorCodeRateLimited
	case http.StatusServiceUnavailable:
		return ErrorCodeServiceUnavailable
	case http.StatusMethodNotAllowed:
		return ErrorCodeMethodNotAllowed
	case http.StatusGatewayTimeout:
		return ErrorCodeGatewayTimeout
	default:
		return ErrorCodeInternalError
	}
}

// outboundGuard is the destination policy of this deployment. Every URL a
// project registers, and every call the API makes to one, is judged by it, so a
// URL a sender would refuse is not stored.
func (s *Server) outboundGuard() httputil.Guard {
	return httputil.AllowPrivate(s.config != nil && s.config.AllowPrivateEndpoints)
}

// logDrainGuard is the deployment guard that, without ALLOW_PRIVATE_ENDPOINTS,
// also lets the destinations of LOG_DRAIN_ALLOWED_PRIVATE_HOSTS through. No
// other endpoint kind sees that list.
func (s *Server) logDrainGuard() httputil.Guard {
	if s.config != nil && s.config.AllowPrivateEndpoints {
		return s.outboundGuard()
	}
	return httputil.Allowing(s.logDrainAllow)
}

// validateURL validates a URL Strait calls later: it must pass the deployment
// guard, and a public destination must use a listed port.
func (s *Server) validateURL(ctx context.Context, rawURL string) error {
	return validateWithPortList(ctx, rawURL, s.outboundGuard())
}

// validateEndpointURL validates a job endpoint (or fallback endpoint) URL using
// the same private/port/SSRF rules as validateURL and, when ENDPOINT_REQUIRE_TLS
// is enabled, additionally requires an https scheme. Job dispatch injects the
// job's decrypted secrets (X-Secret-*) and the run-token JWT (X-Run-Token), so
// operators can mandate TLS for these endpoints the same way WEBHOOK_REQUIRE_TLS
// does for webhook delivery. The knob defaults off, preserving the historical
// http-permitting behavior for self-host/dev topologies.
func (s *Server) validateEndpointURL(ctx context.Context, rawURL string) error {
	if err := validateWithPortList(ctx, rawURL, s.outboundGuard()); err != nil {
		return err
	}
	if s.config != nil && s.config.EndpointRequireTLS {
		u, err := url.Parse(rawURL)
		if err != nil {
			return fmt.Errorf("invalid URL: %w", err)
		}
		if !strings.EqualFold(u.Scheme, "https") {
			return errors.New("url must use https when ENDPOINT_REQUIRE_TLS is enabled")
		}
	}
	return nil
}

// validateLogDrainURL validates the endpoint of a log drain.
func (s *Server) validateLogDrainURL(ctx context.Context, rawURL string) error {
	return validateWithPortList(ctx, rawURL, s.logDrainGuard())
}

// validateURLWithTLS validates a webhook receiver, which may listen on any port.
func (s *Server) validateURLWithTLS(ctx context.Context, rawURL string, requireTLS bool) error {
	_, err := validateOutboundURL(ctx, rawURL, s.outboundGuard(), requireTLS)
	return err
}

func validateWithPortList(ctx context.Context, rawURL string, guard httputil.Guard) error {
	viaList, err := validateOutboundURL(ctx, rawURL, guard, false)
	if err != nil || viaList {
		return err
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	return httputil.CheckPublicPort(u.Port())
}

// validateOutboundURL checks the shape of rawURL and then asks guard about its
// destination.
func validateOutboundURL(ctx context.Context, rawURL string, guard httputil.Guard, requireTLS bool) (viaList bool, err error) {
	if requireTLS {
		u, err := url.Parse(rawURL)
		if err != nil {
			return false, fmt.Errorf("invalid url: %w", err)
		}
		if u.Scheme != "https" {
			return false, errors.New("url must use https when TLS is required")
		}
	}

	viaList, err = guard.ValidateViaList(ctx, rawURL)
	if err != nil {
		return false, fmt.Errorf("url rejected: %w", err)
	}
	return viaList, nil
}

func (s *Server) handleAPIReference(w http.ResponseWriter, r *http.Request) {
	// Serve Scalar API reference using the cached OpenAPI spec.
	htmlContent, err := scalar.ApiReferenceHTML(&scalar.Options{
		SpecURL:     "/reference/openapi.json",
		SpecContent: "{}",
		PageTitle:   "Strait API",
		DarkMode:    true,
	})
	if err != nil {
		respondServerError(w, r, "failed to generate API reference", err)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, htmlContent)
}

func (s *Server) handleOpenAPISpec(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", mediaTypeJSON)
	w.Header().Set("Vary", "Accept-Encoding")
	if acceptsGzip(r.Header.Get("Accept-Encoding")) && len(s.cachedOpenAPISpecGzip) > 0 {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(s.cachedOpenAPISpecGzip)
		return
	}
	_, _ = w.Write(s.cachedOpenAPISpec)
}

func acceptsGzip(acceptEncoding string) bool {
	if acceptEncoding == "" {
		return false
	}
	if acceptEncoding[0] == 'g' {
		if acceptEncoding == "gzip" || strings.HasPrefix(acceptEncoding, "gzip;") {
			return true
		}
	}
	for part := range strings.SplitSeq(acceptEncoding, ",") {
		mt, _, _ := strings.Cut(part, ";")
		if strings.EqualFold(strings.TrimSpace(mt), "gzip") {
			return true
		}
	}
	return false
}

func (s *Server) handleStraitJSONSchema(w http.ResponseWriter, _ *http.Request) {
	// Serve the embedded strait.json schema file. This is the authoritative
	// schema for all SDK project configuration files. Clients (IDEs, SDK CI)
	// fetch this at most once per day.
	w.Header().Set("Content-Type", "application/schema+json")
	w.Header().Set("Cache-Control", "public, max-age=86400")
	_, _ = w.Write(schemas.StraitJSON)
}

// handleOAuthProtectedResource serves RFC 9728 OAuth Protected Resource
// Metadata so API clients can discover how to authenticate with the API.
func (s *Server) handleOAuthProtectedResource(w http.ResponseWriter, _ *http.Request) {
	if !s.config.OIDCEnabled || s.config.OIDCIssuer == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	scopes := []string{
		"openid", fieldProfile, "email", "offline_access",
		"jobs:read", "jobs:write", "jobs:trigger",
		"runs:read", "runs:write",
		"workflows:read", "workflows:write", "workflows:trigger",
		"secrets:read", "secrets:write",
		"stats:read",
		"webhooks:read", "webhooks:write",
		"projects:read", "projects:write", "projects:manage",
	}

	meta := map[string]any{
		"resource":              s.config.ExternalAPIURL,
		"authorization_servers": []string{s.config.OIDCIssuer},
		"scopes_supported":      scopes,
	}

	w.Header().Set("Cache-Control", "public, max-age=3600")
	respondJSON(w, http.StatusOK, meta)
}
