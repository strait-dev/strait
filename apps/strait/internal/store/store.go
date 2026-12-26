package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
)

var (
	ErrJobSlugConflict              = errors.New("job slug conflict")
	ErrPipelineSlugConflict         = errors.New("pipeline slug conflict")
	ErrJobNotFound                  = errors.New("job not found")
	ErrJobGroupNotFound             = errors.New("job group not found")
	ErrWebhookSubscriptionNotFound  = errors.New("webhook subscription not found")
	ErrWebhookEndpointLimitExceeded = errors.New("webhook endpoint limit exceeded")
	ErrWebhookProjectLimitExceeded  = errors.New("webhook project subscription limit exceeded")
	ErrCronScheduleLimitExceeded    = errors.New("cron schedule limit exceeded")
	// ErrWebhookSubscriptionDuplicate is returned when a CreateWebhookSubscription
	// would violate the partial unique index on (project_id, webhook_url) where
	// active=true. Callers must surface a 409 instead of retrying: replaying
	// the create response would re-expose the one-shot plaintext signing secret.
	ErrWebhookSubscriptionDuplicate = errors.New("webhook subscription already exists for project and url")
	ErrEnvironmentNotFound          = errors.New("environment not found")
	ErrEnvironmentLimitExceeded     = errors.New("environment limit exceeded")
	// ErrEnvironmentSlugTaken means another environment of the same project
	// already uses the slug (UNIQUE (project_id, slug)).
	ErrEnvironmentSlugTaken = errors.New("environment slug already in use in this project")
	// ErrJobSecretExists means a secret with the same key already exists in the
	// same project, environment, and job scope.
	ErrJobSecretExists    = errors.New("job secret already exists")
	ErrJobSecretNotFound  = errors.New("job secret not found")
	ErrAuditEventNotFound = errors.New("audit event not found")
	ErrRunNotFound        = errors.New("run not found")
	ErrRunConflict        = errors.New("run status update conflict")
	ErrRunLocked          = errors.New("run row locked by another transaction")
	ErrPipelineNotFound   = errors.New("pipeline not found")
	// ErrPipelineStepJobNotFound is a step of a new version that names a job that is not there.
	ErrPipelineStepJobNotFound = errors.New("a step names a job that does not exist")
	// ErrPipelineStepRefTaken is a new version with two steps of one step_ref.
	ErrPipelineStepRefTaken = errors.New("two steps have the same step_ref")
	// ErrPipelineDraftNotFound is a pipeline with nothing to publish.
	ErrPipelineDraftNotFound = errors.New("pipeline has no draft")
	// ErrPipelineDraftChanged is a draft that was saved, published or discarded since it was read.
	ErrPipelineDraftChanged = errors.New("pipeline draft has changed")
	// ErrPipelineDraftStale is a draft made from a version that is no longer the current one.
	ErrPipelineDraftStale = errors.New("pipeline draft is based on an older version")
	// ErrJobUsedByPipeline is the delete of a job that a version of a pipeline runs.
	ErrJobUsedByPipeline                = errors.New("job is used by a pipeline")
	ErrPipelineRunNotFound              = errors.New("pipeline run not found")
	ErrPipelineRunStatusConflict        = errors.New("update pipeline run status conflict")
	ErrPipelineStepRunNotFound          = errors.New("pipeline step run not found")
	ErrStepRunStatusConflict            = errors.New("update step run status conflict")
	ErrEventTriggerConflict             = errors.New("event trigger status update conflict")
	ErrPipelineVersionNotFound          = errors.New("pipeline version not found")
	ErrDeploymentVersionNotFound        = errors.New("deployment version not found")
	ErrDeploymentVersionNotFinalized    = errors.New("deployment version must be finalized before it is promoted")
	ErrDeploymentManifestMismatch       = errors.New("the checksum is not the one of the manifest")
	ErrNotificationChannelNotFound      = errors.New("notification channel not found")
	ErrNotificationChannelLimitExceeded = errors.New("notification channel limit exceeded")
	ErrLogDrainLimitExceeded            = errors.New("log drain limit exceeded")
	ErrJobMemoryPerKeyLimitExceeded     = errors.New("job memory per-key limit exceeded")
	ErrJobMemoryPerJobLimitExceeded     = errors.New("job memory per-job limit exceeded")
	ErrWorkerNotFound                   = errors.New("worker not found")
	ErrWorkerIDInUse                    = errors.New("worker id is in use by a worker of another API key or environment that is connected or has unfinished tasks")
	ErrWebhookDeliveryNotFound          = errors.New("webhook delivery not found")
	ErrEventTriggerNotFound             = errors.New("event trigger not found")
	ErrAuditDeadletterNotFound          = errors.New("audit dead letter not found")
	ErrJobSLONotFound                   = errors.New("slo not found")
	ErrKnownActorNotFound               = errors.New("known actor not found")
	ErrWorkerTaskNotFound               = errors.New("worker task not found")
	// ErrWebhookDeliveryNotRetriable is a delivery in scope whose status is neither failed nor dead.
	ErrWebhookDeliveryNotRetriable = errors.New("webhook delivery not retriable")
	// ErrWebhookDeliveryUnsubscribed is a delivery of a subscription that is deleted. Its secret went
	// with the subscription, so sending it again would send it unsigned.
	ErrWebhookDeliveryUnsubscribed = errors.New("the webhook subscription of the delivery is deleted")
	// ErrWebhookDeliverySubscriptionOff is a delivery of a subscription that is turned off. It is sent
	// again only after the subscription is on.
	ErrWebhookDeliverySubscriptionOff = errors.New("the webhook subscription of the delivery is off")
	// ErrWebhookURLNotWaiting is an approval of a URL that no delivery of the project waits for.
	ErrWebhookURLNotWaiting = errors.New("no webhook delivery waits for this url")
)

type DBTX interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type JobStore interface {
	CreateJob(ctx context.Context, job *domain.Job) error
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetJobBySlug(ctx context.Context, scope TenantScope, slug string) (*domain.Job, error)
	ListJobs(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
	UpdateJob(ctx context.Context, scope TenantScope, job *domain.Job) error
	DeleteJob(ctx context.Context, scope TenantScope, id string) error
	GetProjectQuota(ctx context.Context, scope ProjectScope) (*RunLimits, error)
	CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error)
	CountProjectActiveRuns(ctx context.Context, projectID string) (int, error)
	PauseJob(ctx context.Context, scope TenantScope, id, reason string) error
	ResumeJob(ctx context.Context, scope TenantScope, id string) error
}

type JobGroupStore interface {
	CreateJobGroup(ctx context.Context, scope ProjectScope, group *domain.JobGroup) error
	GetJobGroup(ctx context.Context, scope ProjectScope, id string) (*domain.JobGroup, error)
	ListJobGroups(ctx context.Context, scope ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.JobGroup, error)
	UpdateJobGroup(ctx context.Context, scope ProjectScope, group *domain.JobGroup) error
	DeleteJobGroup(ctx context.Context, scope ProjectScope, id string) error
	ListJobsByGroup(ctx context.Context, scope ProjectScope, groupID string, limit int, cursor *domain.PageCursor) ([]domain.Job, error)
	PauseJobsByGroup(ctx context.Context, scope ProjectScope, groupID string) error
	ResumeJobsByGroup(ctx context.Context, scope ProjectScope, groupID string) error
	GetJobGroupStats(ctx context.Context, scope ProjectScope, groupID string) (*JobGroupStats, error)
}

type JobGroupStats struct {
	GroupID   string         `json:"group_id"`
	RunCounts map[string]int `json:"run_counts"`
}

type EnvironmentStore interface {
	CreateEnvironment(ctx context.Context, scope ProjectScope, env *domain.Environment) error
	GetEnvironment(ctx context.Context, scope TenantScope, id string) (*domain.Environment, error)
	ListEnvironments(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Environment, error)
	UpdateEnvironment(ctx context.Context, scope TenantScope, env *domain.Environment) error
	DeleteEnvironment(ctx context.Context, scope TenantScope, id string) error
	GetResolvedEnvironmentVariables(ctx context.Context, scope TenantScope, id string) (map[string]string, error)
	LookupResolvedEnvironmentVariable(ctx context.Context, scope TenantScope, id, name string) (value string, found bool, err error)
	ListResolvedEnvironmentVariableNames(ctx context.Context, scope TenantScope, id string) ([]string, error)
	ArchiveEnvironment(ctx context.Context, scope TenantScope, id string) (*domain.Environment, error)
	UnarchiveEnvironment(ctx context.Context, scope TenantScope, id string) (*domain.Environment, error)
}

type JobSecretStore interface {
	CreateJobSecret(ctx context.Context, scope TenantScope, secret *domain.JobSecret) error
	GetJobSecret(ctx context.Context, scope TenantScope, id string) (*domain.JobSecret, error)
	ListJobSecrets(ctx context.Context, scope TenantScope, jobID, environment string, limit int, cursor *domain.PageCursor) ([]domain.JobSecret, error)
	UpdateJobSecretValue(ctx context.Context, scope TenantScope, id string, value crypto.Secret) (*domain.JobSecret, error)
	DeleteJobSecret(ctx context.Context, scope TenantScope, id string) error
	ListJobSecretsByJob(ctx context.Context, scope ProjectScope, jobID, environment string) ([]domain.JobSecret, error)
}

type RunStore interface {
	CreateRun(ctx context.Context, run *domain.JobRun) error
	GetRun(ctx context.Context, id string) (*domain.JobRun, error)
	GetRunByIdempotencyKey(ctx context.Context, jobID, idempotencyKey string) (*domain.JobRun, error)
	ListRunsByJob(ctx context.Context, jobID string, limit, offset int) ([]domain.JobRun, error)
	ListRunsByProjectScoped(ctx context.Context, scope TenantScope, filter RunListFilter) ([]domain.JobRun, error)
	ListDeadLetterRunIDs(ctx context.Context, scope TenantScope, limit int) ([]string, error)
	ReplayDeadLetter(ctx context.Context, scope TenantScope, runID string, audit *domain.AuditEvent, enqueue func(context.Context, DBTX) error) error
	ListDeadLetterRunsScoped(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	ListDeadLetterRunsFilteredScoped(ctx context.Context, scope TenantScope, jobID *string, masked *bool, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	UpdateRunStatusReturningOld(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) (domain.RunStateName, error)
	UpdateRunMetadata(ctx context.Context, id string, annotations map[string]string) error
	UpdateHeartbeat(ctx context.Context, id string) error
	BatchUpdateHeartbeat(ctx context.Context, ids []string) error
	ListStaleRuns(ctx context.Context, threshold time.Duration) ([]domain.JobRun, error)
	ListDueRuns(ctx context.Context) ([]domain.JobRun, error)
	ListExpiredRuns(ctx context.Context) ([]domain.JobRun, error)
	ListChildRunsScoped(ctx context.Context, scope TenantScope, parentRunID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	FindRecentRunByPayload(ctx context.Context, jobID string, payload json.RawMessage, window time.Duration) (*domain.JobRun, error)
	CountRunsForJobSince(ctx context.Context, jobID string, window time.Duration) (int, error)
	CreateRunCheckpoint(ctx context.Context, checkpoint *domain.RunCheckpoint) error
	ListRunCheckpoints(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunCheckpoint, error)
	UpsertRunOutput(ctx context.Context, output *domain.RunOutput) error
	ListRunOutputs(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunOutput, error)
	GetEndpointCircuitState(ctx context.Context, endpointURL string) (*domain.EndpointCircuitState, error)
	CanDispatchEndpoint(ctx context.Context, endpointURL string, now time.Time) (bool, *time.Time, error)
	RecordEndpointCircuitFailure(ctx context.Context, endpointURL string, now time.Time, threshold int, openDuration time.Duration) error
	RecordEndpointCircuitSuccess(ctx context.Context, endpointURL string) error
	GetEndpointHealthScore(ctx context.Context, endpointURL string) (*domain.EndpointHealthScore, error)
	UpsertEndpointHealthScore(ctx context.Context, score *domain.EndpointHealthScore) error
	ReadDebugBundle(ctx context.Context, scope TenantScope, runID string, read func(*DebugBundleParts) error) error
	UpdateRunDebugMode(ctx context.Context, scope TenantScope, runID string, debugMode bool) error
	ListRunLineageScoped(ctx context.Context, scope TenantScope, runID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	SumRunCostMicrousd(ctx context.Context, runID string) (int64, error)
	SumProjectDailyCostMicrousd(ctx context.Context, projectID string, timezone string) (int64, error)
	GetRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.JobRun, error)
	BulkCancelRuns(ctx context.Context, ids []string, finishedAt time.Time, reason string) ([]BulkCancelResult, error)
	ResetRunIdempotencyKey(ctx context.Context, scope TenantScope, runID string) error
	RescheduleRun(ctx context.Context, scope TenantScope, runID string, scheduledAt time.Time, payload json.RawMessage) error
	BulkCancelByFilterScoped(ctx context.Context, scope TenantScope, f BulkCancelFilter, now time.Time, reason string) ([]string, error)
	CreateRunResourceSnapshot(ctx context.Context, snapshot *domain.RunResourceSnapshot) error
	ListRunResourceSnapshots(ctx context.Context, runID string, from, to *time.Time, limit int) ([]domain.RunResourceSnapshot, error)
	CountRunIterations(ctx context.Context, runID string) (int, error)
	CreateRunIteration(ctx context.Context, iter *domain.RunIteration) error
}

// RunLimits is the settings row of a project: its run limits, which are how many runs it may hold queued and
// executing, and the other limits and defaults that are read with them.
type RunLimits struct {
	ProjectID        string
	MaxQueuedRuns    int
	MaxExecutingRuns int
	MaxJobs          int
	Timezone         string
	// MaxDailyCostMicrousd is the limit of the project's blocking daily cost budget, or 0.
	MaxDailyCostMicrousd int64
	RateLimitRequests    int
	RateLimitWindowSecs  int
	DefaultRegion        string
	MaxMemoryPerKeyBytes int
	MaxMemoryPerJobBytes int
	MaxKeyLifetimeDays   int
	// MinScheduleIntervalSecs is the shortest interval a schedule may have.
	MinScheduleIntervalSecs int
	// MaxChildRuns and MaxLineageDepth are read through RunLineageLimits.
	MaxChildRuns    int
	MaxLineageDepth int
	// WorkflowMaxSteps, WorkflowMaxBranches and WorkflowCleanupTimeoutSecs are read through WorkflowLimits.
	WorkflowMaxSteps           int
	WorkflowMaxBranches        int
	WorkflowCleanupTimeoutSecs int
	CacheVersion               int64
}

// RunLineageLimits returns how many runs one run may start and how deep its
// chain may go. A nil quota is a project that has changed no setting.
func (q *RunLimits) RunLineageLimits() (children, depth int) {
	children, depth = domain.DefaultMaxChildRuns, domain.DefaultMaxLineageDepth
	if q == nil {
		return children, depth
	}
	if q.MaxChildRuns > 0 {
		children = q.MaxChildRuns
	}
	if q.MaxLineageDepth > 0 {
		depth = q.MaxLineageDepth
	}
	return children, depth
}

// WorkflowLimits returns what the project allows each of its workflow runs. A nil quota is a project that has
// changed no setting, and a zero field one that a cache stored before it had the field.
func (q *RunLimits) WorkflowLimits() domain.WorkflowLimits {
	limits := domain.DefaultWorkflowLimits()
	if q == nil {
		return limits
	}
	if q.WorkflowMaxSteps > 0 {
		limits.Steps = q.WorkflowMaxSteps
	}
	if q.WorkflowMaxBranches > 0 {
		limits.Branches = q.WorkflowMaxBranches
	}
	if q.WorkflowCleanupTimeoutSecs > 0 {
		limits.Cleanup = time.Duration(q.WorkflowCleanupTimeoutSecs) * time.Second
	}
	return limits
}

// JobHealthStats contains aggregated health metrics for a job.
type JobHealthStats struct {
	TotalRuns       int     `json:"total_runs"`
	CompletedRuns   int     `json:"completed_runs"`
	FailedRuns      int     `json:"failed_runs"`
	TimedOutRuns    int     `json:"timed_out_runs"`
	CrashedRuns     int     `json:"crashed_runs"`
	CanceledRuns    int     `json:"canceled_runs"`
	ExpiredRuns     int     `json:"expired_runs"`
	SuccessRate     float64 `json:"success_rate"`
	AvgDurationSecs float64 `json:"avg_duration_secs"`
	P95DurationSecs float64 `json:"p95_duration_secs"`
	P99DurationSecs float64 `json:"p99_duration_secs"`
	HealthScore     float64 `json:"health_score"`
}

type EventStore interface {
	InsertEvent(ctx context.Context, event *domain.RunEvent) error
	ListEvents(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunEvent, error)
	ListEventsAsc(ctx context.Context, runID string, limit int, afterTime *time.Time, afterID string) ([]domain.RunEvent, error)
	ListEventsByRunFiltered(ctx context.Context, runID string, level, eventType string, limit int, cursor *domain.PageCursor) ([]domain.RunEvent, error)
}

type WebhookDeliveryStore interface {
	CreateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
	UpdateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
	ClaimDueWebhookDeliveries(ctx context.Context, claim domain.WebhookClaim) ([]domain.WebhookDelivery, error)
	UpdateClaimedWebhookDeliveries(ctx context.Context, deliveries []*domain.WebhookDelivery) ([]string, error)
	ListWebhookDeliveriesScoped(ctx context.Context, scope TenantScope, status string, limit int, cursor *domain.PageCursor) ([]domain.WebhookDelivery, error)
	GetWebhookDeliveryScoped(ctx context.Context, scope TenantScope, id string) (*domain.WebhookDelivery, error)
	RetryWebhookDeliveryScoped(ctx context.Context, scope TenantScope, id string) (*domain.WebhookDelivery, error)
	ListPendingWebhookRetries(ctx context.Context) ([]domain.WebhookDelivery, error)
	ListPendingRunWebhookDeliveries(ctx context.Context) ([]domain.WebhookDelivery, error)
	DeleteOldWebhookDeliveries(ctx context.Context, before time.Time, limit int) (int, error)
}

type WebhookSubscriptionStore interface {
	CreateWebhookSubscription(ctx context.Context, sub *domain.WebhookSubscription) error
	GetWebhookSubscription(ctx context.Context, id string) (*domain.WebhookSubscription, error)
	ListWebhookSubscriptions(ctx context.Context, projectID string) ([]domain.WebhookSubscription, error)
	DeleteWebhookSubscription(ctx context.Context, scope ProjectScope, id string) error
	RotateWebhookSecret(ctx context.Context, scope ProjectScope, id, newSecret string, graceExpiresAt time.Time) error
	GetWebhookSubscriptionSecrets(ctx context.Context, subscriptionID string) (string, string, *time.Time, error)
}

type APIKeyStore interface {
	CreateAPIKey(ctx context.Context, key *domain.APIKey) error
	GetAPIKeyByHash(ctx context.Context, keyHash string) (*domain.APIKey, error)
	ListAPIKeysByProjectScoped(ctx context.Context, scope ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.APIKey, error)
	RevokeAPIKey(ctx context.Context, scope ProjectScope, id string) error
	TouchAPIKeyLastUsed(ctx context.Context, id string) error
}

type JobVersionStore interface {
	ListJobVersionsByJob(ctx context.Context, scope TenantScope, jobID string, limit int, cursor *domain.PageCursor) ([]domain.JobVersion, error)
}

type PipelineStore interface {
	CreatePipeline(ctx context.Context, w *domain.Pipeline, steps ...domain.PipelineStep) error
	GetPipeline(ctx context.Context, id string) (*domain.Pipeline, error)
	GetPipelineBySlug(ctx context.Context, projectID, slug string) (*domain.Pipeline, error)
	ListPipelinesScoped(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Pipeline, error)
	UpdatePipeline(ctx context.Context, w *domain.Pipeline) error
	PublishPipeline(ctx context.Context, w *domain.Pipeline, steps []domain.PipelineStep) error
	ListStepsByPipelineVersion(ctx context.Context, pipelineID string, version int) ([]domain.PipelineStep, error)
	CountRunningPipelineRuns(ctx context.Context, pipelineID string) (int, error)
	DeletePipeline(ctx context.Context, id string) error
}

type PipelineStepStore interface {
	ListStepsByPipeline(ctx context.Context, pipelineID string) ([]domain.PipelineStep, error)
}

type PipelineRunStore interface {
	CreatePipelineRun(ctx context.Context, run *domain.PipelineRun) error
	GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error)
	ListPipelineRuns(ctx context.Context, pipelineID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error)
	ListPipelineRunsByProjectScoped(ctx context.Context, scope TenantScope, status *domain.PipelineRunStatus, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error)
	CreatePipelineRunLabels(ctx context.Context, pipelineRunID string, labels map[string]string) error
	ListPipelineRunLabels(ctx context.Context, pipelineRunID string) (map[string]string, error)
	UpdatePipelineRunStatus(ctx context.Context, id string, from, to domain.PipelineRunStatus, fields map[string]any) error
	GetPipelineRunsByParent(ctx context.Context, parentPipelineRunID string) ([]domain.PipelineRun, error)
}

type PipelineStepRunStore interface {
	CreatePipelineStepRun(ctx context.Context, sr *domain.PipelineStepRun) error
	GetPipelineStepRun(ctx context.Context, id string) (*domain.PipelineStepRun, error)
	GetStepRunByPipelineRunAndRef(ctx context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error)
	GetStepRunByJobRunID(ctx context.Context, jobRunID string) (*domain.PipelineStepRun, error)
	ListStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error)
	ListRunnableStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error)
	ListRunningStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int) ([]domain.PipelineStepRun, error)
	ListStepRunStatusesByPipelineRun(ctx context.Context, pipelineRunID string) (map[string]domain.StepRunStatus, error)
	UpdateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error
	GetStepOutputs(ctx context.Context, pipelineRunID string, stepRefs []string) (map[string]StepOutput, error)
	IncrementStepRunAttempt(ctx context.Context, id string, newAttempt int) error
	CreatePipelineStepDecision(ctx context.Context, d *domain.PipelineStepDecision) error
	ListPipelineStepDecisions(ctx context.Context, scope TenantScope, pipelineRunID, stepRef, decisionType string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepDecision, error)
}

type EventTriggerStore interface {
	CreateEventTrigger(ctx context.Context, trigger *domain.EventTrigger) error
	GetEventTriggerByEventKey(ctx context.Context, eventKey string) (*domain.EventTrigger, error)
	GetEventTriggerByEventKeyForProject(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error)
	GetEventTriggerByStepRunID(ctx context.Context, stepRunID string) (*domain.EventTrigger, error)
	GetEventTriggerByJobRunID(ctx context.Context, jobRunID string) (*domain.EventTrigger, error)
	UpdateEventTriggerStatusFrom(ctx context.Context, id string, from string, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error
	ListEventTriggersByProjectScoped(ctx context.Context, scope TenantScope, status, pipelineRunID, sourceType string, limit int, cursor *domain.PageCursor) ([]domain.EventTrigger, error)
	CancelEventTriggerByJobRun(ctx context.Context, jobRunID string) error
	ListReceivedEventTriggersWithStaleSteps(ctx context.Context) ([]domain.EventTrigger, error)
	DeleteEventTriggersFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error)
	DeleteEventTriggersFinishedBeforeForProject(ctx context.Context, scope TenantScope, before time.Time, limit int) (int64, error)
	CountEventTriggersFinishedBeforeForProject(ctx context.Context, scope TenantScope, before time.Time) (int64, error)
	SendKeyEvent(ctx context.Context, scope ProjectScope, event *domain.KeyEvent) error
}

type BatchOperationStore interface {
	CreateBatchOperation(ctx context.Context, op *domain.BatchOperation) error
	FinalizeBatchOperation(ctx context.Context, scope ProjectScope, batchID string, createdCount int) error
	GetBatchOperation(ctx context.Context, scope TenantScope, batchID string) (*domain.BatchOperation, error)
	ListBatchOperations(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.BatchOperation, error)
}

type DeploymentStore interface {
	CreateDeploymentVersion(ctx context.Context, deployment *domain.DeploymentVersion) error
	GetDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID string) (*domain.DeploymentVersion, error)
	ListDeploymentVersionsScoped(ctx context.Context, scope TenantScope, environment string, limit int, cursor *domain.PageCursor) ([]domain.DeploymentVersion, error)
	FinalizeDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID, manifestChecksum, updatedBy string) (*domain.DeploymentVersion, error)
	PromoteDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error)
	RollbackDeploymentVersionScoped(ctx context.Context, scope TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error)
}

type LogDrainStore interface {
	CreateLogDrain(ctx context.Context, drain *domain.LogDrain) error
	GetLogDrainScoped(ctx context.Context, scope ProjectScope, drainID string) (*domain.LogDrain, error)
	ListLogDrainsScoped(ctx context.Context, scope ProjectScope) ([]domain.LogDrain, error)
	UpdateLogDrain(ctx context.Context, drainID, projectID string, patch map[string]any) error
	DeleteLogDrain(ctx context.Context, drainID, projectID string) error
}

type EventSourceStore interface {
	CreateEventSource(ctx context.Context, src *domain.EventSource) error
	GetEventSourceScoped(ctx context.Context, scope ProjectScope, sourceID string) (*domain.EventSource, error)
	GetEventSourceByNameScoped(ctx context.Context, scope ProjectScope, name string) (*domain.EventSource, error)
	ListEventSourcesScoped(ctx context.Context, scope ProjectScope) ([]domain.EventSource, error)
	UpdateEventSource(ctx context.Context, sourceID, projectID string, patch map[string]any) error
	DeleteEventSource(ctx context.Context, sourceID, projectID string) error
	CreateEventSubscription(ctx context.Context, sub *domain.EventSubscription) error
	GetEventSubscription(ctx context.Context, scope TenantScope, subID string) (*domain.EventSubscription, error)
	ListEventSubscriptionsBySource(ctx context.Context, scope TenantScope, sourceID string) ([]domain.EventSubscription, error)
	DeleteEventSubscription(ctx context.Context, scope TenantScope, subID string) error
}

// JobMemoryStore defines operations for job-level persistent memory.
type JobMemoryStore interface {
	UpsertJobMemory(ctx context.Context, scope ProjectScope, mem *domain.JobMemory) error
	UpsertJobMemoryWithQuota(ctx context.Context, scope ProjectScope, mem *domain.JobMemory, maxPerKey, maxPerJob int) error
	GetJobMemory(ctx context.Context, scope ProjectScope, jobID, key string) (*domain.JobMemory, error)
	ListJobMemory(ctx context.Context, scope ProjectScope, jobID string) ([]domain.JobMemory, error)
	DeleteJobMemory(ctx context.Context, scope ProjectScope, jobID, key string) error
	SumJobMemorySizeBytes(ctx context.Context, scope ProjectScope, jobID string) (int, error)
	DeleteExpiredJobMemory(ctx context.Context) (int64, error)
}

// NotificationStore handles notification channel and delivery operations.
type NotificationStore interface {
	CreateNotificationChannel(ctx context.Context, ch *domain.NotificationChannel) error
	GetNotificationChannel(ctx context.Context, id, projectID string) (*domain.NotificationChannel, error)
	ListNotificationChannelsScoped(ctx context.Context, scope TenantScope) ([]domain.NotificationChannel, error)
	ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error)
	UpdateNotificationChannelScoped(ctx context.Context, scope TenantScope, ch *domain.NotificationChannel) error
	DeleteNotificationChannelScoped(ctx context.Context, scope TenantScope, id string) error
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
	ClaimPendingNotificationDeliveries(ctx context.Context, room NotificationRoom, leaseDuration time.Duration) ([]domain.NotificationDelivery, error)
	UpdateClaimedNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) (bool, error)
	ListNotificationDeliveriesScoped(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.NotificationDelivery, error)
}

type Store interface {
	JobStore
	JobGroupStore
	EnvironmentStore
	JobSecretStore
	RunStore
	EventStore
	WebhookDeliveryStore
	WebhookSubscriptionStore
	APIKeyStore
	JobVersionStore
	PipelineStore
	PipelineStepStore
	PipelineRunStore
	PipelineStepRunStore
	EventTriggerStore
	BatchOperationStore
	DeploymentStore
	LogDrainStore
	EventSourceStore
	GetJobCostEstimate(ctx context.Context, jobID string) (*domain.JobCostEstimate, error)
	JobMemoryStore
	NotificationStore
	QueueStats(ctx context.Context) (*QueueStats, error)
	GetQueueStatsScoped(ctx context.Context, scope TenantScope) (*QueueStats, error)
}

type Queries struct {
	db                      DBTX
	secretEncryptionKey     string
	oldSecretEncryptionKeys []string
	sealer                  ValueSealer
	auditSigningKey         []byte
	auditSigningKeyCache    *auditSigningKeyCache

	// costHistory reads what the last runs of a job cost from ClickHouse, for
	// GetJobCostEstimate. Nil when ClickHouse is disabled.
	costHistory *costHistory

	// auditEventPostInsertHook is a test-only injection point invoked after a
	// Record entry is written and before its transaction commits. Returning an
	// error rolls the transaction back. Populated only by
	// SetAuditEventPostInsertHookForTest in _test.go.
	auditEventPostInsertHook func(ctx context.Context) error

	// webhookMaxAttempts is the attempts of a job webhook; 0 is defaultJobWebhookAttempts.
	webhookMaxAttempts int

	// recordClock stamps new Record entries; nil is time.Now.
	recordClock func() time.Time

	// workflowQueued sends the ready events of workflow runs a release of held runs queues; nil leaves them to
	// the reconciler of the queue.
	workflowQueued WorkflowQueuedAnnouncer

	// lockSessions, when set, is where RunWithAdvisoryLock pins its session;
	// nil pins one of db's own connections.
	lockSessions connAcquirer
	// longPasses holds a token for each pass marked WithLongPass that has a session
	// of lockSessions or waits for one. Nil when there is no pool to share.
	longPasses chan struct{}
	// lockLiveness bounds how long a silent lock session goes unnoticed; the
	// zero value is DefaultLockSessionLiveness.
	lockLiveness LockSessionLiveness
}

func New(db DBTX) *Queries {
	return &Queries{db: db, auditSigningKeyCache: newAuditSigningKeyCache()}
}

func (q *Queries) SetSecretEncryptionKey(secretEncryptionKey string) {
	q.secretEncryptionKey = secretEncryptionKey
	q.auditSigningKeyCache.Clear()
}

func (q *Queries) SetOldSecretEncryptionKeys(oldSecretEncryptionKeys []string) {
	q.oldSecretEncryptionKeys = append([]string(nil), oldSecretEncryptionKeys...)
	q.auditSigningKeyCache.Clear()
}

func (q *Queries) SetAuditSigningKey(key []byte) {
	q.auditSigningKey = key
	q.auditSigningKeyCache.Clear()
}

// SetClickHouseDB wires an optional ClickHouse *sql.DB into the store so that
// GetJobCostEstimate can derive rolling-average costs from run_analytics.
// Pass nil to disable (falls back to the flat-rate constant).
func (q *Queries) SetClickHouseDB(db *sql.DB) {
	q.costHistory = nil
	if db != nil {
		q.costHistory = &costHistory{db: db, limit: costHistoryTimeout, pause: costHistoryPause}
	}
}

type TxBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// TxBeginnerOptions is the subset of pgxpool.Pool / *pgx.Conn that starts a
// transaction with explicit TxOptions. Implemented by both concrete types.
type TxBeginnerOptions interface {
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
}

type connAcquirer interface {
	Acquire(ctx context.Context) (*pgxpool.Conn, error)
}

func WithTx(ctx context.Context, db TxBeginner, fn func(q *Queries) error) error {
	return withTx(ctx, db, nil, fn)
}

// WithTxQueries runs fn inside a transaction whose Queries inherits this
// instance's encryption, audit-signing, analytics, and test-hook configuration.
func (q *Queries) WithTxQueries(ctx context.Context, fn func(q *Queries) error) error {
	return q.withTx(ctx, fn)
}

func withTx(ctx context.Context, db TxBeginner, parent *Queries, fn func(q *Queries) error) error {
	if fn == nil {
		return errors.New("with transaction: fn is nil")
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", classifyBeginError(err))
	}

	committed := false
	defer func() {
		if committed {
			return
		}
		if rbErr := tx.Rollback(ctx); rbErr != nil {
			slog.Warn("failed to rollback transaction", "error", rbErr)
		}
	}()

	txQ := New(tx)
	if parent != nil {
		txQ = parent.withDB(tx)
	}
	if err := fn(txQ); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", ClassifyDBError(err))
	}
	committed = true

	return nil
}

func rollbackTx(ctx context.Context, tx pgx.Tx) {
	//nolint:nilaway // a nil error from begin means the transaction is set
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		slog.Warn("failed to rollback transaction", "error", err)
	}
}

func (q *Queries) WithTx(ctx context.Context, fn func(context.Context, DBTX) error) error {
	if q == nil {
		return errors.New("with transaction: queries is nil")
	}
	if fn == nil {
		return errors.New("with transaction: fn is nil")
	}
	beginner, ok := q.db.(TxBeginner)
	if !ok {
		return noTxSupportError("with transaction")
	}

	tx, err := beginner.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", classifyBeginError(err))
	}

	committed := false
	defer func() {
		if committed {
			return
		}
		if rbErr := tx.Rollback(ctx); rbErr != nil {
			slog.Warn("failed to rollback transaction", "error", rbErr)
		}
	}()

	txCtx, end := q.contextWithBegunTx(ctx, tx)
	if err := fn(txCtx, tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", ClassifyDBError(err))
	}
	committed = true
	end.Committed(ctx)
	return nil
}

// WithTxOptions runs fn inside a transaction opened with the given TxOptions.
// Use this when the caller needs to pin an isolation level (e.g.
// pgx.RepeatableRead for per-project retention trims so the DISTINCT
// project-id SELECT and per-project DELETEs observe a consistent snapshot).
func WithTxOptions(ctx context.Context, db TxBeginnerOptions, opts pgx.TxOptions, fn func(q *Queries) error) error {
	return withTxOptions(ctx, db, opts, nil, fn)
}

func withTxOptions(ctx context.Context, db TxBeginnerOptions, opts pgx.TxOptions, parent *Queries, fn func(q *Queries) error) error {
	if fn == nil {
		return errors.New("with transaction options: fn is nil")
	}
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", classifyBeginError(err))
	}

	committed := false
	defer func() {
		if committed {
			return
		}
		if rbErr := tx.Rollback(ctx); rbErr != nil {
			slog.Warn("failed to rollback transaction", "error", rbErr)
		}
	}()

	txQ := New(tx)
	if parent != nil {
		txQ = parent.withDB(tx)
	}
	if err := fn(txQ); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", ClassifyDBError(err))
	}
	committed = true

	return nil
}

// TryAdvisoryLock attempts to acquire a PostgreSQL session-level advisory lock.
// Returns true if the lock was acquired, false if held by another session.
func (q *Queries) TryAdvisoryLock(ctx context.Context, lockID int64) (bool, error) {
	var acquired bool
	err := q.db.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", lockID).Scan(&acquired)
	if err != nil {
		return false, fmt.Errorf("pg_try_advisory_lock: %w", err)
	}
	return acquired, nil
}

// ReleaseAdvisoryLock releases a PostgreSQL session-level advisory lock.
func (q *Queries) ReleaseAdvisoryLock(ctx context.Context, lockID int64) error {
	_, err := q.db.Exec(ctx, "SELECT pg_advisory_unlock($1)", lockID)
	if err != nil {
		return fmt.Errorf("pg_advisory_unlock: %w", err)
	}
	return nil
}

// RunWithAdvisoryLock keeps a session-level advisory lock pinned to the same
// PostgreSQL connection for the full duration of fn. Use this for long-running
// leader-election sections; TryAdvisoryLock/ReleaseAdvisoryLock can acquire and
// release on different pooled connections when the underlying DBTX is a pool.
//
// The lock lasts as long as its session, and the session is idle while fn works on
// other connections, so a network that dies silently would keep the lock from
// everyone else. Two bounds close that (see LockSessionLiveness): the holder pings
// its session and cancels fn's context when a ping fails, returning
// ErrLockSessionLost; and the server ends a session that sent nothing for the
// lease, which frees the lock.
//
//nolint:maintidx // One pinned connection: lock, run, unlock and release must stay together.
func (q *Queries) RunWithAdvisoryLock(ctx context.Context, lockID int64, fn func(context.Context) error) (acquired bool, err error) {
	if q == nil {
		return false, errors.New("run with advisory lock: queries is nil")
	}
	if fn == nil {
		return false, errors.New("run with advisory lock: fn is nil")
	}
	// Before anything is acquired, so a refused pass waits for nothing.
	pass, end, err := EnterLeaderPass(ctx, lockID)
	if err != nil {
		return false, err
	}
	defer end()
	leaders.asks(lockID)

	acquirer, err := q.lockSessionSource()
	if err != nil {
		return false, err
	}

	leave, err := q.waitLongPassTurn(ctx)
	if err != nil {
		return false, err
	}
	defer leave()
	conn, err := acquirer.Acquire(ctx)
	if err != nil {
		return false, fmt.Errorf("acquire advisory lock connection: %w", err)
	}
	defer conn.Release()

	live := q.lockLiveness.orDefault()
	acquired, err = takeSessionLock(ctx, conn, lockID, live)
	if err != nil {
		return false, err
	}
	leaders.answered(lockID, acquired)
	if !acquired {
		return false, nil
	}
	defer func() { leaders.gaveUp(lockID, errors.Is(err, ErrLockSessionLost)) }()

	fnCtx, cancel := context.WithCancelCause(pass)
	defer cancel(nil)
	stopWatching := watchBeside(ctx, conn, live, cancel)
	// A panic in fn must neither leave the watcher pinging a connection that goes
	// back to the pool, nor leave the lock on that connection: the caller may
	// recover and ask for the lock again, and a pooled session that still holds it
	// would keep every other node from leading. Closing the session ends the lock.
	returned := false
	defer func() {
		if returned {
			return
		}
		stopWatching()
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer closeCancel()
		_ = conn.Conn().Close(closeCtx)
	}()
	fnErr := fn(fnCtx)
	returned = true
	stopWatching()

	if cause := context.Cause(fnCtx); errors.Is(cause, ErrLockSessionLost) {
		// The session cannot be used to unlock. Closing it ends the lock on the
		// server as soon as the server learns the session is gone.
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer closeCancel()
		_ = conn.Conn().Close(closeCtx)
		return true, errors.Join(fnErr, cause)
	}

	releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer releaseCancel()
	return true, errors.Join(fnErr, releaseSessionLock(releaseCtx, conn, lockID))
}

// SetLockSessionPool makes RunWithAdvisoryLock pin its session in pool instead
// of in the pool the statements run on. A caller that holds its lock while it
// queries then cannot take the last connection it is waiting for. Passes marked
// WithLongPass take at most half of what the loops that always hold a session leave.
func (q *Queries) SetLockSessionPool(pool *pgxpool.Pool) {
	if pool != nil {
		q.lockSessions = pool
		q.longPasses = make(chan struct{}, max((pool.Config().MaxConns-config.DBResidentLockSessions)/2, 1))
	}
}

func advisoryConnAcquirer(db DBTX) (connAcquirer, bool) {
	if c, ok := db.(connAcquirer); ok {
		return c, true
	}
	if routed, ok := db.(*ctxAwareDBTX); ok {
		return advisoryConnAcquirer(routed.pool)
	}
	if inner := unbound(db); inner != db {
		return advisoryConnAcquirer(inner)
	}
	return nil, false
}

// SetProjectContext sets the app.current_project_id session variable for RLS policies.
func (q *Queries) SetProjectContext(ctx context.Context, projectID string) error {
	if q.fixedByReadScope(ctx) {
		return ErrReadScopeFixed
	}
	_, err := q.db.Exec(ctx, setProjectContextSQL, projectID)
	if err != nil {
		return fmt.Errorf("set project context: %w", err)
	}
	return nil
}

func (q *Queries) AdvisoryXactLock(ctx context.Context, lockID int64) error {
	_, err := q.db.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", lockID)
	if err != nil {
		return fmt.Errorf("pg_advisory_xact_lock: %w", err)
	}
	return nil
}

// lockSessionSource returns what RunWithAdvisoryLock takes its session from.
func (q *Queries) lockSessionSource() (connAcquirer, error) {
	if q.lockSessions != nil {
		return q.lockSessions, nil
	}
	pinned, ok := advisoryConnAcquirer(q.db)
	if !ok {
		return nil, errors.New("run with advisory lock: underlying db does not support pinned connections")
	}
	return pinned, nil
}

// waitLongPassTurn waits until a pass marked WithLongPass may take a lock session,
// and returns what gives its turn back. Any other pass does not wait.
func (q *Queries) waitLongPassTurn(ctx context.Context) (leave func(), err error) {
	if long, _ := ctx.Value(longPassKey{}).(bool); !long || q.longPasses == nil {
		return func() {}, nil
	}
	select {
	case q.longPasses <- struct{}{}:
		return func() { <-q.longPasses }, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("wait for a turn among long leader passes: %w", ctx.Err())
	}
}

func (q *Queries) withDB(db DBTX) *Queries {
	return &Queries{
		db:                       db,
		secretEncryptionKey:      q.secretEncryptionKey,
		oldSecretEncryptionKeys:  append([]string(nil), q.oldSecretEncryptionKeys...),
		sealer:                   q.sealer,
		auditSigningKey:          q.auditSigningKey,
		auditSigningKeyCache:     q.auditSigningKeyCache,
		costHistory:              q.costHistory,
		auditEventPostInsertHook: q.auditEventPostInsertHook,
		webhookMaxAttempts:       q.webhookMaxAttempts,
		recordClock:              q.recordClock,
		workflowQueued:           q.workflowQueued,
	}
}

func (q *Queries) withTx(ctx context.Context, fn func(q *Queries) error) error {
	if q == nil {
		return errors.New("with transaction: queries is nil")
	}
	if fn == nil {
		return errors.New("with transaction: fn is nil")
	}
	beginner, ok := q.db.(TxBeginner)
	if !ok {
		return noTxSupportError("with transaction")
	}
	return withTx(ctx, beginner, q, fn)
}

func (q *Queries) withTxOptions(ctx context.Context, opts pgx.TxOptions, fn func(q *Queries) error) error {
	if q == nil {
		return errors.New("with transaction options: queries is nil")
	}
	if fn == nil {
		return errors.New("with transaction options: fn is nil")
	}
	beginner, ok := q.db.(TxBeginnerOptions)
	if !ok {
		return noTxSupportError("with transaction options")
	}
	return withTxOptions(ctx, beginner, opts, q, fn)
}
