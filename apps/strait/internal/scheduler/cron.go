package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/usage"
)

// CronStore is the subset of store operations needed by CronScheduler.
type CronStore interface {
	CronAdmissionStore

	// WithTx is the transaction one fire batch runs in: its claims, its
	// admission checks, and its runs.
	WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
	TakeDueSchedules(ctx context.Context, system store.SystemScope, limit int) (store.DueSchedules, error)
	// TakeDueScheduleShard takes the due schedules of one shard of the projects.
	TakeDueScheduleShard(ctx context.Context, system store.SystemScope, limit, shard, shards int) (store.DueSchedules, error)
	TakeSchedules(ctx context.Context, system store.SystemScope, keys []store.ScheduleKey) (store.DueSchedules, error)
	MoveSchedules(ctx context.Context, moves []store.ScheduleMove) error
	NextScheduleDelay(ctx context.Context) (time.Duration, bool, error)

	TryAcquireCronFire(ctx context.Context, projectID, key string, ttl time.Duration) (bool, error)
	// ClaimCronFires, and the reads below it, let a batch cost a few statements
	// instead of a few per fire.
	ClaimCronFires(ctx context.Context, claims []store.CronFireClaim) (map[string]bool, error)
	ScheduleProjectLimits(ctx context.Context, system store.SystemScope, projectIDs []string) (map[string]*store.ProjectQuota, error)
	CountRunsByProjects(ctx context.Context, system store.SystemScope, projectIDs []string) (map[string]store.ProjectRunCounts, error)
	CountRunsForJobsSince(ctx context.Context, system store.SystemScope, windows []store.JobWindow) (map[string]int, error)
	CountActiveRunsForJobs(ctx context.Context, system store.SystemScope, jobIDs, excludeRunIDs []string) (map[string]int, error)
	CountActiveRunsForJob(ctx context.Context, jobID string) (int, error)
	// CancelRunsReplacedByCronFire cancels the replaced runs and their
	// descendants inside the fire transaction.
	CancelRunsReplacedByCronFire(ctx context.Context, jobID string, keepRunIDs []string, reason string) ([]store.CanceledRun, error)

	CountRunningPipelineRuns(ctx context.Context, pipelineID string) (int, error)
	// KeepCronFire, and the reads below it, let the fire of a pipeline or workflow be replayed after a crash.
	KeepCronFire(ctx context.Context, projectID, key string, ttl time.Duration) error
	GetCronFireRunID(ctx context.Context, projectID string, kind store.ScheduleKind, targetID, key string) (string, error)
	// ListPipelineRunsReplacedByCronFire lists the open runs of the pipeline older than the run of the fire.
	ListPipelineRunsReplacedByCronFire(ctx context.Context, scope store.ProjectScope, pipelineID, key string) ([]string, error)
	// CancelWorkflowRunsReplacedByCronFire cancels the unfinished runs of the workflow older than the run of the fire.
	CancelWorkflowRunsReplacedByCronFire(ctx context.Context, scope store.ProjectScope, workflowID, runID, reason string) (int, error)
	CronFireKept(ctx context.Context, projectID, key string, lease time.Duration) (bool, error)
}

// CronQueue writes the runs of a fire batch.
type CronQueue interface {
	queue.Queue
	EnqueueAcceptedBatchInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error
	CheckRunRoutes(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error
	PrepareRoutes(ctx context.Context, routeKeys []string) error
}

// CronAdmissionStore reads what the project limits of a fire are checked against.
type CronAdmissionStore interface {
	GetProjectQuota(ctx context.Context, scope store.ProjectScope) (*store.ProjectQuota, error)
	CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error)
	CountProjectActiveRuns(ctx context.Context, projectID string) (int, error)
	CountRunsForJobSince(ctx context.Context, jobID string, window time.Duration) (int, error)
	SumProjectDailyCostMicrousd(ctx context.Context, projectID string, timezone string) (int64, error)
}

// Values of the status attribute on the cron trigger counter.
const (
	cronStatusSuccess = "success"
	cronStatusSkipped = "skipped"
	cronStatusError   = "error"
	// cronStatusDuplicate is not counted: the fire was counted where it was
	// claimed.
	cronStatusDuplicate = "duplicate"
)

// PipelineTrigger starts the pipeline runs of schedules. wf is the pipeline as the leader read it, with the overlap
// policy of the schedule.
type PipelineTrigger interface {
	TriggerLoadedPipeline(ctx context.Context, wf *domain.Pipeline, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.PipelineRun, error)
}

// WorkflowFire is a run of a workflow that a schedule starts.
type WorkflowFire struct {
	ProjectID  string
	WorkflowID string
	Payload    json.RawMessage
	// Key is the idempotency key of the trigger. A repeat returns the run of the first.
	Key       string
	CreatedBy string
	// Admit holds the overlap policy of the schedule and the limits of the project. The trigger calls it in the
	// transaction that creates the run, before it locks anything.
	Admit func(ctx context.Context, tx store.DBTX, projectID string) error
}

// WorkflowTrigger starts the workflow runs of schedules, by the code that every trigger of a workflow runs, with
// domain.TriggerCron as the source. It passes ctx on to store.TriggerWorkflow, which reads the schedule from it, and
// keeps the errors of Admit and of the store in the chain of its own.
type WorkflowTrigger interface {
	TriggerScheduledWorkflow(ctx context.Context, fire WorkflowFire) (*domain.WorkflowRun, error)
}

// CronScheduler fires the schedules of jobs, pipelines and workflows. Run makes one process of those
// sharing a database the leader; the others do nothing.
type CronScheduler struct {
	store             CronStore
	queue             CronQueue
	pipelineTrigger   PipelineTrigger
	pipelineCallback  PipelineCallback
	workflowTrigger   WorkflowTrigger
	locker            AdvisoryLocker
	metrics           *telemetry.Metrics
	defaultRunTTLSecs int
	now               func() time.Time
	// batchSize is how many due schedules one transaction takes; zero means
	// cronBatchSize.
	batchSize int
	// fireWorkers is how many fire transactions run at once; zero means one.
	fireWorkers int
	// fireSlots holds one token for each fire transaction, pipeline start or workflow start that
	// runs, so that all together stay inside fireWorkers.
	fireSlots chan struct{}
}

// NewCronScheduler creates a scheduler of job and pipeline schedules. WithWorkflowTrigger adds those of workflows.
func NewCronScheduler(s CronStore, q CronQueue, pipelineTrigger PipelineTrigger) *CronScheduler {
	return &CronScheduler{
		store:           s,
		queue:           q,
		pipelineTrigger: pipelineTrigger,
		now:             time.Now,
		fireSlots:       make(chan struct{}, 1),
	}
}

// WithAdvisoryLocker makes Run lead only while it holds the schedule lock.
// Without one, every process that runs is a leader.
func (cs *CronScheduler) WithAdvisoryLocker(locker AdvisoryLocker) *CronScheduler {
	cs.locker = locker
	return cs
}

// WithFireWorkers sets how many fire transactions the leader runs at once. Each
// worker owns the projects of one shard, so two workers never fire for the same
// project. The start of a pipeline or workflow run counts as a fire transaction.
func (cs *CronScheduler) WithFireWorkers(n int) *CronScheduler {
	cs.fireWorkers = n
	cs.fireSlots = make(chan struct{}, cs.workers())
	return cs
}

func (cs *CronScheduler) WithMetrics(m *telemetry.Metrics) *CronScheduler {
	cs.metrics = m
	return cs
}

func (cs *CronScheduler) WithDefaultRunTTLSecs(ttl int) *CronScheduler {
	cs.defaultRunTTLSecs = ttl
	return cs
}

func (cs *CronScheduler) WithPipelineCallback(wc PipelineCallback) *CronScheduler {
	cs.pipelineCallback = wc
	return cs
}

// WithWorkflowTrigger sets what starts the runs of workflow schedules. Without one their times are put off.
func (cs *CronScheduler) WithWorkflowTrigger(trigger WorkflowTrigger) *CronScheduler {
	cs.workflowTrigger = trigger
	return cs
}

func (cs *CronScheduler) recordCronTrigger(ctx context.Context, status string) {
	if cs.metrics != nil {
		cs.metrics.CronTriggers.Add(ctx, 1, metric.WithAttributes(attribute.String("status", status)))
	}
}

// settleFailedJobFire deals with a fire whose transaction rolled back, and
// reports whether the time is decided. A refused enqueue is a decision, so it is
// claimed and its reason kept on f; anything else stays unclaimed and is tried again.
func (cs *CronScheduler) settleFailedJobFire(ctx context.Context, f *cronJobFire, err error) bool {
	job := &f.job
	if errors.Is(err, domain.ErrIdempotencyConflict) || isCronAdmissionLimitError(err) {
		f.rejected = cronRejectReason(err)
		if claimErr := cs.dropCronFire(ctx, f, f.rejected); claimErr != nil {
			slog.Warn("failed to record skipped cron fire", "project_id", job.ProjectID, "fire_key", f.key, "error", claimErr)
			return false
		}
		cs.recordCronTrigger(ctx, cronStatusSkipped)
		slog.Info("skipping cron fire", "job_id", job.ID, "project_id", job.ProjectID,
			"fire_key", f.key, "reason", err.Error())
		return true
	}
	cs.recordCronTrigger(ctx, cronStatusError)
	slog.Error("cron fire failed", "job_id", job.ID, "project_id", job.ProjectID, "fire_key", f.key, "error", err)
	return false
}

// applyCronRunTiming delays a run that fires outside the execution window until
// the window opens, and starts its TTL from that moment.
func (cs *CronScheduler) applyCronRunTiming(job *domain.Job, run *domain.JobRun, timezone string, now time.Time) error {
	// now, the database clock, decides whether the window is open. The time to
	// live is counted from this process's clock, because the store takes it
	// back out as a delay from that clock.
	startsAt := time.Now()

	if job.ExecutionWindowCron != "" {
		opens, err := domain.ExecutionWindowOpensAt(job.ExecutionWindowCron, timezone, now)
		if err != nil {
			return fmt.Errorf("evaluate execution window: %w", err)
		}
		if opens.After(now) {
			run.ScheduledAt = &opens
			if opens.After(startsAt) {
				startsAt = opens
			}
		}
	}

	ttlSecs := job.RunTTLSecs
	if ttlSecs <= 0 {
		ttlSecs = cs.defaultRunTTLSecs
	}
	if ttlSecs > 0 {
		expires := startsAt.Add(time.Duration(ttlSecs) * time.Second)
		run.ExpiresAt = &expires
	}
	return nil
}

// cronRejectReason names why a scheduled time was refused.
func cronRejectReason(err error) string {
	if reason, ok := runs.RejectionReason(err); ok {
		return reason
	}
	if errors.Is(err, queue.ErrEnqueueThrottled) {
		return "rate_limit"
	}
	return domain.RejectedRefused
}

func isCronAdmissionLimitError(err error) bool {
	return errors.Is(err, runs.ErrLimitReached) ||
		errors.Is(err, queue.ErrEnqueueThrottled) ||
		errors.Is(err, usage.ErrOverLimit)
}

// processCanceledRuns notifies the pipeline engine of the runs the cancel_running
// overlap policy canceled. The reaper's orphaned step pass covers a lost notice.
func (cs *CronScheduler) processCanceledRuns(ctx context.Context, jobID string, canceled []store.CanceledRun) {
	if cs.pipelineCallback != nil {
		for _, cr := range canceled {
			canceledRun := &domain.JobRun{
				ID:                cr.ID,
				JobID:             cr.JobID,
				ProjectID:         cr.ProjectID,
				PipelineStepRunID: cr.PipelineStepRunID,
				Status:            domain.RunStateCanceled,
				Error:             "canceled by cron overlap policy: cancel_running",
				ExecutionMode:     cr.ExecutionMode,
			}
			if cbErr := cs.pipelineCallback.OnJobRunTerminal(ctx, canceledRun); cbErr != nil {
				slog.Error("pipeline callback failed on cron cancel", "job_id", jobID, "run_id", cr.ID, "error", cbErr)
			}
		}
	}
}

// recordCronDrift records how far behind its scheduled time an on-time fire ran.
func (cs *CronScheduler) recordCronDrift(ctx context.Context, fire cronFire) {
	if cs.metrics == nil || fire.catchUp {
		return
	}
	cs.metrics.CronDrift.Record(ctx, max(cs.now().Sub(fire.scheduledAt), 0).Seconds())
}
