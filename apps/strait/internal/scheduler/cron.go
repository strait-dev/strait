package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel"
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
	CancelRunsReplacedByCronFire(ctx context.Context, jobID, replacementRunID, reason string) ([]store.CanceledRun, error)

	CountRunningWorkflowRuns(ctx context.Context, workflowID string) (int, error)
	// KeepCronFire, and the two reads below it, let a workflow fire be replayed
	// after a crash.
	KeepCronFire(ctx context.Context, projectID, key string, ttl time.Duration) error
	CronWorkflowRunExists(ctx context.Context, projectID, workflowID, key string) (bool, error)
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
	CountRunsForJobSince(ctx context.Context, jobID string, since time.Time) (int, error)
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

type WorkflowTrigger interface {
	TriggerWorkflow(ctx context.Context, workflowID, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.WorkflowRun, error)
}

// CronScheduler fires job and workflow schedules. Run makes one process of those
// sharing a database the leader; the others do nothing.
type CronScheduler struct {
	store             CronStore
	queue             CronQueue
	workflowTrigger   WorkflowTrigger
	workflowCallback  WorkflowCallback
	locker            AdvisoryLocker
	metrics           *telemetry.Metrics
	defaultRunTTLSecs int
	now               func() time.Time
	// batchSize is how many due schedules one transaction takes; zero means
	// cronBatchSize.
	batchSize int
	// fireWorkers is how many fire transactions run at once; zero means one.
	fireWorkers int
	// fireSlots holds one token for each fire transaction or workflow start that
	// runs, so that both together stay inside fireWorkers.
	fireSlots chan struct{}
}

// NewCronScheduler creates a new cron-based job and workflow scheduler.
func NewCronScheduler(s CronStore, q CronQueue, workflowTrigger WorkflowTrigger) *CronScheduler {
	return &CronScheduler{
		store:           s,
		queue:           q,
		workflowTrigger: workflowTrigger,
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
// project. A workflow start counts as a fire transaction.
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

func (cs *CronScheduler) WithWorkflowCallback(wc WorkflowCallback) *CronScheduler {
	cs.workflowCallback = wc
	return cs
}

func (cs *CronScheduler) recordCronTrigger(ctx context.Context, status string) {
	if cs.metrics != nil {
		cs.metrics.CronTriggers.Add(ctx, 1, metric.WithAttributes(attribute.String("status", status)))
	}
}

// settleFailedJobFire deals with a fire whose transaction rolled back, and
// reports whether the time is decided. A refused enqueue is a decision, so it is
// claimed; anything else stays unclaimed and is tried again.
func (cs *CronScheduler) settleFailedJobFire(ctx context.Context, f *cronJobFire, err error) bool {
	job := &f.job
	if errors.Is(err, domain.ErrIdempotencyConflict) || isCronAdmissionLimitError(err) {
		if claimErr := cs.dropCronFire(ctx, f, cronRejectReason(err)); claimErr != nil {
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

// startCronWorkflowRun fires one workflow schedule time and reports whether it
// is decided: it has its run, or it was refused for good.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // the fire claim, admission and its keep or drop stay in one function so the durability order reads top to bottom
func (cs *CronScheduler) startCronWorkflowRun(ctx context.Context, workflow domain.Workflow, fire cronFire, now time.Time) bool {
	ctx, span := otel.Tracer("strait").Start(ctx, "cron.TriggerWorkflow")
	defer span.End()

	fireKey := cronFireKey(workflow.ID, fire.scheduledAt)
	ttl := cronFireTTL(parseCronSchedule(workflow.Cron, workflow.CronTimezone), fire.scheduledAt, now)
	// The claim is a lease until the fire is decided, so a fire a crash left
	// undecided is replayed.
	claimed, err := cs.store.TryAcquireCronFire(ctx, workflow.ProjectID, fireKey, cronWorkflowFireLease)
	if err != nil {
		slog.Warn("cron fire claim failed", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "fire_key", fireKey, "error", err)
		cs.recordCronTrigger(ctx, cronStatusError)
		return false
	}
	if !claimed {
		return cs.settleRefusedWorkflowFire(ctx, workflow, fireKey)
	}

	// decided keeps the claim, so the fire is not replayed.
	decided := func() bool {
		if err := cs.store.KeepCronFire(ctx, workflow.ProjectID, fireKey, ttl); err != nil {
			slog.Warn("failed to keep cron fire claim", "workflow_id", workflow.ID, "fire_key", fireKey, "error", err)
			return false
		}
		return true
	}
	// dropped decides a fire that starts no run, recording why with the claim.
	dropped := func(reason string) bool {
		err := cs.store.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
			if err := cs.store.KeepCronFire(ctx, workflow.ProjectID, fireKey, ttl); err != nil {
				return err
			}
			return runs.PublishRejections(ctx, tx, runs.Rejection{
				ProjectID:  workflow.ProjectID,
				TargetType: domain.RejectedTargetWorkflow, TargetID: workflow.ID, Reason: reason, FireKey: fireKey,
			})
		})
		if err != nil {
			slog.Warn("failed to record dropped cron fire", "workflow_id", workflow.ID, "fire_key", fireKey, "error", err)
			return false
		}
		cs.recordCronTrigger(ctx, cronStatusSkipped)
		return true
	}

	exists, err := cs.store.CronWorkflowRunExists(ctx, workflow.ProjectID, workflow.ID, fireKey)
	if err != nil {
		slog.Error("failed to look up cron workflow run", "workflow_id", workflow.ID, "fire_key", fireKey, "error", err)
		cs.recordCronTrigger(ctx, cronStatusError)
		return false
	}
	if exists {
		return decided()
	}

	cs.recordCronDrift(ctx, fire)

	if workflow.SkipIfRunning || workflow.MaxConcurrentRuns > 0 {
		running, err := cs.store.CountRunningWorkflowRuns(ctx, workflow.ID)
		if err != nil {
			slog.Error("failed to count running workflow runs", "workflow_id", workflow.ID, "error", err)
			cs.recordCronTrigger(ctx, cronStatusError)
			return false
		}
		overLimit := workflow.MaxConcurrentRuns > 0 && running >= workflow.MaxConcurrentRuns
		if overLimit || (workflow.SkipIfRunning && running > 0) {
			slog.Info("skipping cron workflow trigger because run is active", "workflow_id", workflow.ID, "running", running)
			if overLimit {
				return dropped(cronRejectReason(domain.ErrWorkflowRunLimit))
			}
			return dropped(domain.RejectedOverlapSkip)
		}
	}

	if _, err := cs.workflowTrigger.TriggerWorkflow(ctx, workflow.ID, workflow.ProjectID, nil, domain.TriggerCron, nil, cronWorkflowTags(fireKey, fire)); err != nil {
		if errors.Is(err, domain.ErrCronFireAlreadyRun) {
			// This fire outlived its claim, and the scheduler that took the
			// claim over created the run.
			slog.Info("cron workflow fire already has its run", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "fire_key", fireKey)
			return decided()
		}
		// The count above holds nothing, so another run can have taken the
		// last place by the time this one is written.
		if errors.Is(err, domain.ErrWorkflowRunLimit) {
			slog.Info("skipping cron workflow trigger because run is active", "workflow_id", workflow.ID, "error", err)
			return dropped(cronRejectReason(err))
		}
		if isCronAdmissionLimitError(err) {
			slog.Info("skipping cron workflow trigger: admission limit exceeded", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "error", err)
			return dropped(cronRejectReason(err))
		}
		slog.Error("failed to trigger cron workflow", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "error", err)
		cs.recordCronTrigger(ctx, cronStatusError)
		return false
	}
	kept := decided()
	cs.recordCronTrigger(ctx, cronStatusSuccess)

	slog.Info("cron workflow triggered", "workflow_id", workflow.ID, "project_id", workflow.ProjectID,
		"scheduled_at", fire.scheduledAt, "catch_up", fire.catchUp)
	return kept
}

// settleRefusedWorkflowFire reports whether a fire that another claim holds is
// decided: its run is there, or its claim was kept. A live lease alone proves
// nothing: it can be that of a fire that failed or died, and that time must be
// asked about again until the lease runs out. replay is nil for a store whose
// claim is final when taken.
func (cs *CronScheduler) settleRefusedWorkflowFire(
	ctx context.Context,
	workflow domain.Workflow,
	fireKey string,
) bool {
	slog.Debug("cron fire already claimed", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "fire_key", fireKey)
	exists, err := cs.store.CronWorkflowRunExists(ctx, workflow.ProjectID, workflow.ID, fireKey)
	if err != nil {
		slog.Warn("failed to look up cron workflow run", "workflow_id", workflow.ID, "fire_key", fireKey, "error", err)
		return false
	}
	if exists {
		return true
	}
	kept, err := cs.store.CronFireKept(ctx, workflow.ProjectID, fireKey, cronWorkflowFireLease)
	if err != nil {
		slog.Warn("failed to look up cron fire claim", "workflow_id", workflow.ID, "fire_key", fireKey, "error", err)
		return false
	}
	return kept
}

// processCanceledRuns notifies the workflow engine of the runs the cancel_running
// overlap policy canceled. The reaper's orphaned step pass covers a lost notice.
func (cs *CronScheduler) processCanceledRuns(ctx context.Context, jobID string, canceled []store.CanceledRun) {
	if cs.workflowCallback != nil {
		for _, cr := range canceled {
			canceledRun := &domain.JobRun{
				ID:                cr.ID,
				JobID:             cr.JobID,
				ProjectID:         cr.ProjectID,
				WorkflowStepRunID: cr.WorkflowStepRunID,
				Status:            domain.RunStateCanceled,
				Error:             "canceled by cron overlap policy: cancel_running",
				ExecutionMode:     cr.ExecutionMode,
			}
			if cbErr := cs.workflowCallback.OnJobRunTerminal(ctx, canceledRun); cbErr != nil {
				slog.Error("workflow callback failed on cron cancel", "job_id", jobID, "run_id", cr.ID, "error", cbErr)
			}
		}
	}
}

func cronExpressionWithTimezone(expr, timezone string) string {
	if timezone == "" {
		return expr
	}
	return fmt.Sprintf("CRON_TZ=%s %s", timezone, expr)
}

func cronExpressionWithValidatedTimezone(expr, timezone string) (string, error) {
	if timezone == "" {
		return expr, nil
	}
	if _, err := time.LoadLocation(timezone); err != nil {
		return "", fmt.Errorf("invalid cron timezone %q: %w", timezone, err)
	}
	return cronExpressionWithTimezone(expr, timezone), nil
}

// recordCronDrift records how far behind its scheduled time an on-time fire ran.
func (cs *CronScheduler) recordCronDrift(ctx context.Context, fire cronFire) {
	if cs.metrics == nil || fire.catchUp {
		return
	}
	cs.metrics.CronDrift.Record(ctx, max(cs.now().Sub(fire.scheduledAt), 0).Seconds())
}
