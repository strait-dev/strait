package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/usage"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// CronStore is the subset of store operations needed by CronScheduler.
type CronStore interface {
	ListCronJobs(ctx context.Context) ([]domain.Job, error)
	ListCronWorkflows(ctx context.Context) ([]domain.Workflow, error)
	CountRunningWorkflowRuns(ctx context.Context, workflowID string) (int, error)
	CountActiveRunsForJob(ctx context.Context, jobID string) (int, error)
	CancelActiveRunsForJob(ctx context.Context, jobID string, reason string) ([]store.CanceledRun, error)
	CancelChildRunsByParentIDs(ctx context.Context, parentIDs []string, finishedAt time.Time, reason string) (int64, error)
	TryAcquireCronFire(ctx context.Context, projectID, key string, ttl time.Duration) (bool, error)
}

// cronJobReader and cronWorkflowReader are optional CronStore capabilities. When
// the store has them, a fire re-reads its definition so a pause, disable,
// delete, or update that landed after the last reload is honored at fire time
// instead of up to one reload interval later.
type cronJobReader interface {
	GetJob(ctx context.Context, id string) (*domain.Job, error)
}

type cronWorkflowReader interface {
	GetWorkflow(ctx context.Context, id string) (*domain.Workflow, error)
}

type cronCancelExceptStore interface {
	CancelActiveRunsForJobExcept(ctx context.Context, jobID string, excludeRunID string, reason string) ([]store.CanceledRun, error)
}

// cronFireCanceler cancels replaced runs and their descendants inside the fire transaction.
type cronFireCanceler interface {
	CancelRunsReplacedByCronFire(ctx context.Context, jobID, replacementRunID, reason string) ([]store.CanceledRun, error)
}

// cronWorkflowFireStore lets a workflow fire be replayed after a crash. Without
// it the claim is final when taken.
type cronWorkflowFireStore interface {
	KeepCronFire(ctx context.Context, projectID, key string, ttl time.Duration) error
	CronWorkflowRunExists(ctx context.Context, projectID, workflowID, key string) (bool, error)
}

type CronAdmissionStore interface {
	GetProjectQuota(ctx context.Context, scope store.ProjectScope) (*store.ProjectQuota, error)
	CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error)
	CountProjectActiveRuns(ctx context.Context, projectID string) (int, error)
	CountRunsForJobSince(ctx context.Context, jobID string, since time.Time) (int, error)
	SumProjectDailyCostMicrousd(ctx context.Context, projectID string, timezone string) (int64, error)
}

// cronAdmissionTransactioner is the transaction one fire runs in: its claim, its
// admission checks, and its run.
type cronAdmissionTransactioner interface {
	WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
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

var (
	errCronProjectQueuedQuotaExceeded    = errors.New("cron project queued quota exceeded")
	errCronProjectExecutingQuotaExceeded = errors.New("cron project executing quota exceeded")
	errCronProjectDailyCostQuotaExceeded = errors.New("cron project daily cost quota exceeded")
	errCronJobRateLimitExceeded          = errors.New("cron job rate limit exceeded")
)

type WorkflowTrigger interface {
	TriggerWorkflow(ctx context.Context, workflowID, projectID string, payload json.RawMessage, triggeredBy string, stepOverrides []domain.StepOverride, extraTags map[string]string) (*domain.WorkflowRun, error)
}

type CronScheduler struct {
	ctx               context.Context
	cron              *cron.Cron
	store             CronStore
	queue             queue.Queue
	workflowTrigger   WorkflowTrigger
	workflowCallback  WorkflowCallback
	metrics           *telemetry.Metrics
	defaultRunTTLSecs int
	driftMu           sync.RWMutex
	driftSchedules    map[string]cron.Schedule
	scheduleMu        sync.Mutex
	entryIDs          []cron.EntryID
	handledMu         sync.Mutex
	handled           map[string]time.Time
	now               func() time.Time
}

// NewCronScheduler creates a new cron-based job and workflow scheduler.
func NewCronScheduler(ctx context.Context, s CronStore, q queue.Queue, workflowTrigger WorkflowTrigger) *CronScheduler {
	return &CronScheduler{
		ctx:             ctx,
		cron:            cron.New(cron.WithParser(newTrigDSTParser())),
		store:           s,
		queue:           q,
		workflowTrigger: workflowTrigger,
		driftSchedules:  make(map[string]cron.Schedule),
		handled:         make(map[string]time.Time),
		now:             time.Now,
	}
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

// LoadJobs registers every job and workflow schedule, then replays the latest
// fire time of each one that nobody claimed.
func (cs *CronScheduler) LoadJobs(ctx context.Context) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "cron.LoadJobs")
	defer span.End()

	jobs, err := cs.store.ListCronJobs(ctx)
	if err != nil {
		return fmt.Errorf("list cron jobs: %w", err)
	}
	workflows, err := cs.store.ListCronWorkflows(ctx)
	if err != nil {
		return fmt.Errorf("list cron workflows: %w", err)
	}
	if cs.workflowTrigger == nil {
		workflows = nil
	}

	if err := cs.registerSchedules(jobs, workflows); err != nil {
		return err
	}

	slog.Info("cron schedules loaded", "jobs", len(jobs), "workflows", len(workflows))
	cs.replayMissedFires(ctx, jobs, workflows)
	return nil
}

func (cs *CronScheduler) registerSchedules(jobs []domain.Job, workflows []domain.Workflow) error {
	cs.scheduleMu.Lock()
	defer cs.scheduleMu.Unlock()
	for _, id := range cs.entryIDs {
		cs.cron.Remove(id)
	}
	cs.entryIDs = cs.entryIDs[:0]

	for _, j := range jobs {
		job := j
		expr, tzErr := cronExpressionWithValidatedTimezone(job.Cron, job.Timezone)
		if tzErr != nil {
			slog.Warn("skipping cron job with invalid timezone",
				"job_id", job.ID,
				"project_id", job.ProjectID,
				"timezone", job.Timezone,
				"error", tzErr,
			)
			continue
		}
		id, err := cs.cron.AddFunc(expr, func() {
			cs.triggerJob(cs.ctx, job)
		})
		if err != nil {
			return fmt.Errorf("register cron job %s: %w", job.ID, err)
		}
		cs.entryIDs = append(cs.entryIDs, id)
		cs.cacheDriftSchedule(expr)
	}

	for _, wf := range workflows {
		workflow := wf
		expr, tzErr := cronExpressionWithValidatedTimezone(workflow.Cron, workflow.CronTimezone)
		if tzErr != nil {
			slog.Warn("skipping cron workflow with invalid timezone",
				"workflow_id", workflow.ID,
				"project_id", workflow.ProjectID,
				"timezone", workflow.CronTimezone,
				"error", tzErr,
			)
			continue
		}
		id, err := cs.cron.AddFunc(expr, func() {
			cs.triggerWorkflow(cs.ctx, workflow)
		})
		if err != nil {
			return fmt.Errorf("register cron workflow %s: %w", workflow.ID, err)
		}
		cs.entryIDs = append(cs.entryIDs, id)
		cs.cacheDriftSchedule(expr)
	}
	return nil
}

// triggerJob runs the fire the cron timer of a job schedule is due for.
func (cs *CronScheduler) triggerJob(ctx context.Context, job domain.Job) {
	cs.fireJob(ctx, job, cs.timerFire(parseCronSchedule(job.Cron, job.Timezone)))
}

func (cs *CronScheduler) fireJob(ctx context.Context, loaded domain.Job, fire cronFire) {
	job, ok := cs.currentJobForFire(ctx, loaded)
	if !ok {
		return
	}
	// The definition changed after the missed time: that time is not replayed.
	if fire.catchUp && !fire.scheduledAt.After(job.UpdatedAt) {
		return
	}
	cs.startCronJobRun(ctx, job, fire)
}

// currentJobForFire returns the definition a fire must use and whether the
// fire may proceed. A job that was deleted, disabled, paused, or stripped of its
// schedule after the last reload does not fire. A failed lookup keeps the loaded
// definition so a store blip does not drop a due fire.
func (cs *CronScheduler) currentJobForFire(ctx context.Context, loaded domain.Job) (domain.Job, bool) {
	reader, ok := cs.store.(cronJobReader)
	if !ok {
		return loaded, true
	}
	current, err := reader.GetJob(ctx, loaded.ID)
	if err != nil {
		if errors.Is(err, store.ErrJobNotFound) {
			slog.Info("skipping cron fire: job no longer exists", "job_id", loaded.ID, "project_id", loaded.ProjectID)
			cs.recordCronTrigger(ctx, cronStatusSkipped)
			return loaded, false
		}
		slog.Warn("cron fire could not re-read job; using loaded definition", "job_id", loaded.ID, "project_id", loaded.ProjectID, "error", err)
		return loaded, true
	}
	if current == nil {
		return loaded, true
	}
	if current.Paused || !current.Enabled || current.Cron == "" {
		slog.Info("skipping cron fire: schedule is paused, disabled, or removed",
			"job_id", loaded.ID, "project_id", loaded.ProjectID,
			"paused", current.Paused, "enabled", current.Enabled)
		cs.recordCronTrigger(ctx, cronStatusSkipped)
		return loaded, false
	}
	return *current, true
}

func (cs *CronScheduler) recordCronTrigger(ctx context.Context, status string) {
	if cs.metrics != nil {
		cs.metrics.CronTriggers.Add(ctx, 1, metric.WithAttributes(attribute.String("status", status)))
	}
}

// cronJobDecision is what one fire transaction did.
type cronJobDecision struct {
	status   string
	reason   string
	replaced []store.CanceledRun
}

func (cs *CronScheduler) startCronJobRun(ctx context.Context, job domain.Job, fire cronFire) {
	ctx, span := otel.Tracer("strait").Start(ctx, "cron.TriggerJob")
	defer span.End()

	expr, _ := cronExpressionWithValidatedTimezone(job.Cron, job.Timezone)
	if expr == "" {
		expr = job.Cron
	}
	if !fire.catchUp {
		cs.recordCronDrift(ctx, expr)
	}

	fireKey := cronFireKey(job.ID, fire.scheduledAt)
	ttl := cronFireTTL(parseCronSchedule(job.Cron, job.Timezone), fire.scheduledAt, cs.now())
	run := domain.JobRun{
		ID:             uuid.Must(uuid.NewV7()).String(),
		JobID:          job.ID,
		ProjectID:      job.ProjectID,
		Tags:           job.Tags,
		TriggeredBy:    domain.TriggerCron,
		JobVersion:     job.Version,
		JobVersionID:   job.VersionID,
		CreatedBy:      "system:cron",
		ExecutionMode:  job.ExecutionMode,
		QueueName:      job.Queue,
		IdempotencyKey: fireKey,
		Metadata:       cronRunMetadata(fire),
	}

	var decision cronJobDecision
	err := cs.withCronFireTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		var txErr error
		decision, txErr = cs.fireJobInTx(txCtx, tx, &job, &run, ttl)
		return txErr
	})
	if err != nil {
		cs.handleCronJobFireError(ctx, &job, fire, fireKey, ttl, err)
		return
	}
	cs.markHandled(job.ID, fire.scheduledAt)

	switch decision.status {
	case cronStatusDuplicate:
		// Another scheduler, or an earlier load, already decided this fire.
		slog.Debug("cron fire already claimed", "job_id", job.ID, "project_id", job.ProjectID, "fire_key", fireKey)
		return
	case cronStatusSkipped:
		slog.Info("skipping cron fire", "job_id", job.ID, "project_id", job.ProjectID,
			"fire_key", fireKey, "reason", decision.reason)
	case cronStatusError:
		slog.Error("refusing cron fire", "job_id", job.ID, "project_id", job.ProjectID,
			"fire_key", fireKey, "reason", decision.reason)
	default:
		slog.Info("cron run enqueued", "job_id", job.ID, "project_id", job.ProjectID, "run_id", run.ID,
			"scheduled_at", fire.scheduledAt, "catch_up", fire.catchUp)
		if len(decision.replaced) > 0 {
			slog.Info("canceled active runs for cron fire",
				"job_id", job.ID, "canceled", len(decision.replaced), "policy", "cancel_running")
			cs.processCanceledRuns(ctx, job.ID, decision.replaced)
		}
	}
	cs.recordCronTrigger(ctx, decision.status)
}

// fireJobInTx claims the fire and creates its run. A fire that is decided
// without a run returns nil so that its claim commits and nothing replays it;
// an error rolls the claim back so that the next load tries again.
func (cs *CronScheduler) fireJobInTx(
	ctx context.Context,
	tx store.DBTX,
	job *domain.Job,
	run *domain.JobRun,
	ttl time.Duration,
) (cronJobDecision, error) {
	claimed, err := cs.store.TryAcquireCronFire(ctx, job.ProjectID, run.IdempotencyKey, ttl)
	if err != nil {
		return cronJobDecision{}, fmt.Errorf("claim cron fire: %w", err)
	}
	if !claimed {
		return cronJobDecision{status: cronStatusDuplicate}, nil
	}
	// Held to the end of the fire transaction and taken before anything is
	// counted, so two fires cannot both see no active run or the same free quota.
	if tx != nil {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", cronAdmissionLockID(job.ProjectID)); err != nil {
			return cronJobDecision{}, fmt.Errorf("acquire cron admission lock: %w", err)
		}
	}

	switch job.CronOverlapPolicy {
	case "", domain.OverlapPolicyAllow, domain.OverlapPolicyCancelRunning:
	case domain.OverlapPolicySkip:
		active, err := cs.store.CountActiveRunsForJob(ctx, job.ID)
		if err != nil {
			return cronJobDecision{}, fmt.Errorf("count active runs for job: %w", err)
		}
		if active > 0 {
			return cronJobDecision{status: cronStatusSkipped, reason: "job has active runs, policy skip"}, nil
		}
	default:
		return cronJobDecision{status: cronStatusError, reason: "unknown overlap policy " + string(job.CronOverlapPolicy)}, nil
	}

	if err := cs.checkCronAdmission(ctx, job); err != nil {
		if isCronAdmissionLimitError(err) {
			return cronJobDecision{status: cronStatusSkipped, reason: err.Error()}, nil
		}
		return cronJobDecision{}, err
	}
	if err := cs.applyCronRunTiming(ctx, job, run); err != nil {
		return cronJobDecision{}, err
	}

	if tx != nil && cs.queue != nil {
		err = cs.queue.EnqueueInTx(ctx, tx, run)
	} else {
		err = queue.EnqueueWithRetry(ctx, cs.queue, run, queue.DefaultInternalEnqueueRetryConfig())
	}
	if err != nil {
		return cronJobDecision{}, fmt.Errorf("enqueue cron run: %w", err)
	}

	decision := cronJobDecision{status: cronStatusSuccess}
	if job.CronOverlapPolicy == domain.OverlapPolicyCancelRunning {
		// The new run is written first, and a failed cancel keeps it.
		replaced, cancelErr := cs.cancelActiveRunsForReplacement(ctx, job.ID, run.ID,
			"canceled by cron overlap policy: cancel_running")
		if cancelErr != nil {
			slog.Error("failed to cancel active runs for cron fire", "job_id", job.ID, "error", cancelErr)
			cs.recordCronTrigger(ctx, cronStatusError)
		}
		decision.replaced = replaced
	}
	return decision, nil
}

// handleCronJobFireError deals with a rolled back fire. A refused enqueue is a
// decision, so it is claimed; anything else stays unclaimed and is replayed.
func (cs *CronScheduler) handleCronJobFireError(
	ctx context.Context,
	job *domain.Job,
	fire cronFire,
	fireKey string,
	ttl time.Duration,
	err error,
) {
	duplicate := errors.Is(err, domain.ErrIdempotencyConflict)
	if duplicate || isCronAdmissionLimitError(err) {
		cs.recordCronClaim(ctx, job.ProjectID, fireKey, ttl)
		cs.markHandled(job.ID, fire.scheduledAt)
		cs.recordCronTrigger(ctx, cronStatusSkipped)
		slog.Info("skipping cron fire", "job_id", job.ID, "project_id", job.ProjectID,
			"fire_key", fireKey, "reason", err.Error())
		return
	}
	cs.recordCronTrigger(ctx, cronStatusError)
	slog.Error("cron fire failed", "job_id", job.ID, "project_id", job.ProjectID, "fire_key", fireKey, "error", err)
}

// applyCronRunTiming delays a run that fires outside the execution window until
// the window opens, and starts its TTL from that moment.
func (cs *CronScheduler) applyCronRunTiming(ctx context.Context, job *domain.Job, run *domain.JobRun) error {
	now := cs.now()
	startsAt := time.Now()

	if job.ExecutionWindowCron != "" {
		timezone, err := cs.cronWindowTimezone(ctx, job)
		if err != nil {
			return err
		}
		opens, err := domain.ExecutionWindowOpensAt(job.ExecutionWindowCron, timezone, now)
		if err != nil {
			return fmt.Errorf("evaluate execution window: %w", err)
		}
		if opens.After(now) {
			run.ScheduledAt = &opens
			startsAt = opens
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

// cronWindowTimezone matches the API trigger path: the job's time zone, else the
// project's.
func (cs *CronScheduler) cronWindowTimezone(ctx context.Context, job *domain.Job) (string, error) {
	limits, ok := cs.store.(CronAdmissionStore)
	if job.Timezone != "" || !ok {
		return job.Timezone, nil
	}
	scope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return "", fmt.Errorf("scope cron project: %w", err)
	}
	quota, err := limits.GetProjectQuota(ctx, scope)
	if err != nil {
		return "", fmt.Errorf("get cron project timezone: %w", err)
	}
	if quota == nil {
		return "", nil
	}
	return quota.Timezone, nil
}

func (cs *CronScheduler) cancelActiveRunsForReplacement(ctx context.Context, jobID string, replacementRunID string, reason string) ([]store.CanceledRun, error) {
	if s, ok := cs.store.(cronFireCanceler); ok {
		return s.CancelRunsReplacedByCronFire(ctx, jobID, replacementRunID, reason)
	}
	var canceled []store.CanceledRun
	var err error
	if s, ok := cs.store.(cronCancelExceptStore); ok {
		canceled, err = s.CancelActiveRunsForJobExcept(ctx, jobID, replacementRunID, reason)
	} else {
		canceled, err = cs.store.CancelActiveRunsForJob(ctx, jobID, reason)
	}
	if err != nil || len(canceled) == 0 {
		return canceled, err
	}
	parentIDs := lo.Map(canceled, func(run store.CanceledRun, _ int) string { return run.ID })
	if _, err := cs.store.CancelChildRunsByParentIDs(ctx, parentIDs, time.Now(), "parent canceled by cron overlap policy"); err != nil {
		slog.Error("failed to cancel child runs", "job_id", jobID, "error", err)
	}
	return canceled, nil
}

// withCronFireTx runs one fire in a transaction. A store without transactions
// runs it directly with a nil tx.
func (cs *CronScheduler) withCronFireTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	if txer, ok := cs.store.(cronAdmissionTransactioner); ok {
		return txer.WithTx(ctx, fn)
	}
	return fn(ctx, nil)
}

// checkCronAdmission applies project quotas and the job rate limit. The caller
// holds the project's admission lock.
func (cs *CronScheduler) checkCronAdmission(ctx context.Context, job *domain.Job) error {
	limits, ok := cs.store.(CronAdmissionStore)
	if !ok {
		return nil
	}
	return checkCronAdmissionLimits(ctx, limits, job)
}

func checkCronAdmissionLimits(ctx context.Context, limits CronAdmissionStore, job *domain.Job) error {
	scope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return fmt.Errorf("scope cron project: %w", err)
	}
	quota, err := limits.GetProjectQuota(ctx, scope)
	if err != nil {
		return fmt.Errorf("get cron project quota: %w", err)
	}
	if err := checkCronProjectQuota(ctx, limits, job.ProjectID, quota); err != nil {
		return err
	}
	return checkCronJobRateLimit(ctx, limits, job)
}

func checkCronProjectQuota(
	ctx context.Context,
	limits CronAdmissionStore,
	projectID string,
	quota *store.ProjectQuota,
) error {
	if quota == nil {
		return nil
	}
	if err := checkCronProjectQueuedQuota(ctx, limits, projectID, quota.MaxQueuedRuns); err != nil {
		return err
	}
	if err := checkCronProjectExecutingQuota(ctx, limits, projectID, quota.MaxExecutingRuns); err != nil {
		return err
	}
	return checkCronProjectDailyCostQuota(ctx, limits, projectID, quota)
}

func checkCronProjectQueuedQuota(ctx context.Context, limits CronAdmissionStore, projectID string, limit int) error {
	if limit <= 0 {
		return nil
	}
	queuedRuns, err := limits.CountProjectQueuedRuns(ctx, projectID)
	if err != nil {
		return fmt.Errorf("evaluate cron project queued quota: %w", err)
	}
	if queuedRuns >= limit {
		return errCronProjectQueuedQuotaExceeded
	}
	return nil
}

func checkCronProjectExecutingQuota(ctx context.Context, limits CronAdmissionStore, projectID string, limit int) error {
	if limit <= 0 {
		return nil
	}
	activeRuns, err := limits.CountProjectActiveRuns(ctx, projectID)
	if err != nil {
		return fmt.Errorf("evaluate cron project active quota: %w", err)
	}
	if activeRuns >= limit {
		return errCronProjectExecutingQuotaExceeded
	}
	return nil
}

func checkCronProjectDailyCostQuota(
	ctx context.Context,
	limits CronAdmissionStore,
	projectID string,
	quota *store.ProjectQuota,
) error {
	if quota.MaxDailyCostMicrousd <= 0 {
		return nil
	}
	tz := quota.Timezone
	if tz == "" {
		tz = "UTC"
	}
	dailyCost, err := limits.SumProjectDailyCostMicrousd(ctx, projectID, tz)
	if err != nil {
		return fmt.Errorf("evaluate cron project daily cost quota: %w", err)
	}
	if dailyCost >= quota.MaxDailyCostMicrousd {
		return errCronProjectDailyCostQuotaExceeded
	}
	return nil
}

func checkCronJobRateLimit(ctx context.Context, limits CronAdmissionStore, job *domain.Job) error {
	if job.RateLimitMax > 0 && job.RateLimitWindowSecs > 0 {
		since := time.Now().Add(-time.Duration(job.RateLimitWindowSecs) * time.Second)
		runCount, countErr := limits.CountRunsForJobSince(ctx, job.ID, since)
		if countErr != nil {
			return fmt.Errorf("evaluate cron job rate limit: %w", countErr)
		}
		if runCount >= job.RateLimitMax {
			return errCronJobRateLimitExceeded
		}
	}
	return nil
}

func isCronAdmissionLimitError(err error) bool {
	return errors.Is(err, errCronProjectQueuedQuotaExceeded) ||
		errors.Is(err, errCronProjectExecutingQuotaExceeded) ||
		errors.Is(err, errCronProjectDailyCostQuotaExceeded) ||
		errors.Is(err, errCronJobRateLimitExceeded) ||
		errors.Is(err, queue.ErrEnqueueThrottled) ||
		errors.Is(err, usage.ErrOverLimit)
}

// triggerWorkflow runs the fire the cron timer of a workflow schedule is due for.
func (cs *CronScheduler) triggerWorkflow(ctx context.Context, workflow domain.Workflow) {
	cs.fireWorkflow(ctx, workflow, cs.timerFire(parseCronSchedule(workflow.Cron, workflow.CronTimezone)))
}

func (cs *CronScheduler) fireWorkflow(ctx context.Context, loaded domain.Workflow, fire cronFire) {
	workflow, ok := cs.currentWorkflowForFire(ctx, loaded)
	if !ok {
		return
	}
	if fire.catchUp && !fire.scheduledAt.After(workflow.UpdatedAt) {
		return
	}
	cs.startCronWorkflowRun(ctx, workflow, fire)
}

// currentWorkflowForFire is the workflow counterpart of currentJobForFire.
func (cs *CronScheduler) currentWorkflowForFire(ctx context.Context, loaded domain.Workflow) (domain.Workflow, bool) {
	reader, ok := cs.store.(cronWorkflowReader)
	if !ok {
		return loaded, true
	}
	current, err := reader.GetWorkflow(ctx, loaded.ID)
	if err != nil {
		if errors.Is(err, store.ErrWorkflowNotFound) {
			slog.Info("skipping cron fire: workflow no longer exists", "workflow_id", loaded.ID, "project_id", loaded.ProjectID)
			cs.recordCronTrigger(ctx, cronStatusSkipped)
			return loaded, false
		}
		slog.Warn("cron fire could not re-read workflow; using loaded definition", "workflow_id", loaded.ID, "project_id", loaded.ProjectID, "error", err)
		return loaded, true
	}
	if current == nil {
		return loaded, true
	}
	if !current.Enabled || current.Cron == "" {
		slog.Info("skipping cron fire: workflow is disabled or has no schedule",
			"workflow_id", loaded.ID, "project_id", loaded.ProjectID, "enabled", current.Enabled)
		cs.recordCronTrigger(ctx, cronStatusSkipped)
		return loaded, false
	}
	return *current, true
}

func (cs *CronScheduler) startCronWorkflowRun(ctx context.Context, workflow domain.Workflow, fire cronFire) {
	ctx, span := otel.Tracer("strait").Start(ctx, "cron.TriggerWorkflow")
	defer span.End()

	fireKey := cronFireKey(workflow.ID, fire.scheduledAt)
	ttl := cronFireTTL(parseCronSchedule(workflow.Cron, workflow.CronTimezone), fire.scheduledAt, cs.now())
	replay, replayable := cs.store.(cronWorkflowFireStore)
	claimTTL := ttl
	if replayable {
		claimTTL = cronWorkflowFireLease
	}

	claimed, err := cs.store.TryAcquireCronFire(ctx, workflow.ProjectID, fireKey, claimTTL)
	if err != nil {
		slog.Warn("cron fire claim failed", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "fire_key", fireKey, "error", err)
		cs.recordCronTrigger(ctx, cronStatusError)
		return
	}
	if !claimed {
		cs.settleRefusedWorkflowFire(ctx, replay, workflow, fire, fireKey)
		return
	}

	// decided keeps the claim, so the fire is not replayed.
	decided := func() {
		if replayable {
			if err := replay.KeepCronFire(ctx, workflow.ProjectID, fireKey, ttl); err != nil {
				slog.Warn("failed to keep cron fire claim", "workflow_id", workflow.ID, "fire_key", fireKey, "error", err)
				return
			}
		}
		cs.markHandled(workflow.ID, fire.scheduledAt)
	}

	if replayable {
		exists, err := replay.CronWorkflowRunExists(ctx, workflow.ProjectID, workflow.ID, fireKey)
		if err != nil {
			slog.Error("failed to look up cron workflow run", "workflow_id", workflow.ID, "fire_key", fireKey, "error", err)
			cs.recordCronTrigger(ctx, cronStatusError)
			return
		}
		if exists {
			decided()
			return
		}
	}

	expr, _ := cronExpressionWithValidatedTimezone(workflow.Cron, workflow.CronTimezone)
	if expr == "" {
		expr = workflow.Cron
	}
	if !fire.catchUp {
		cs.recordCronDrift(ctx, expr)
	}

	if workflow.SkipIfRunning || workflow.MaxConcurrentRuns > 0 {
		running, err := cs.store.CountRunningWorkflowRuns(ctx, workflow.ID)
		if err != nil {
			slog.Error("failed to count running workflow runs", "workflow_id", workflow.ID, "error", err)
			cs.recordCronTrigger(ctx, cronStatusError)
			return
		}
		overLimit := workflow.MaxConcurrentRuns > 0 && running >= workflow.MaxConcurrentRuns
		if overLimit || (workflow.SkipIfRunning && running > 0) {
			slog.Info("skipping cron workflow trigger because run is active", "workflow_id", workflow.ID, "running", running)
			cs.recordCronTrigger(ctx, cronStatusSkipped)
			decided()
			return
		}
	}

	if _, err := cs.workflowTrigger.TriggerWorkflow(ctx, workflow.ID, workflow.ProjectID, nil, domain.TriggerCron, nil, cronWorkflowTags(fireKey, fire)); err != nil {
		if errors.Is(err, domain.ErrCronFireAlreadyRun) {
			// This fire outlived its claim, and the scheduler that took the
			// claim over created the run.
			slog.Info("cron workflow fire already has its run", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "fire_key", fireKey)
			decided()
			return
		}
		// The count above holds nothing, so another run can have taken the
		// last place by the time this one is written.
		if errors.Is(err, domain.ErrWorkflowRunLimit) {
			slog.Info("skipping cron workflow trigger because run is active", "workflow_id", workflow.ID, "error", err)
			cs.recordCronTrigger(ctx, cronStatusSkipped)
			decided()
			return
		}
		if isCronAdmissionLimitError(err) {
			slog.Info("skipping cron workflow trigger: admission limit exceeded", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "error", err)
			cs.recordCronTrigger(ctx, cronStatusSkipped)
			decided()
			return
		}
		slog.Error("failed to trigger cron workflow", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "error", err)
		cs.recordCronTrigger(ctx, cronStatusError)
		return
	}
	decided()
	cs.recordCronTrigger(ctx, cronStatusSuccess)

	slog.Info("cron workflow triggered", "workflow_id", workflow.ID, "project_id", workflow.ProjectID,
		"scheduled_at", fire.scheduledAt, "catch_up", fire.catchUp)
}

// settleRefusedWorkflowFire marks a fire that another claim holds as handled
// once its run is there. A live claim alone proves nothing: it can be the lease
// of a fire that failed or died, this process's own included, and that time must
// be asked about again until the lease runs out. A time decided without a run is
// asked about again too, and its claim refuses it each time. replay is nil for a
// store whose claim is final when taken.
func (cs *CronScheduler) settleRefusedWorkflowFire(
	ctx context.Context,
	replay cronWorkflowFireStore,
	workflow domain.Workflow,
	fire cronFire,
	fireKey string,
) {
	slog.Debug("cron fire already claimed", "workflow_id", workflow.ID, "project_id", workflow.ProjectID, "fire_key", fireKey)
	if replay != nil {
		exists, err := replay.CronWorkflowRunExists(ctx, workflow.ProjectID, workflow.ID, fireKey)
		if err != nil {
			slog.Warn("failed to look up cron workflow run", "workflow_id", workflow.ID, "fire_key", fireKey, "error", err)
			return
		}
		if !exists {
			return
		}
	}
	cs.markHandled(workflow.ID, fire.scheduledAt)
}

// processCanceledRuns notifies the workflow engine of the runs the cancel_running
// overlap policy canceled. The reaper's orphaned step pass covers a lost notice.
func (cs *CronScheduler) processCanceledRuns(ctx context.Context, jobID string, runs []store.CanceledRun) {
	if cs.workflowCallback != nil {
		for _, cr := range runs {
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

func cronAdmissionLockID(projectID string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte("trigger-limit:"))
	_, _ = h.Write([]byte(projectID))
	return int64(h.Sum64() >> 1)
}

func (cs *CronScheduler) Start() {
	cs.cron.Start()
}

func (cs *CronScheduler) Stop() context.Context {
	return cs.cron.Stop()
}

// recordCronDrift calculates the delta between the expected cron fire time
// and the actual fire time, and records it as a histogram metric.
func (cs *CronScheduler) recordCronDrift(ctx context.Context, cronExpr string) {
	if cs.metrics == nil || cronExpr == "" {
		return
	}
	schedule := cs.getDriftSchedule(cronExpr)
	if schedule == nil {
		return
	}
	now := time.Now()
	// Walk forward from 2 hours ago to find the most recent expected fire time.
	probe := now.Add(-2 * time.Hour)
	expected := schedule.Next(probe)
	for expected.Before(now) {
		prev := expected
		expected = schedule.Next(expected)
		if expected.After(now) {
			cs.metrics.CronDrift.Record(ctx, now.Sub(prev).Seconds())
			return
		}
	}
}

func (cs *CronScheduler) cacheDriftSchedule(cronExpr string) {
	if cronExpr == "" {
		return
	}
	schedule := parseDriftSchedule(cronExpr)
	if schedule == nil {
		return
	}
	cs.driftMu.Lock()
	cs.driftSchedules[cronExpr] = schedule
	cs.driftMu.Unlock()
}

func (cs *CronScheduler) getDriftSchedule(cronExpr string) cron.Schedule {
	cs.driftMu.RLock()
	schedule := cs.driftSchedules[cronExpr]
	cs.driftMu.RUnlock()
	if schedule != nil {
		return schedule
	}

	schedule = parseDriftSchedule(cronExpr)
	if schedule == nil {
		return nil
	}
	cs.driftMu.Lock()
	if cached := cs.driftSchedules[cronExpr]; cached != nil {
		schedule = cached
	} else {
		cs.driftSchedules[cronExpr] = schedule
	}
	cs.driftMu.Unlock()
	return schedule
}

func parseDriftSchedule(cronExpr string) cron.Schedule {
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	schedule, err := parser.Parse(cronExpr)
	if err != nil {
		return nil
	}
	return schedule
}
