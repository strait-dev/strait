package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/sourcegraph/conc/pool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// The leader takes due schedules in batches. One transaction moves a batch to
// its next times, claims the fire keys of its jobs, checks their limits and
// writes their runs, so a leader that dies leaves either all of it or none. A
// workflow run is written by the engine in transactions of its own, so its
// schedule moves only after the fire is decided.

const (
	// cronBatchSize is how many due schedules one transaction takes.
	cronBatchSize = 200
	// cronWorkflowParallelism bounds the workflow runs started at once.
	cronWorkflowParallelism = 8
)

// cronBatchClaimer, cronBatchLimits and cronBatchQueue let a batch cost a few
// statements instead of a few per fire. Without them each fire reads and writes
// for itself.
type cronBatchClaimer interface {
	ClaimCronFires(ctx context.Context, claims []store.CronFireClaim) (map[string]bool, error)
}

type cronBatchLimits interface {
	ScheduleProjectLimits(ctx context.Context, system store.SystemScope, projectIDs []string) (map[string]*store.ProjectQuota, error)
	CountRunsByProjects(ctx context.Context, system store.SystemScope, projectIDs []string) (map[string]store.ProjectRunCounts, error)
	CountRunsForJobsSince(ctx context.Context, system store.SystemScope, windows []store.JobWindow) (map[string]int, error)
	CountActiveRunsForJobs(ctx context.Context, system store.SystemScope, jobIDs, excludeRunIDs []string) (map[string]int, error)
}

type cronBatchQueue interface {
	EnqueueAcceptedBatchInTx(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error
	CheckRunRoutes(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error
	PrepareRoutes(ctx context.Context, routeKeys []string) error
}

// cronLeaderScope is what the leader reads under: it fires the schedules of
// every project.
var cronLeaderScope = store.NewSystemScope("schedule_leader")

// cronJobFire is one job schedule time being fired.
type cronJobFire struct {
	job  domain.Job
	fire cronFire
	key  string
	ttl  time.Duration
	run  *domain.JobRun
	// now is the database clock the fire was taken at.
	now time.Time

	// What the fire transaction did.
	status string
	reason string
	// rejected is set when the time is dropped, and names why in its
	// trigger.rejected event.
	rejected string
	replaced []store.CanceledRun
}

func newCronJobFire(job domain.Job, fire cronFire, now time.Time) *cronJobFire {
	key := cronFireKey(job.ID, fire.scheduledAt)
	return &cronJobFire{
		job:  job,
		fire: fire,
		key:  key,
		now:  now,
		ttl:  cronFireTTL(parseCronSchedule(job.Cron, job.Timezone), fire.scheduledAt, now),
		run: &domain.JobRun{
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
			IdempotencyKey: key,
			Metadata:       cronRunMetadata(fire),
		},
	}
}

type cronScheduledJob struct {
	schedule store.Schedule
	next     time.Time
	fire     *cronJobFire
}

type cronScheduledWorkflow struct {
	schedule store.Schedule
	next     time.Time
	fire     cronFire
	workflow domain.Workflow
}

// cronBatch is what one take of due schedules asks for.
type cronBatch struct {
	now       time.Time
	taken     int
	jobs      []cronScheduledJob
	workflows []cronScheduledWorkflow
	// moves cover the job fires and the schedules with nothing to fire.
	moves []store.ScheduleMove
}

func (b cronBatch) jobFires() []*cronJobFire {
	return lo.Map(b.jobs, func(j cronScheduledJob, _ int) *cronJobFire { return j.fire })
}

// cronShardTaker takes the due schedules of one shard of the projects.
type cronShardTaker interface {
	TakeDueScheduleShard(ctx context.Context, system store.SystemScope, limit, shard, shards int) (store.DueSchedules, error)
}

func (cs *CronScheduler) batchLimit() int {
	if cs.batchSize > 0 {
		return cs.batchSize
	}
	return cronBatchSize
}

// workers is how many fire transactions run at once. A store that cannot take a
// shard fires one at a time.
func (cs *CronScheduler) workers() int {
	if _, ok := cs.store.(cronShardTaker); !ok {
		return 1
	}
	return max(cs.fireWorkers, 1)
}

// FireDue takes one batch of due schedules and fires them. It returns how many
// it took.
func (cs *CronScheduler) FireDue(ctx context.Context) (int, error) {
	return cs.fireDueShard(ctx, 0, 1)
}

// fireDueShard is FireDue for the projects of one shard out of shards.
func (cs *CronScheduler) fireDueShard(ctx context.Context, shard, shards int) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "cron.FireDue")
	defer span.End()

	batch, err := cs.runScheduleBatch(ctx, func(ctx context.Context) (store.DueSchedules, error) {
		if taker, ok := cs.store.(cronShardTaker); ok && shards > 1 {
			return taker.TakeDueScheduleShard(ctx, cronLeaderScope, cs.batchLimit(), shard, shards)
		}
		return cs.store.TakeDueSchedules(ctx, cronLeaderScope, cs.batchLimit())
	})
	switch {
	case err == nil:
		cs.reportJobFires(ctx, batch.jobFires())
	case len(batch.jobs) == 0 || ctx.Err() != nil:
		return 0, fmt.Errorf("fire due schedules: %w", err)
	default:
		cs.fireApart(ctx, batch.jobs, batch.now, err)
	}
	if batch.taken > 0 {
		span.SetAttributes(attribute.Int("schedules", batch.taken))
		cronMetrics.batchSize.Record(ctx, int64(batch.taken))
	}
	cs.fireWorkflows(ctx, batch)
	return batch.taken, nil
}

// runScheduleBatch fires the schedules take returns. A transaction that finds a
// queue route not set up is rolled back and run again once it is, so a fire
// never holds its transaction while it waits for a second connection. The batch
// is returned with an error too, for the caller to take it apart.
func (cs *CronScheduler) runScheduleBatch(
	ctx context.Context,
	take func(context.Context) (store.DueSchedules, error),
) (cronBatch, error) {
	for {
		batch, err := cs.runFireTx(ctx, take)
		var unprepared *queue.UnpreparedRoutesError
		if !errors.As(err, &unprepared) {
			return batch, err
		}
		routes, ok := cs.queue.(cronBatchQueue)
		if !ok {
			return batch, err
		}
		cronMetrics.routeRetries.Add(ctx, 1)
		trace.SpanFromContext(ctx).AddEvent("cron.prepare_routes",
			trace.WithAttributes(attribute.Int("routes", len(unprepared.RouteKeys))))
		if err := routes.PrepareRoutes(ctx, unprepared.RouteKeys); err != nil {
			return batch, err
		}
	}
}

// runFireTx runs one fire transaction over the schedules take returns.
func (cs *CronScheduler) runFireTx(
	ctx context.Context,
	take func(context.Context) (store.DueSchedules, error),
) (batch cronBatch, err error) {
	err = cs.withCronFireTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		due, err := take(txCtx)
		if err != nil {
			return err
		}
		batch = cs.planBatch(due)
		if err := cs.store.MoveSchedules(txCtx, batch.moves); err != nil {
			return err
		}
		if len(batch.jobs) == 0 {
			return nil
		}
		crashpoint.Hit(crashpoint.SchedulerAfterScheduleAdvance)
		if err := cs.fireJobsInTx(txCtx, tx, batch.jobFires()); err != nil {
			return err
		}
		crashpoint.Hit(crashpoint.SchedulerBeforeFireCommit)
		return nil
	})
	return batch, err
}

// fireApart handles a batch whose transaction failed: it halves the batch until
// the fire that was refused stands alone, so the others still fire.
func (cs *CronScheduler) fireApart(ctx context.Context, jobs []cronScheduledJob, now time.Time, failure error) {
	if len(jobs) == 1 {
		cs.settleFailedSchedule(ctx, jobs[0], now, failure)
		return
	}
	cronMetrics.fallbacks.Add(ctx, 1)
	trace.SpanFromContext(ctx).AddEvent("cron.batch_split", trace.WithAttributes(attribute.Int("schedules", len(jobs))))
	slog.Warn("schedule batch failed; firing it in halves", "schedules", len(jobs), "error", failure)

	for _, half := range [][]cronScheduledJob{jobs[:len(jobs)/2], jobs[len(jobs)/2:]} {
		if ctx.Err() != nil {
			return
		}
		keys := lo.Map(half, func(j cronScheduledJob, _ int) store.ScheduleKey { return j.schedule.Key })
		batch, err := cs.runScheduleBatch(ctx, func(ctx context.Context) (store.DueSchedules, error) {
			return cs.store.TakeSchedules(ctx, cronLeaderScope, keys)
		})
		switch {
		case err == nil:
			cs.reportJobFires(ctx, batch.jobFires())
		case len(batch.jobs) == 0:
			slog.Warn("could not retake schedules; they stay due", "schedules", len(half), "error", err)
		default:
			cs.fireApart(ctx, batch.jobs, batch.now, err)
		}
	}
}

// settleFailedSchedule moves the schedule of a fire whose transaction failed.
func (cs *CronScheduler) settleFailedSchedule(ctx context.Context, job cronScheduledJob, now time.Time, failure error) {
	move := advancedSchedule(job.schedule, job.next)
	if !cs.settleFailedJobFire(ctx, job.fire, failure) {
		move = deferredSchedule(job.schedule, now, job.next)
		cronMetrics.deferred.Add(ctx, 1)
	}
	if err := cs.store.MoveSchedules(ctx, []store.ScheduleMove{move}); err != nil {
		slog.Warn("could not move schedule; it stays due", "job_id", job.fire.job.ID, "error", err)
	}
}

// planBatch reads each due schedule and sorts it into fires and plain moves.
func (cs *CronScheduler) planBatch(due store.DueSchedules) cronBatch {
	batch := cronBatch{now: due.Now, taken: len(due.Schedules)}
	for _, s := range due.Schedules {
		// A suspended project keeps its watermark: the missed time is caught up
		// when it comes back.
		if s.ProjectBlocked {
			watermark := s.Watermark()
			batch.moves = append(batch.moves, store.ScheduleMove{
				Key: s.Key, Seen: s.NextFireAt, Next: due.Now.Add(cronRetryMax), PendingSince: &watermark,
			})
			continue
		}
		expr, timezone, changed, active := scheduleDefinition(s)
		if !active {
			batch.moves = append(batch.moves, advancedSchedule(s, cronNever))
			continue
		}
		schedule := parseCronSchedule(expr, timezone)
		if schedule == nil {
			slog.Warn("schedule cannot be read; it does not fire until it changes",
				"kind", s.Key.Kind, "target_id", s.Key.TargetID, "project_id", s.ProjectID,
				"cron", expr, "timezone", timezone)
			batch.moves = append(batch.moves, advancedSchedule(s, cronNever))
			continue
		}
		plan := planSchedule(schedule, s.Watermark(), changed, due.Now)
		switch {
		case !plan.fires:
			batch.moves = append(batch.moves, advancedSchedule(s, plan.next))
		case s.Key.Kind == store.ScheduleKindJob:
			batch.moves = append(batch.moves, advancedSchedule(s, plan.next))
			batch.jobs = append(batch.jobs, cronScheduledJob{
				schedule: s, next: plan.next, fire: newCronJobFire(*s.Job, plan.fire, due.Now),
			})
		case cs.workflowTrigger == nil:
			batch.moves = append(batch.moves, advancedSchedule(s, plan.next))
		default:
			batch.workflows = append(batch.workflows, cronScheduledWorkflow{
				schedule: s, next: plan.next, fire: plan.fire, workflow: *s.Workflow,
			})
		}
	}
	return batch
}

// scheduleDefinition returns the expression of a schedule, its time zone, when
// the definition last changed and whether it may fire at all.
func scheduleDefinition(s store.Schedule) (expr, timezone string, changed time.Time, active bool) {
	switch {
	case s.Key.Kind == store.ScheduleKindJob && s.Job != nil:
		job := s.Job
		return job.Cron, job.Timezone, job.UpdatedAt, job.Enabled && !job.Paused && job.Cron != ""
	case s.Key.Kind == store.ScheduleKindWorkflow && s.Workflow != nil:
		workflow := s.Workflow
		return workflow.Cron, workflow.CronTimezone, workflow.UpdatedAt, workflow.Enabled && workflow.Cron != ""
	default:
		return "", "", time.Time{}, false
	}
}

// fireWorkflows starts the workflow runs of a batch and then moves their
// schedules. A process that dies in between leaves the schedules due; the claim
// and the one run per fire key keep the retry from starting a second run.
func (cs *CronScheduler) fireWorkflows(ctx context.Context, batch cronBatch) {
	if len(batch.workflows) == 0 {
		return
	}
	workers := pool.NewWithResults[store.ScheduleMove]().WithMaxGoroutines(cronWorkflowParallelism)
	for _, scheduled := range batch.workflows {
		workers.Go(func() store.ScheduleMove {
			if cs.startCronWorkflowRun(ctx, scheduled.workflow, scheduled.fire, batch.now) {
				return advancedSchedule(scheduled.schedule, scheduled.next)
			}
			cronMetrics.deferred.Add(ctx, 1)
			return deferredSchedule(scheduled.schedule, batch.now, scheduled.next)
		})
	}
	if err := cs.store.MoveSchedules(ctx, workers.Wait()); err != nil {
		slog.Warn("could not move workflow schedules; they stay due", "error", err)
	}
}

// fireJobsInTx decides job fires in the transaction bound to ctx and writes
// their runs. A fire decided without a run keeps its claim; an error rolls the
// claims back, so the times stay undecided.
func (cs *CronScheduler) fireJobsInTx(ctx context.Context, tx store.DBTX, fires []*cronJobFire) error {
	open, err := cs.claimCronJobFires(ctx, fires)
	if err != nil || len(open) == 0 {
		return err
	}
	if err := lockCronAdmission(ctx, tx, open); err != nil {
		return err
	}
	limits, err := cs.readCronLimits(ctx, open)
	if err != nil {
		return err
	}
	starting := make([]*cronJobFire, 0, len(open))
	for _, f := range open {
		start, err := cs.admitCronFire(ctx, limits, f)
		if err != nil {
			return err
		}
		if start {
			starting = append(starting, f)
		}
	}
	if err := runs.PublishRejections(ctx, tx, droppedCronFires(open)...); err != nil {
		return err
	}
	if err := cs.createCronRuns(ctx, tx, starting); err != nil {
		return err
	}
	return cs.cancelReplaced(ctx, tx, starting)
}

// claimCronJobFires claims the fire keys and returns the fires this transaction
// has to decide. The others were decided before.
func (cs *CronScheduler) claimCronJobFires(ctx context.Context, fires []*cronJobFire) ([]*cronJobFire, error) {
	claimed := make(map[string]bool, len(fires))
	if claimer, ok := cs.store.(cronBatchClaimer); ok && len(fires) > 1 {
		var err error
		claimed, err = claimer.ClaimCronFires(ctx, lo.Map(fires, func(f *cronJobFire, _ int) store.CronFireClaim {
			return store.CronFireClaim{ProjectID: f.job.ProjectID, Key: f.key, TTL: f.ttl}
		}))
		if err != nil {
			return nil, fmt.Errorf("claim cron fires: %w", err)
		}
	} else {
		for _, f := range fires {
			ok, err := cs.store.TryAcquireCronFire(ctx, f.job.ProjectID, f.key, f.ttl)
			if err != nil {
				return nil, fmt.Errorf("claim cron fire: %w", err)
			}
			claimed[f.key] = ok
		}
	}
	open := make([]*cronJobFire, 0, len(fires))
	for _, f := range fires {
		if !claimed[f.key] {
			f.status = cronStatusDuplicate
			continue
		}
		open = append(open, f)
	}
	return open, nil
}

// lockCronAdmission takes the admission lock of every project in the batch, in
// order, before anything is counted, so two fire transactions cannot both see no
// active run or the same free quota.
func lockCronAdmission(ctx context.Context, tx store.DBTX, fires []*cronJobFire) error {
	if tx == nil {
		return nil
	}
	err := store.LockProjectsAdmission(ctx, tx, lo.Map(fires, func(f *cronJobFire, _ int) string { return f.job.ProjectID }))
	if err != nil {
		return fmt.Errorf("acquire cron admission lock: %w", err)
	}
	return nil
}

// cronLimits answers the limit reads of one fire transaction from what was read
// for the whole batch, and counts the runs the batch adds. It has no WithTx, so
// runs.Admission checks it inside the caller's transaction.
type cronLimits struct {
	// admission is nil for a store without limits.
	admission CronAdmissionStore
	jobs      CronStore

	quotas    map[string]*store.ProjectQuota
	queued    map[string]int
	executing map[string]int
	recent    map[string]int
	active    map[string]int
	cost      map[string]int64
}

var _ runs.AdmissionStore = (*cronLimits)(nil)

// readCronLimits reads the limits of the fires, in one statement per kind of
// limit when the store can.
func (cs *CronScheduler) readCronLimits(ctx context.Context, fires []*cronJobFire) (*cronLimits, error) {
	limits := &cronLimits{
		jobs:   cs.store,
		quotas: map[string]*store.ProjectQuota{}, queued: map[string]int{}, executing: map[string]int{},
		recent: map[string]int{}, active: map[string]int{}, cost: map[string]int64{},
	}
	limits.admission, _ = cs.store.(CronAdmissionStore)
	batched, ok := cs.store.(cronBatchLimits)
	if !ok {
		return limits, nil
	}

	projectIDs := lo.Uniq(lo.Map(fires, func(f *cronJobFire, _ int) string { return f.job.ProjectID }))
	quotas, err := batched.ScheduleProjectLimits(ctx, cronLeaderScope, projectIDs)
	if err != nil {
		return nil, fmt.Errorf("get cron project quota: %w", err)
	}
	for _, projectID := range projectIDs {
		limits.quotas[projectID] = quotas[projectID]
	}

	counted := lo.Filter(projectIDs, func(id string, _ int) bool {
		q := quotas[id]
		return q != nil && (q.MaxQueuedRuns > 0 || q.MaxExecutingRuns > 0)
	})
	if len(counted) > 0 {
		counts, err := batched.CountRunsByProjects(ctx, cronLeaderScope, counted)
		if err != nil {
			return nil, fmt.Errorf("evaluate cron project quotas: %w", err)
		}
		for _, id := range counted {
			limits.queued[id], limits.executing[id] = counts[id].Queued, counts[id].Executing
		}
	}

	var windows []store.JobWindow
	var skipping []string
	for _, f := range fires {
		if f.job.RateLimitMax > 0 && f.job.RateLimitWindowSecs > 0 {
			windows = append(windows, store.JobWindow{
				JobID: f.job.ID, Window: time.Duration(f.job.RateLimitWindowSecs) * time.Second,
			})
		}
		if f.job.CronOverlapPolicy == domain.OverlapPolicySkip {
			skipping = append(skipping, f.job.ID)
		}
	}
	if len(windows) > 0 {
		recent, err := batched.CountRunsForJobsSince(ctx, cronLeaderScope, windows)
		if err != nil {
			return nil, fmt.Errorf("evaluate cron job rate limits: %w", err)
		}
		for _, w := range windows {
			limits.recent[w.JobID] = recent[w.JobID]
		}
	}
	if len(skipping) > 0 {
		active, err := batched.CountActiveRunsForJobs(ctx, cronLeaderScope, skipping, nil)
		if err != nil {
			return nil, fmt.Errorf("count active runs for job: %w", err)
		}
		for _, id := range skipping {
			limits.active[id] = active[id]
		}
	}
	return limits, nil
}

// cached returns the value read for key, reading it once when it is not there.
func cached[V any](values map[string]V, key string, read func() (V, error)) (V, error) {
	if value, ok := values[key]; ok {
		return value, nil
	}
	value, err := read()
	if err == nil {
		values[key] = value
	}
	return value, err
}

func (l *cronLimits) quota(ctx context.Context, projectID string) (*store.ProjectQuota, error) {
	return cached(l.quotas, projectID, func() (*store.ProjectQuota, error) {
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			return nil, fmt.Errorf("scope cron project: %w", err)
		}
		return l.admission.GetProjectQuota(ctx, scope)
	})
}

func (l *cronLimits) activeRuns(ctx context.Context, jobID string) (int, error) {
	return cached(l.active, jobID, func() (int, error) { return l.jobs.CountActiveRunsForJob(ctx, jobID) })
}

// CountProjectQueuedRuns implements runs.AdmissionStore.
func (l *cronLimits) CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error) {
	return cached(l.queued, projectID, func() (int, error) { return l.admission.CountProjectQueuedRuns(ctx, projectID) })
}

// CountProjectActiveRuns implements runs.AdmissionStore.
func (l *cronLimits) CountProjectActiveRuns(ctx context.Context, projectID string) (int, error) {
	return cached(l.executing, projectID, func() (int, error) { return l.admission.CountProjectActiveRuns(ctx, projectID) })
}

// CountRunsForJobSince implements runs.AdmissionStore.
func (l *cronLimits) CountRunsForJobSince(ctx context.Context, jobID string, since time.Time) (int, error) {
	return cached(l.recent, jobID, func() (int, error) { return l.admission.CountRunsForJobSince(ctx, jobID, since) })
}

// SumProjectDailyCostMicrousd implements runs.AdmissionStore.
func (l *cronLimits) SumProjectDailyCostMicrousd(ctx context.Context, projectID, timezone string) (int64, error) {
	return cached(l.cost, projectID, func() (int64, error) {
		return l.admission.SumProjectDailyCostMicrousd(ctx, projectID, timezone)
	})
}

// admitted counts a run the batch is about to add against the later checks.
func (l *cronLimits) admitted(job *domain.Job) {
	if n, ok := l.queued[job.ProjectID]; ok {
		l.queued[job.ProjectID] = n + 1
	}
	if n, ok := l.recent[job.ID]; ok {
		l.recent[job.ID] = n + 1
	}
}

// admitCronFire applies the overlap policy and the limits to a claimed fire and
// reports whether it gets a run.
func (cs *CronScheduler) admitCronFire(ctx context.Context, limits *cronLimits, f *cronJobFire) (bool, error) {
	job := &f.job
	switch job.CronOverlapPolicy {
	case "", domain.OverlapPolicyAllow, domain.OverlapPolicyCancelRunning:
	case domain.OverlapPolicySkip:
		active, err := limits.activeRuns(ctx, job.ID)
		if err != nil {
			return false, fmt.Errorf("count active runs for job: %w", err)
		}
		if active > 0 {
			f.status, f.reason = cronStatusSkipped, "job has active runs, policy skip"
			f.rejected = domain.RejectedOverlapSkip
			return false, nil
		}
	default:
		f.status, f.reason = cronStatusError, "unknown overlap policy "+string(job.CronOverlapPolicy)
		f.rejected = domain.RejectedRefused
		return false, nil
	}

	var quota *store.ProjectQuota
	if limits.admission != nil {
		var err error
		if quota, err = limits.quota(ctx, job.ProjectID); err != nil {
			return false, fmt.Errorf("get cron project quota: %w", err)
		}
		err = checkCronLimits(ctx, limits, job, quota)
		if errors.Is(err, runs.ErrLimitReached) {
			f.status, f.reason = cronStatusSkipped, err.Error()
			f.rejected = cronRejectReason(err)
			return false, nil
		}
		if err != nil {
			return false, err
		}
		limits.admitted(job)
	}

	// The job's time zone, else the project's, as the API trigger path does.
	timezone := job.Timezone
	if timezone == "" && quota != nil {
		timezone = quota.Timezone
	}
	if err := cs.applyCronRunTiming(job, f.run, timezone, f.now); err != nil {
		return false, err
	}
	return true, nil
}

// droppedCronFires returns the rejections of the fires decided without a run.
func droppedCronFires(fires []*cronJobFire) []runs.Rejection {
	return lo.FilterMap(fires, func(f *cronJobFire, _ int) (runs.Rejection, bool) {
		return jobFireRejection(f, f.rejected), f.rejected != ""
	})
}

func jobFireRejection(f *cronJobFire, reason string) runs.Rejection {
	return runs.Rejection{ProjectID: f.job.ProjectID, TriggerRejection: domain.TriggerRejection{
		TargetType: domain.RejectedTargetJob, TargetID: f.job.ID, Reason: reason, FireKey: f.key,
	}}
}

// checkCronLimits holds a fire to the limits every trigger source is held to.
func checkCronLimits(ctx context.Context, limits runs.AdmissionStore, job *domain.Job, quota *store.ProjectQuota) error {
	admission := runs.Admission{Store: limits}
	if err := admission.CheckCostBudget(ctx, job.ProjectID, quota); err != nil {
		return err
	}
	return admission.Guard(ctx, job, quota, func(context.Context, store.DBTX) error { return nil })
}

// cronRunBatch gathers the runs Runs.trigger asks the queue for, to write them
// together. A refusal therefore surfaces from that write and fails the whole
// batch.
type cronRunBatch struct {
	queue.Queue
	runs []*domain.JobRun
}

func (b *cronRunBatch) EnqueueInTx(_ context.Context, _ store.DBTX, run *domain.JobRun) error {
	b.runs = append(b.runs, run)
	return nil
}

func (cs *CronScheduler) createCronRuns(ctx context.Context, tx store.DBTX, fires []*cronJobFire) error {
	target := cs.queue
	batcher, canBatch := cs.queue.(cronBatchQueue)
	batched := canBatch && tx != nil && len(fires) > 1
	// A single fire is enqueued for itself, which would set up a missing route
	// from inside the transaction.
	if canBatch && tx != nil && !batched {
		for _, f := range fires {
			if err := batcher.CheckRunRoutes(ctx, tx, []*domain.JobRun{f.run}); err != nil {
				return err
			}
		}
	}
	collected := &cronRunBatch{Queue: cs.queue}
	if batched {
		target = collected
	}
	for _, f := range fires {
		if err := triggerAcceptedRun(ctx, target, tx, f.run); err != nil {
			return fmt.Errorf("enqueue cron run: %w", err)
		}
		f.status = cronStatusSuccess
	}
	if !batched {
		return nil
	}
	if err := batcher.EnqueueAcceptedBatchInTx(ctx, tx, collected.runs); err != nil {
		return fmt.Errorf("enqueue cron runs: %w", err)
	}
	return nil
}

// cancelReplaced applies cancel_running after the new runs are written. A failed
// cancel keeps the new run.
func (cs *CronScheduler) cancelReplaced(ctx context.Context, tx store.DBTX, fires []*cronJobFire) error {
	replacing := lo.Filter(fires, func(f *cronJobFire, _ int) bool {
		return f.job.CronOverlapPolicy == domain.OverlapPolicyCancelRunning
	})
	// One read finds the jobs that have anything to cancel.
	if batched, ok := cs.store.(cronBatchLimits); ok && tx != nil && len(replacing) > 1 {
		others, err := batched.CountActiveRunsForJobs(ctx, cronLeaderScope,
			lo.Map(replacing, func(f *cronJobFire, _ int) string { return f.job.ID }),
			lo.Map(replacing, func(f *cronJobFire, _ int) string { return f.run.ID }))
		if err != nil {
			return fmt.Errorf("count runs to replace: %w", err)
		}
		replacing = lo.Filter(replacing, func(f *cronJobFire, _ int) bool { return others[f.job.ID] > 0 })
	}
	for _, f := range replacing {
		replaced, err := cs.cancelActiveRunsForReplacement(ctx, f.job.ID, f.run.ID,
			"canceled by cron overlap policy: cancel_running")
		if err != nil {
			slog.Error("failed to cancel active runs for cron fire", "job_id", f.job.ID, "error", err)
			cs.recordCronTrigger(ctx, cronStatusError)
		}
		f.replaced = replaced
	}
	return nil
}

// reportJobFires logs and counts what a committed fire transaction did.
func (cs *CronScheduler) reportJobFires(ctx context.Context, fires []*cronJobFire) {
	for _, f := range fires {
		job := &f.job
		switch f.status {
		case cronStatusDuplicate:
			// An earlier leader already decided this time.
			slog.Debug("cron fire already claimed", "job_id", job.ID, "project_id", job.ProjectID, "fire_key", f.key)
			continue
		case cronStatusSkipped:
			slog.Info("skipping cron fire", "job_id", job.ID, "project_id", job.ProjectID,
				"fire_key", f.key, "reason", f.reason)
		case cronStatusError:
			slog.Error("refusing cron fire", "job_id", job.ID, "project_id", job.ProjectID,
				"fire_key", f.key, "reason", f.reason)
		default:
			slog.Info("cron run enqueued", "job_id", job.ID, "project_id", job.ProjectID, "run_id", f.run.ID,
				"scheduled_at", f.fire.scheduledAt, "catch_up", f.fire.catchUp)
			if len(f.replaced) > 0 {
				slog.Info("canceled active runs for cron fire",
					"job_id", job.ID, "canceled", len(f.replaced), "policy", "cancel_running")
				cs.processCanceledRuns(ctx, job.ID, f.replaced)
			}
		}
		cs.recordCronDrift(ctx, f.fire)
		cs.recordCronTrigger(ctx, f.status)
	}
}
