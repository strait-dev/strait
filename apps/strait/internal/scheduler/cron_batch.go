package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
)

// The leader takes due schedules in batches. One transaction moves a batch to
// its next times, claims the fire keys of its jobs, checks their limits and
// writes their runs, so a leader that dies leaves either all of it or none. A
// pipeline run is written by the engine in transactions of its own, so its
// schedule moves only after the fire is decided.

const (
	// cronBatchSize is how many due schedules one transaction takes.
	cronBatchSize = 200
)

// cronLeaderScope is what the leader reads under: it fires the schedules of
// every project.
var cronLeaderScope = store.NewSystemScope("schedule_leader")

// cronJobFire is one job schedule time being fired.
type cronJobFire struct {
	job  domain.Job
	fire cronFire
	key  string
	ttl  time.Duration
	run  domain.JobRun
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

func newCronJobFire(job *domain.Job, fire cronFire, now time.Time) *cronJobFire {
	f := &cronJobFire{}
	f.init(job, parseCronSchedule(job.Cron, job.Timezone), fire, now)
	return f
}

// init fills one job fire from its schedule and already parsed expression.
func (f *cronJobFire) init(job *domain.Job, schedule cron.Schedule, fire cronFire, now time.Time) {
	runID, key, scheduledAtText := cronJobFireIdentity(job.ID, fire.scheduledAt)
	f.job = *job
	f.fire = fire
	f.key = key
	f.now = now
	f.ttl = cronFireTTL(schedule, fire.scheduledAt, now)
	f.run = domain.JobRun{
		ID:             runID,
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
		Metadata:       cronRunMetadataAt(fire, scheduledAtText),
	}
}

type cronScheduledJob struct {
	schedule store.Schedule
	next     time.Time
	fire     cronJobFire
}

type cronScheduledPipeline struct {
	schedule store.Schedule
	next     time.Time
	fire     cronFire
	pipeline *domain.Pipeline
}

// cronBatch is what one take of due schedules asks for.
type cronBatch struct {
	now       time.Time
	taken     int
	jobs      []cronScheduledJob
	pipelines []cronScheduledPipeline
	// moves cover the job fires and the schedules with nothing to fire.
	moves []store.ScheduleMove
}

func (b cronBatch) jobFires() []*cronJobFire {
	fires := make([]*cronJobFire, len(b.jobs))
	for i := range b.jobs {
		fires[i] = &b.jobs[i].fire
	}
	return fires
}

func (cs *CronScheduler) batchLimit() int {
	if cs.batchSize > 0 {
		return cs.batchSize
	}
	return cronBatchSize
}

// workers is how many fire transactions run at once.
func (cs *CronScheduler) workers() int {
	return max(cs.fireWorkers, 1)
}

// takeFireSlot waits for one of the connections the fire workers may hold. The
// caller gives it back, and holds no other while it waits.
func (cs *CronScheduler) takeFireSlot(ctx context.Context) (release func(), err error) {
	select {
	case cs.fireSlots <- struct{}{}:
		return func() { <-cs.fireSlots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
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
		if shards > 1 {
			return cs.store.TakeDueScheduleShard(ctx, cronLeaderScope, cs.batchLimit(), shard, shards)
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
	cs.firePipelines(ctx, batch)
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
		cronMetrics.routeRetries.Add(ctx, 1)
		trace.SpanFromContext(ctx).AddEvent("cron.prepare_routes",
			trace.WithAttributes(attribute.Int("routes", len(unprepared.RouteKeys))))
		if err := cs.queue.PrepareRoutes(ctx, unprepared.RouteKeys); err != nil {
			return batch, err
		}
	}
}

// runFireTx runs one fire transaction over the schedules take returns.
func (cs *CronScheduler) runFireTx(
	ctx context.Context,
	take func(context.Context) (store.DueSchedules, error),
) (batch cronBatch, err error) {
	release, err := cs.takeFireSlot(ctx)
	if err != nil {
		return batch, err
	}
	defer release()
	err = cs.store.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		due, err := take(txCtx)
		if err != nil {
			return err
		}
		batch = cs.planBatch(due)
		traceJobFires(txCtx, batch.jobs)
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

// traceJobFires starts a trace for each fire and stores it with the run. A fire is the start of its run, as a
// request is, so the runs of one batch do not share the trace of the pass that fired them; they link to it.
func traceJobFires(ctx context.Context, jobs []cronScheduledJob) {
	for i := range jobs {
		run := &jobs[i].fire.run
		run.Metadata = withNewRunTrace(ctx, "cron.FireJob", run.Metadata)
	}
}

// fireApart handles a batch whose transaction failed: it halves the batch until
// the fire that was refused stands alone, so the others still fire.
func (cs *CronScheduler) fireApart(ctx context.Context, jobs []cronScheduledJob, now time.Time, failure error) {
	if len(jobs) == 1 {
		cs.settleFailedSchedule(ctx, &jobs[0], now, failure)
		return
	}
	cronMetrics.fallbacks.Add(ctx, 1)
	trace.SpanFromContext(ctx).AddEvent("cron.batch_split", trace.WithAttributes(attribute.Int("schedules", len(jobs))))
	slog.Warn("schedule batch failed; firing it in halves", "schedules", len(jobs), "error", failure)

	for _, half := range [][]cronScheduledJob{jobs[:len(jobs)/2], jobs[len(jobs)/2:]} {
		if ctx.Err() != nil {
			return
		}
		keys := make([]store.ScheduleKey, len(half))
		for i := range half {
			keys[i] = half[i].schedule.Key
		}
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
func (cs *CronScheduler) settleFailedSchedule(
	ctx context.Context,
	job *cronScheduledJob,
	now time.Time,
	failure error,
) {
	move := advancedSchedule(job.schedule, job.next)
	if !cs.settleFailedJobFire(ctx, &job.fire, failure) {
		move = deferredSchedule(job.schedule, now, job.next)
		cronMetrics.deferred.Add(ctx, 1)
	}
	if err := cs.store.MoveSchedules(ctx, []store.ScheduleMove{move}); err != nil {
		slog.Warn("could not move schedule; it stays due", "job_id", job.fire.job.ID, "error", err)
	}
}

// planBatch reads each due schedule and sorts it into fires and plain moves.
//
//nolint:gocognit,gocyclo,cyclop,maintidx // plan, schedule state and owned batch slices stay together
func (cs *CronScheduler) planBatch(due store.DueSchedules) cronBatch {
	jobCount, pipelineCount := 0, 0
	for _, s := range due.Schedules {
		switch {
		case s.Key.Kind == store.ScheduleKindJob && s.Job != nil:
			jobCount++
		case s.Key.Kind == store.ScheduleKindPipeline && s.Pipeline != nil:
			pipelineCount++
		}
	}
	batch := cronBatch{
		now:       due.Now,
		taken:     len(due.Schedules),
		jobs:      make([]cronScheduledJob, 0, jobCount),
		pipelines: make([]cronScheduledPipeline, 0, pipelineCount),
		moves:     make([]store.ScheduleMove, 0, len(due.Schedules)),
	}
	var (
		haveSchedule bool
		lastExpr     string
		lastTimezone string
		lastSchedule cron.Schedule
	)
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
		schedule := lastSchedule
		if !haveSchedule || expr != lastExpr || timezone != lastTimezone {
			schedule = parseCronSchedule(expr, timezone)
			haveSchedule, lastExpr, lastTimezone, lastSchedule = true, expr, timezone, schedule
		}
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
			batch.jobs = append(batch.jobs, cronScheduledJob{schedule: s, next: plan.next})
			batch.jobs[len(batch.jobs)-1].fire.init(s.Job, schedule, plan.fire, due.Now)
		case cs.pipelineTrigger == nil:
			batch.moves = append(batch.moves, advancedSchedule(s, plan.next))
		default:
			batch.pipelines = append(batch.pipelines, cronScheduledPipeline{
				schedule: s, next: plan.next, fire: plan.fire, pipeline: s.Pipeline,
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
	case s.Key.Kind == store.ScheduleKindPipeline && s.Pipeline != nil:
		pipeline := s.Pipeline
		return pipeline.Cron, pipeline.CronTimezone, pipeline.UpdatedAt, pipeline.Enabled && pipeline.Cron != ""
	default:
		return "", "", time.Time{}, false
	}
}

// firePipelines starts the pipeline runs of a batch and then moves their
// schedules. A process that dies in between leaves the schedules due; the claim
// and the one run per fire key keep the retry from starting a second run.
func (cs *CronScheduler) firePipelines(ctx context.Context, batch cronBatch) {
	if len(batch.pipelines) == 0 {
		return
	}
	moves := make([]store.ScheduleMove, len(batch.pipelines))
	fanOut(ctx, cs.workers(), "fire pipeline", len(batch.pipelines), func(ctx context.Context, i int) {
		scheduled := &batch.pipelines[i]
		release, err := cs.takeFireSlot(ctx)
		if err == nil {
			defer release()
			if cs.startCronPipelineRun(ctx, *scheduled.pipeline, scheduled.fire, batch.now) {
				moves[i] = advancedSchedule(scheduled.schedule, scheduled.next)
				return
			}
		}
		cronMetrics.deferred.Add(ctx, 1)
		moves[i] = deferredSchedule(scheduled.schedule, batch.now, scheduled.next)
	})
	if err := cs.store.MoveSchedules(ctx, moves); err != nil {
		slog.Warn("could not move pipeline schedules; they stay due", "error", err)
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
	return cs.cancelReplaced(ctx, starting)
}

// claimCronJobFires claims the fire keys and returns the fires this transaction
// has to decide. The others were decided before.
func (cs *CronScheduler) claimCronJobFires(ctx context.Context, fires []*cronJobFire) ([]*cronJobFire, error) {
	claimed := make(map[string]bool, len(fires))
	if len(fires) > 1 {
		var err error
		claimed, err = cs.store.ClaimCronFires(ctx, lo.Map(fires, func(f *cronJobFire, _ int) store.CronFireClaim {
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
	store CronStore

	quotas    map[string]*store.ProjectQuota
	queued    map[string]int
	executing map[string]int
	recent    map[string]int
	active    map[string]int
	cost      map[string]int64
}

var _ runs.AdmissionStore = (*cronLimits)(nil)

// readCronLimits reads the limits of the fires, in one statement per kind of
// limit.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // usage admission reads stay whole: one block per kind of limit
func (cs *CronScheduler) readCronLimits(ctx context.Context, fires []*cronJobFire) (*cronLimits, error) {
	limits := &cronLimits{
		store:  cs.store,
		quotas: map[string]*store.ProjectQuota{}, queued: map[string]int{}, executing: map[string]int{},
		recent: map[string]int{}, active: map[string]int{}, cost: map[string]int64{},
	}

	projectIDs := lo.Uniq(lo.Map(fires, func(f *cronJobFire, _ int) string { return f.job.ProjectID }))
	quotas, err := cs.store.ScheduleProjectLimits(ctx, cronLeaderScope, projectIDs)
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
		counts, err := cs.store.CountRunsByProjects(ctx, cronLeaderScope, counted)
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
		recent, err := cs.store.CountRunsForJobsSince(ctx, cronLeaderScope, windows)
		if err != nil {
			return nil, fmt.Errorf("evaluate cron job rate limits: %w", err)
		}
		for _, w := range windows {
			limits.recent[w.JobID] = recent[w.JobID]
		}
	}
	if len(skipping) > 0 {
		active, err := cs.store.CountActiveRunsForJobs(ctx, cronLeaderScope, skipping, nil)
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

// CountProjectQueuedRuns implements runs.AdmissionStore.
func (l *cronLimits) CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error) {
	return cached(l.queued, projectID, func() (int, error) { return l.store.CountProjectQueuedRuns(ctx, projectID) })
}

// CountProjectActiveRuns implements runs.AdmissionStore.
func (l *cronLimits) CountProjectActiveRuns(ctx context.Context, projectID string) (int, error) {
	return cached(l.executing, projectID, func() (int, error) { return l.store.CountProjectActiveRuns(ctx, projectID) })
}

// CountRunsForJobSince implements runs.AdmissionStore.
func (l *cronLimits) CountRunsForJobSince(ctx context.Context, jobID string, since time.Time) (int, error) {
	return cached(l.recent, jobID, func() (int, error) { return l.store.CountRunsForJobSince(ctx, jobID, since) })
}

// SumProjectDailyCostMicrousd implements runs.AdmissionStore.
func (l *cronLimits) SumProjectDailyCostMicrousd(ctx context.Context, projectID, timezone string) (int64, error) {
	return cached(l.cost, projectID, func() (int64, error) {
		return l.store.SumProjectDailyCostMicrousd(ctx, projectID, timezone)
	})
}

func (l *cronLimits) quota(ctx context.Context, projectID string) (*store.ProjectQuota, error) {
	return cached(l.quotas, projectID, func() (*store.ProjectQuota, error) {
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			return nil, fmt.Errorf("scope cron project: %w", err)
		}
		return l.store.GetProjectQuota(ctx, scope)
	})
}

func (l *cronLimits) activeRuns(ctx context.Context, jobID string) (int, error) {
	return cached(l.active, jobID, func() (int, error) { return l.store.CountActiveRunsForJob(ctx, jobID) })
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

	quota, err := limits.quota(ctx, job.ProjectID)
	if err != nil {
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

	// The job's time zone, else the project's, as the API trigger path does.
	timezone := job.Timezone
	if timezone == "" && quota != nil {
		timezone = quota.Timezone
	}
	if err := cs.applyCronRunTiming(job, &f.run, timezone, f.now); err != nil {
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
	return runs.Rejection{
		ProjectID:  f.job.ProjectID,
		TargetType: domain.RejectedTargetJob, TargetID: f.job.ID, Reason: reason, FireKey: f.key,
	}
}

// checkCronLimits holds a fire to the limits every trigger source is held to.
func checkCronLimits(ctx context.Context, limits runs.AdmissionStore, job *domain.Job, quota *store.ProjectQuota) error {
	admission := runs.Admission{Store: limits}
	if err := admission.CheckCostBudget(ctx, job.ProjectID, quota); err != nil {
		return err
	}
	return admission.Guard(ctx, job, quota, func(context.Context, store.DBTX) error { return nil })
}

// createCronRuns writes the runs of the fires. Several go in one write, and a
// refusal of any of them fails it, so the caller takes the batch apart.
func (cs *CronScheduler) createCronRuns(ctx context.Context, tx store.DBTX, fires []*cronJobFire) error {
	// A single fire is enqueued for itself, which would set up a missing route
	// from inside the transaction, so its route is checked first.
	if len(fires) <= 1 {
		for _, f := range fires {
			if err := cs.queue.CheckRunRoutes(ctx, tx, []*domain.JobRun{&f.run}); err != nil {
				return err
			}
			if err := triggerAcceptedRun(ctx, cs.queue, tx, &f.run); err != nil {
				return fmt.Errorf("enqueue cron run: %w", err)
			}
			f.status = cronStatusSuccess
		}
		return nil
	}
	accepted := lo.Map(fires, func(f *cronJobFire, _ int) *domain.JobRun { return &f.run })
	triggerer := runs.NewTriggerer(nil, cs.queue, runs.WithBatchQueue(cs.queue))
	if err := triggerer.TriggerAcceptedBatch(ctx, tx, accepted); err != nil {
		return fmt.Errorf("enqueue cron runs: %w", err)
	}
	for _, f := range fires {
		f.status = cronStatusSuccess
	}
	return nil
}

// cancelReplaced applies cancel_running after the new runs are written. A failed
// cancel keeps the new run.
func (cs *CronScheduler) cancelReplaced(ctx context.Context, fires []*cronJobFire) error {
	replacing := lo.Filter(fires, func(f *cronJobFire, _ int) bool {
		return f.job.CronOverlapPolicy == domain.OverlapPolicyCancelRunning
	})
	// One read finds the jobs that have anything to cancel.
	if len(replacing) > 1 {
		others, err := cs.store.CountActiveRunsForJobs(ctx, cronLeaderScope,
			lo.Map(replacing, func(f *cronJobFire, _ int) string { return f.job.ID }),
			lo.Map(replacing, func(f *cronJobFire, _ int) string { return f.run.ID }))
		if err != nil {
			return fmt.Errorf("count runs to replace: %w", err)
		}
		replacing = lo.Filter(replacing, func(f *cronJobFire, _ int) bool { return others[f.job.ID] > 0 })
	}
	for _, f := range replacing {
		replaced, err := cs.store.CancelRunsReplacedByCronFire(ctx, f.job.ID, f.run.ID,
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
