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
// pipeline or workflow run is written in a transaction of its own, so its
// schedule moves only after the fire is decided (cron_start.go).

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

// init fills one job fire from its due schedule and the parsed expression of it. Schedules of one job share the job
// that was read, so the fire gets a copy with the expression and policy of its own schedule. The time zone stays the
// job's: it is the one of the job's run window.
func (f *cronJobFire) init(s *store.Schedule, schedule cron.Schedule, fire cronFire, now time.Time) {
	job := s.Job
	runID, key, scheduledAtText := cronJobFireIdentity(s.Key.ID, fire.scheduledAt)
	f.job = *job
	f.job.Cron, f.job.CronOverlapPolicy = s.Cron, s.OverlapPolicy
	f.fire = fire
	f.key = key
	f.now = now
	f.ttl = cronFireTTL(schedule, fire.scheduledAt, now)
	f.run = domain.JobRun{
		ID:             runID,
		JobID:          job.ID,
		ProjectID:      job.ProjectID,
		Payload:        s.Payload,
		Tags:           job.Tags,
		TriggeredBy:    domain.TriggerCron,
		JobVersion:     job.Version,
		JobVersionID:   job.VersionID,
		CreatedBy:      cronCreatedBy,
		ExecutionMode:  job.ExecutionMode,
		QueueName:      job.Queue,
		IdempotencyKey: key,
		ScheduleID:     s.Key.ID,
		ScheduleName:   s.Name,
		Metadata:       cronRunMetadataAt(fire, scheduledAtText),
	}
}

// outcome is what the schedule shows of a fire the transaction decided, or nil when an earlier one did.
func (f *cronJobFire) outcome() *store.ScheduleOutcome {
	switch {
	case f.rejected != "":
		return &store.ScheduleOutcome{ScheduledAt: f.fire.scheduledAt, RefusedReason: f.rejected}
	case f.status == cronStatusSuccess:
		return &store.ScheduleOutcome{ScheduledAt: f.fire.scheduledAt, RunID: f.run.ID}
	default:
		return nil
	}
}

type cronScheduledJob struct {
	schedule store.Schedule
	next     time.Time
	fire     cronJobFire
}

// cronScheduledStart is a due time of a pipeline or workflow schedule.
type cronScheduledStart struct {
	schedule store.Schedule
	next     time.Time
	fire     cronFire
}

// cronBatch is what one take of due schedules asks for.
type cronBatch struct {
	now    time.Time
	taken  int
	jobs   []cronScheduledJob
	starts []cronScheduledStart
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

// jobOutcomes keeps the moved schedules where they are and writes how their times were decided.
func (b cronBatch) jobOutcomes() []store.ScheduleMove {
	moves := make([]store.ScheduleMove, 0, len(b.jobs))
	for i := range b.jobs {
		job := &b.jobs[i]
		if outcome := job.fire.outcome(); outcome != nil {
			moves = append(moves, store.ScheduleMove{Key: job.schedule.Key, Seen: job.next, Next: job.next, Outcome: outcome})
		}
	}
	return moves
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
	cs.fireStarts(ctx, batch)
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
		if err := cs.store.MoveSchedules(txCtx, batch.jobOutcomes()); err != nil {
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
	} else {
		move.Outcome = job.fire.outcome()
	}
	if err := cs.store.MoveSchedules(ctx, []store.ScheduleMove{move}); err != nil {
		slog.Warn("could not move schedule; it stays due", "job_id", job.fire.job.ID, "error", err)
	}
}

// planBatch reads each due schedule and sorts it into fires and plain moves.
//
//nolint:gocognit,gocyclo,cyclop,maintidx // plan, schedule state and owned batch slices stay together
func (cs *CronScheduler) planBatch(due store.DueSchedules) cronBatch {
	jobCount := 0
	for i := range due.Schedules {
		if due.Schedules[i].Job != nil {
			jobCount++
		}
	}
	batch := cronBatch{
		now:    due.Now,
		taken:  len(due.Schedules),
		jobs:   make([]cronScheduledJob, 0, jobCount),
		starts: make([]cronScheduledStart, 0, len(due.Schedules)-jobCount),
		moves:  make([]store.ScheduleMove, 0, len(due.Schedules)),
	}
	var (
		haveSchedule bool
		lastExpr     string
		lastTimezone string
		lastSchedule cron.Schedule
	)
	for i := range due.Schedules {
		s := &due.Schedules[i]
		// A suspended project keeps its watermark: the missed time is caught up
		// when it comes back.
		if s.ProjectBlocked {
			watermark := s.Watermark()
			batch.moves = append(batch.moves, store.ScheduleMove{
				Key: s.Key, Seen: s.NextFireAt, Next: due.Now.Add(cronRetryMax), PendingSince: &watermark,
			})
			continue
		}
		refused, found := scheduleTargetState(s)
		if !found || s.Cron == "" {
			batch.moves = append(batch.moves, advancedSchedule(*s, cronNever))
			continue
		}
		schedule := lastSchedule
		if !haveSchedule || s.Cron != lastExpr || s.Timezone != lastTimezone {
			schedule = parseCronSchedule(s.Cron, s.Timezone)
			haveSchedule, lastExpr, lastTimezone, lastSchedule = true, s.Cron, s.Timezone, schedule
		}
		if schedule == nil {
			slog.Warn("schedule cannot be read; it does not fire until it changes",
				"kind", s.Key.Kind, "target_id", s.Key.TargetID, "schedule_id", s.Key.ID, "project_id", s.ProjectID,
				"cron", s.Cron, "timezone", s.Timezone)
			batch.moves = append(batch.moves, advancedSchedule(*s, cronNever))
			continue
		}
		plan := planSchedule(schedule, s.Watermark(), due.Now)
		move := advancedSchedule(*s, plan.next)
		switch {
		case !plan.fires:
			batch.moves = append(batch.moves, move)
		case refused != "":
			// Nothing was asked to run, so no trigger.rejected event says so: the schedule shows it.
			move.Outcome = &store.ScheduleOutcome{ScheduledAt: plan.fire.scheduledAt, RefusedReason: refused}
			batch.moves = append(batch.moves, move)
		case s.Key.Kind == store.ScheduleKindJob:
			batch.moves = append(batch.moves, move)
			batch.jobs = append(batch.jobs, cronScheduledJob{schedule: *s, next: plan.next})
			batch.jobs[len(batch.jobs)-1].fire.init(s, schedule, plan.fire, due.Now)
		case s.Key.Kind == store.ScheduleKindPipeline && cs.pipelineTrigger == nil:
			batch.moves = append(batch.moves, move)
		default:
			batch.starts = append(batch.starts, cronScheduledStart{schedule: *s, next: plan.next, fire: plan.fire})
		}
	}
	return batch
}

// scheduleTargetState reports whether the target of a schedule is there, and why it refuses every fire while it is
// turned off.
func scheduleTargetState(s *store.Schedule) (refused string, found bool) {
	switch {
	case s.Job != nil:
		switch {
		case !s.Job.Enabled:
			return domain.ScheduleRefusedJobDisabled, true
		case s.Job.Paused:
			return domain.ScheduleRefusedJobPaused, true
		}
	case s.Pipeline != nil:
		if !s.Pipeline.Enabled {
			return domain.ScheduleRefusedPipelineDisabled, true
		}
	case s.Workflow != nil:
		switch {
		case s.Workflow.Archived:
			return domain.ScheduleRefusedWorkflowArchived, true
		case !s.Workflow.Enabled:
			return domain.ScheduleRefusedWorkflowDisabled, true
		}
	default:
		return "", false
	}
	return "", true
}

// fireStarts starts the pipeline and workflow runs of a batch and then moves their
// schedules. A process that dies in between leaves the schedules due; the claim
// and the one run per fire key keep the retry from starting a second run.
func (cs *CronScheduler) fireStarts(ctx context.Context, batch cronBatch) {
	if len(batch.starts) == 0 {
		return
	}
	moves := make([]store.ScheduleMove, len(batch.starts))
	fanOut(ctx, cs.workers(), "start scheduled run", len(batch.starts), func(ctx context.Context, i int) {
		scheduled := &batch.starts[i]
		release, err := cs.takeFireSlot(ctx)
		if err == nil {
			defer release()
			if outcome, decided := cs.startScheduledRun(ctx, &scheduled.schedule, scheduled.fire, batch.now); decided {
				moves[i] = advancedSchedule(scheduled.schedule, scheduled.next)
				moves[i].Outcome = outcome
				return
			}
		}
		cronMetrics.deferred.Add(ctx, 1)
		moves[i] = deferredSchedule(scheduled.schedule, batch.now, scheduled.next)
	})
	if err := cs.store.MoveSchedules(ctx, moves); err != nil {
		slog.Warn("could not move schedules; they stay due", "error", err)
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
func (l *cronLimits) CountRunsForJobSince(ctx context.Context, jobID string, window time.Duration) (int, error) {
	return cached(l.recent, jobID, func() (int, error) { return l.store.CountRunsForJobSince(ctx, jobID, window) })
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
	if n, ok := l.active[job.ID]; ok {
		l.active[job.ID] = n + 1
	}
}

// payloadRefused reports whether the payload fails the schema of the job. The schedule that follows the cron on the job
// has no payload, and fires whatever schema the job has.
func (f *cronJobFire) payloadRefused() bool {
	if f.run.ScheduleID == f.job.ID && len(f.run.Payload) == 0 {
		return false
	}
	return !cronPayloadFits(store.ScheduleKindJob, f.job.PayloadSchema, f.run.Payload)
}

// admitCronFire applies the overlap policy and the limits to a claimed fire and
// reports whether it gets a run.
func (cs *CronScheduler) admitCronFire(ctx context.Context, limits *cronLimits, f *cronJobFire) (bool, error) {
	job := &f.job
	if f.payloadRefused() {
		f.status, f.reason = cronStatusSkipped, "the payload does not match the schema of the job"
		f.rejected = domain.ScheduleRefusedPayload
		return false, nil
	}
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

	if err := cs.applyCronRunTiming(job, &f.run, cronJobTimezone(job, quota), f.now); err != nil {
		return false, err
	}
	return true, nil
}

// cronJobTimezone is the job's time zone, else the project's, as the API trigger path has it.
func cronJobTimezone(job *domain.Job, quota *store.ProjectQuota) string {
	if job.Timezone == "" && quota != nil {
		return quota.Timezone
	}
	return job.Timezone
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

// cronReplacement is the last fire of a job in a transaction that cancels the runs before it.
type cronReplacement struct {
	fire *cronJobFire
	// keep are its run and those of the later fires of the job, which it does not replace.
	keep []string
}

func cronReplacements(fires []*cronJobFire) []cronReplacement {
	byJob := make(map[string]int, len(fires))
	var replacing []cronReplacement
	for _, f := range fires {
		at, found := byJob[f.job.ID]
		switch {
		case f.job.CronOverlapPolicy == domain.OverlapPolicyCancelRunning && found:
			replacing[at] = cronReplacement{fire: f, keep: []string{f.run.ID}} //nolint:nilaway // found is true only for a job that is in replacing.
		case f.job.CronOverlapPolicy == domain.OverlapPolicyCancelRunning:
			byJob[f.job.ID] = len(replacing)
			replacing = append(replacing, cronReplacement{fire: f, keep: []string{f.run.ID}})
		case found:
			replacing[at].keep = append(replacing[at].keep, f.run.ID) //nolint:nilaway // found is true only for a job that is in replacing.
		}
	}
	return replacing
}

// cancelReplaced applies cancel_running after the new runs are written. A failed
// cancel keeps the new run.
func (cs *CronScheduler) cancelReplaced(ctx context.Context, fires []*cronJobFire) error {
	replacing := cronReplacements(fires)
	// One read finds the jobs that have anything to cancel.
	if len(replacing) > 1 {
		others, err := cs.store.CountActiveRunsForJobs(ctx, cronLeaderScope,
			lo.Map(replacing, func(r cronReplacement, _ int) string { return r.fire.job.ID }),
			lo.FlatMap(replacing, func(r cronReplacement, _ int) []string { return r.keep }))
		if err != nil {
			return fmt.Errorf("count runs to replace: %w", err)
		}
		replacing = lo.Filter(replacing, func(r cronReplacement, _ int) bool { return others[r.fire.job.ID] > 0 })
	}
	for _, r := range replacing {
		replaced, err := cs.store.CancelRunsReplacedByCronFire(ctx, r.fire.job.ID, r.keep, cronCancelReason)
		if err != nil {
			slog.Error("failed to cancel active runs for cron fire", "job_id", r.fire.job.ID, "error", err)
			cs.recordCronTrigger(ctx, cronStatusError)
		}
		r.fire.replaced = replaced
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
