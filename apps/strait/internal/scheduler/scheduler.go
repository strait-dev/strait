package scheduler

import (
	"context"
	"log/slog"
	"time"

	"strait/internal/config"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// SchedulerStore combines the store interfaces required by all scheduler components.
type SchedulerStore interface {
	CronStore
	PollerStore
	ReaperStore
	IndexMaintenanceStore
	store.DebounceStore
	store.BatchStore
}

type Scheduler struct {
	cron                     *CronScheduler
	poller                   *DelayedPoller
	reaper                   *Reaper
	indexMaintainer          *IndexMaintainer
	debouncePoller           *DebouncePoller
	batchFlusher             *BatchFlusher
	timers                   TimerRunner
	sloEvaluator             *SLOEvaluator
	jobs                     []Job
	tracker                  componentTracker
	componentShutdownTimeout time.Duration
}

// New creates a scheduler with the loops every worker runs. WithJobs adds more.
func New(_ context.Context, cfg *config.Config, s SchedulerStore, q CronQueue, wfCallback PipelineCallback, wfTrigger PipelineTrigger, opts ...SchedulerOption) *Scheduler {
	sched := &Scheduler{
		cron: NewCronScheduler(s, q, wfTrigger).
			WithDefaultRunTTLSecs(cfg.DefaultRunTTLSecs).
			WithFireWorkers(cronFireWorkers(cfg)).
			WithPipelineCallback(wfCallback),
		poller: delayedPollerForQueue(s, q, cfg.PollerInterval),
		reaper: NewReaper(s, cfg.ReaperInterval, cfg.StaleThreshold, cfg.RunRetentionShort, cfg.RunRetentionLong, true, wfCallback).
			WithEventTriggerRetention(cfg.EventTriggerRetention).
			WithDeleteBatchSize(cfg.ReaperDeleteBatchSize).
			WithStalledThreshold(cfg.StalledPipelineThreshold).
			WithStalledAction(cfg.StalledPipelineAction).
			WithAuditDLQReclaimBatch(cfg.AuditDLQReclaimBatch).
			WithAuditDLQMaxAgeDays(cfg.AuditDLQMaxAgeDays).
			WithAuditDLQMaxReclaimAttempts(cfg.AuditDLQMaxReclaimAttempts).
			WithArchiveEnabled(cfg.TerminalArchiveEnabled).
			WithAllowPrivateEndpoints(cfg.AllowPrivateEndpoints),
		indexMaintainer: NewIndexMaintainer(s, cfg.IndexMaintenanceInterval),
		debouncePoller:  NewDebouncePoller(s, q, cfg.DebouncePollerInterval),
		batchFlusher:    NewBatchFlusher(s, q, cfg.BatchFlushInterval),
		tracker: componentTracker{sentry: sentrySchedulerMetadata{
			mode:                 cfg.Mode,
			region:               cfg.DefaultRegion,
			checkInsEnabled:      cfg.SentrySchedulerCheckIns,
			checkInMonitorPrefix: cfg.SentrySchedulerCheckInPrefix,
		}},
		componentShutdownTimeout: cfg.SchedulerComponentShutdownTimeout,
	}
	if locker, ok := s.(AdvisoryLocker); ok {
		sched.cron.WithAdvisoryLocker(locker)
		sched.reaper.WithAdvisoryLocker(locker)
		sched.indexMaintainer.WithAdvisoryLocker(locker)
	}
	for _, opt := range opts {
		opt(sched)
	}
	return sched
}

func delayedPollerForQueue(s SchedulerStore, q CronQueue, interval time.Duration) *DelayedPoller {
	poller := NewDelayedPoller(s, slog.Default(), interval)
	if promoter, ok := q.(RunActivator); ok {
		poller.WithPromoter(promoter)
	}
	return poller
}

// SchedulerOption configures a Scheduler.
type SchedulerOption func(*Scheduler)

// TimerRunner fires the timers table for as long as its context lasts.
type TimerRunner interface {
	Run(ctx context.Context)
}

// WithTimers runs the timer leader beside the other components.
func WithTimers(timers TimerRunner) SchedulerOption {
	return func(s *Scheduler) { s.timers = timers }
}

// WithDueRunLeader lets this scheduler lead the release of due runs. sessionURL must
// reach PostgreSQL without a transaction-mode pooler: the leader holds its lock and
// listens on one session there.
func WithDueRunLeader(sessionURL string) SchedulerOption {
	return func(s *Scheduler) {
		s.poller.WithLead(func(ctx context.Context) (DueRunSession, bool, error) {
			session, leads, err := store.LeadDueRuns(ctx, sessionURL)
			return session, leads, err
		})
	}
}

// TimerPath is what the work due at a time runs on: its store and queue take their
// connections from the timer pool, so a full background pool makes no schedule late.
type TimerPath struct {
	Store            SchedulerStore
	Queue            CronQueue
	PipelineCallback PipelineCallback
	PipelineTrigger  PipelineTrigger
	// WorkflowTrigger starts the runs of workflow schedules. Without one their times are put off.
	WorkflowTrigger WorkflowTrigger
}

// WithTimerPath moves the schedule leader and the release of scheduled runs from the
// store and queue of New to those of path. The other loops stay.
func WithTimerPath(path TimerPath) SchedulerOption {
	return func(s *Scheduler) {
		s.cron.store, s.cron.queue = path.Store, path.Queue
		s.cron.pipelineTrigger, s.cron.pipelineCallback = path.PipelineTrigger, path.PipelineCallback
		s.cron.workflowTrigger = path.WorkflowTrigger
		if locker, ok := path.Store.(AdvisoryLocker); ok {
			s.cron.WithAdvisoryLocker(locker)
		}
		s.poller.store = path.Store
		if promoter, ok := path.Queue.(RunActivator); ok {
			s.poller.WithPromoter(promoter)
		}
	}
}

// WithSentryRuntime attaches low-cardinality runtime tags to scheduler panic events.
func WithSentryRuntime(mode, region, version string) SchedulerOption {
	return func(s *Scheduler) {
		s.tracker.sentry.mode = mode
		s.tracker.sentry.region = region
		s.tracker.sentry.version = version
	}
}

// WithSchedulerMetrics attaches telemetry metrics to the delayed poller, the
// reaper and the schedule leader.
func WithSchedulerMetrics(m *telemetry.Metrics) SchedulerOption {
	return func(s *Scheduler) {
		s.poller.WithMetrics(m)
		s.reaper.WithMetrics(m)
		s.cron.WithMetrics(m)
	}
}

// WithRotationSecretDecryptor wires the at-rest secret decryptor used by the
// reaper to recover plaintext HMAC keys for outbound api-key rotation webhooks.
func WithRotationSecretDecryptor(d SecretDecryptor) SchedulerOption {
	return func(s *Scheduler) {
		s.reaper.WithRotationSecretDecryptor(d)
	}
}

// WithDeadLetterCap applies the dead-letter queue cap to runs the reaper ends.
func WithDeadLetterCap(limit DeadLetterCap) SchedulerOption {
	return func(s *Scheduler) {
		if s.reaper != nil {
			s.reaper.WithDeadLetterCap(limit)
		}
	}
}

// WithWorkflowLeases lets the reaper end the calls of workflow runs whose lease ran out.
func WithWorkflowLeases(sweep WorkflowLeaseSweeper) SchedulerOption {
	return func(s *Scheduler) {
		if s.reaper != nil {
			s.reaper.WithWorkflowLeases(sweep)
		}
	}
}

// WithSLOEvaluator enables periodic SLO evaluation and alert delivery.
func WithSLOEvaluator(evaluator *SLOEvaluator) SchedulerOption {
	return func(s *Scheduler) {
		s.sloEvaluator = evaluator
	}
}

func (s *Scheduler) Start(ctx context.Context) error {
	s.trackComponents(ctx, s.components())

	slog.Info("scheduler started")
	return nil
}

// Stop cancels every component and waits for them until the shutdown timeout, so that one stuck
// component cannot hold the shutdown of the process. It is safe before Start and more than once.
func (s *Scheduler) Stop() {
	timedOut := s.tracker.stop(context.Background(), s.componentShutdownTimeout)
	if timedOut > 0 {
		slog.Warn("scheduler stop returning before all components exited",
			"timed_out_components", timedOut,
		)
	}

	slog.Info("scheduler stopped", "timed_out_components", timedOut)
}
