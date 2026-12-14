package scheduler

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	mathrand "math/rand/v2"
	"net/http"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/crashpoint"
	"strait/internal/deadletter"
	"strait/internal/domain"
	"strait/internal/fanout"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	defaultPipelineRetention     = 30 * 24 * time.Hour
	defaultEventTriggerRetention = 30 * 24 * time.Hour
	defaultDeleteBatchLimit      = 100
)

// ReaperStore is the subset of store operations needed by Reaper.
type ReaperStore interface {
	ListStaleRuns(ctx context.Context, threshold time.Duration) ([]domain.JobRun, error)
	ListExpiredRuns(ctx context.Context) ([]domain.JobRun, error)
	ListStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error)
	UpdatePipelineRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error
	GetRun(ctx context.Context, id string) (*domain.JobRun, error)
	UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	// MoveRuns is UpdateRunStatus for the runs of one pass, with a result for each.
	MoveRuns(ctx context.Context, moves []store.RunMove) ([]error, error)
	ResumeFromReceivedWait(ctx context.Context, triggerID, runID string) (bool, error)
	DeletePipelineRunsFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error)
	ListReceivedEventTriggersWithStaleSteps(ctx context.Context) ([]domain.EventTrigger, error)
	DeleteEventTriggersFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error)
	// DatabaseTime is the clock every retention window of the reaper is counted on.
	DatabaseTime(ctx context.Context) (time.Time, error)
	ListAuditEventsDeadletter(ctx context.Context, limit int) ([]domain.AuditEvent, []string, error)
	ListAuditEventsDeadletterWithAttempts(ctx context.Context, limit int) ([]domain.AuditEvent, []string, []store.AuditDeadletterAttemptInfo, error)
	IncrementAuditDeadletterAttempt(ctx context.Context, id string) error
	MarkAuditDeadletterReclaimed(ctx context.Context, dlqID, newEventID string) error
	ReplayAuditEventDeadletter(ctx context.Context, id, projectID, newEventID string) (*domain.AuditEvent, bool, error)
	DeleteAuditDeadletterOlderThan(ctx context.Context, cutoff time.Time) (map[string]int64, error)
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
	DeleteAuditEventDeadletter(ctx context.Context, id, projectID string) error
	ArchiveConsumedOutboxBatch(ctx context.Context, olderThan time.Duration, batchSize int) (int64, error)
	DeleteOutboxHistoryPastRetention(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	PurgeQuarantinedOutboxOlderThan(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	// ListDLQDepthByJob lists the jobs whose dead letter queue reached their alert threshold.
	ListDLQDepthByJob(ctx context.Context) ([]store.DLQJobDepth, error)
	// GetJob and GetJobsByIDs read the jobs the retry decision of a stale run needs.
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetJobsByIDs(ctx context.Context, system store.SystemScope, ids []string) (map[string]*domain.Job, error)
	// ListRetrySettingsOfSteps reads what the pipeline steps of stale runs set about their retries.
	ListRetrySettingsOfSteps(ctx context.Context, system store.SystemScope, stepRunIDs []string) (map[string]*domain.PipelineStep, error)
	ListStalledPipelineRuns(ctx context.Context, threshold time.Duration) ([]domain.PipelineRun, error)
	// PurgeDeadAPIKeys deletes keys that stopped working before the cutoff.
	PurgeDeadAPIKeys(ctx context.Context, cutoff time.Time, limit int) (int64, error)
	DeleteAuditDeadletterOlderThanWithAudit(ctx context.Context, cutoff time.Time, maxAgeDays int) (map[string]int64, error)

	ReconciliationStore
	StepRepairStore
	QueueDepthMonitorStore
	AutoRotateAPIKeysStore
	ApprovalReminderStore
	ApprovalNotifierStore
}

var _ ReaperStore = (*store.Queries)(nil)

// DeadLetterCap bounds the dead-letter queue for the runs of one pass.
type DeadLetterCap interface {
	// AdmitDeadLetters reports for each run whether it may enter the queue. A
	// run that may not must end in another terminal state. An error is a failed
	// depth check, which turns no run away.
	AdmitDeadLetters(ctx context.Context, scopes []store.DLQScope) ([]bool, error)
	// TrimOnEntry returns the limits the moves into the queue trim it to in
	// their own transaction, or zero.
	TrimOnEntry() store.DLQLimits
}

// ReconciliationStore repairs orphaned step runs and stuck webhook deliveries.
type ReconciliationStore interface {
	ListOrphanedStepRuns(ctx context.Context) ([]store.OrphanedStepRun, error)
	ResetStuckWebhookDeliveries(ctx context.Context) (int64, error)
}

// QueueDepthMonitorStore reads what queue depth monitoring alerts on.
type QueueDepthMonitorStore interface {
	ListQueueDepthByJob(ctx context.Context) ([]store.QueueJobDepth, error)
}

// PipelineCallback tells the pipeline engine what the scheduler ended or resumed.
type PipelineCallback interface {
	OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error
	OnEventReceived(ctx context.Context, trigger *domain.EventTrigger) error
	OnStepCompleted(ctx context.Context, pipelineRunID string, stepRunID string)
	OnStepFailed(ctx context.Context, pipelineRunID string, stepRunID string)
	ResumePipelineRun(ctx context.Context, pipelineRunID string) error
	EndRuns(ctx context.Context, scope store.ProjectScope, ids []string, end domain.PipelineRunEnd) ([]string, error)
	// OnJobRunsTerminal takes the runs a pass ended in one call, so that it can
	// advance them in a fixed number of round trips. ctx holds the claims the
	// pass judged, so anything written to those runs stays fenced on them. It
	// handles every run it is given: a failure is reported, not retried run by run.
	OnJobRunsTerminal(ctx context.Context, runs []*domain.JobRun) error
	// ReconcilePipelineRun advances a running pipeline run in place.
	ReconcilePipelineRun(ctx context.Context, pipelineRunID string) error
}

// ApprovalNotifierStore sends approval lifecycle notifications.
type ApprovalNotifierStore interface {
	ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error)
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
	GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error)
	ListEnabledNotificationChannelsByProjectIDs(ctx context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error)
}

// AdvisoryLocker attempts to acquire a PostgreSQL advisory lock.
// Returns true if the lock was acquired (caller should run reaper),
// false if another instance holds it.
type AdvisoryLocker interface {
	TryAdvisoryLock(ctx context.Context, lockID int64) (bool, error)
	ReleaseAdvisoryLock(ctx context.Context, lockID int64) error
}

type AdvisoryLockRunner interface {
	RunWithAdvisoryLock(ctx context.Context, lockID int64, fn func(context.Context) error) (bool, error)
}

// ApprovalReminderStore queries the approvals past their reminder point.
type ApprovalReminderStore interface {
	ListApprovalsPastReminderPoint(ctx context.Context) ([]domain.PipelineStepApproval, error)
}

// stalledActionReconcile is the default handling of a stalled pipeline run.
const stalledActionReconcile = "reconcile"

// Keys of the run columns a reaper move writes.
const (
	runFieldError      = "error"
	runFieldFinishedAt = "finished_at"
)

type Reaper struct {
	store                      ReaperStore
	interval                   time.Duration
	staleThreshold             time.Duration
	pipelineRetention          time.Duration
	eventTriggerRetention      time.Duration
	stalledThreshold           time.Duration
	deleteBatchLimit           int
	advisoryLocker             AdvisoryLocker
	shortRetention             time.Duration
	longRetention              time.Duration
	retentionEnabled           bool
	pipelineCallback           PipelineCallback
	metrics                    *telemetry.Metrics
	logger                     *slog.Logger
	stalledAction              string
	dlqAlertCooldown           map[string]time.Time
	queueAlertCooldown         map[string]time.Time
	reminderSent               map[string]time.Time
	auditDLQReclaimBatch       int
	auditDLQMaxAgeDays         int
	auditDLQMaxReclaimAttempts int
	archiveEnabled             bool
	deadLetterCap              DeadLetterCap
	allowPrivateEndpoints      bool
	rotationWebhookClient      *http.Client
	rotationSecretDecryptor    SecretDecryptor
}

const (
	defaultShortRunRetention = 30 * 24 * time.Hour
	defaultLongRunRetention  = 90 * 24 * time.Hour
	// staleScansPerThreshold bounds how late a stale run is seen: the reaper
	// scans at least this often within one stale threshold.
	staleScansPerThreshold = 4
)

// NewReaper creates a new stale and expired run reaper.
func NewReaper(
	s ReaperStore,
	interval time.Duration,
	staleThreshold time.Duration,
	shortRetention time.Duration,
	longRetention time.Duration,
	retentionEnabled bool,
	pipelineCallback PipelineCallback,
) *Reaper {
	if shortRetention <= 0 {
		shortRetention = defaultShortRunRetention
	}
	if longRetention <= 0 {
		longRetention = defaultLongRunRetention
	}
	return &Reaper{
		store:                 s,
		interval:              interval,
		staleThreshold:        staleThreshold,
		pipelineRetention:     defaultPipelineRetention,
		eventTriggerRetention: defaultEventTriggerRetention,
		stalledThreshold:      15 * time.Minute,
		deleteBatchLimit:      defaultDeleteBatchLimit,
		shortRetention:        shortRetention,
		longRetention:         longRetention,
		retentionEnabled:      retentionEnabled,
		pipelineCallback:      pipelineCallback,
		logger:                slog.Default(),
		stalledAction:         stalledActionReconcile,
		dlqAlertCooldown:      make(map[string]time.Time),
		queueAlertCooldown:    make(map[string]time.Time),
		reminderSent:          make(map[string]time.Time),
	}
}

// WithMetrics sets the telemetry metrics for the reaper.
func (r *Reaper) WithMetrics(m *telemetry.Metrics) *Reaper {
	r.metrics = m
	return r
}

// WithPipelineRetention sets the retention period for completed pipeline runs.
// Runs older than this duration are purged by the reaper.
func (r *Reaper) WithPipelineRetention(d time.Duration) *Reaper {
	if d > 0 {
		r.pipelineRetention = d
	}
	return r
}

// WithEventTriggerRetention sets the retention period for completed event triggers.
func (r *Reaper) WithEventTriggerRetention(d time.Duration) *Reaper {
	if d > 0 {
		r.eventTriggerRetention = d
	}
	return r
}

// WithDeleteBatchSize sets the number of pipeline runs to delete per reaper cycle.
func (r *Reaper) WithDeleteBatchSize(n int) *Reaper {
	if n > 0 {
		r.deleteBatchLimit = n
	}
	return r
}

func (r *Reaper) WithStalledThreshold(d time.Duration) *Reaper {
	if d > 0 {
		r.stalledThreshold = d
	}
	return r
}

func (r *Reaper) WithStalledAction(action string) *Reaper {
	switch action {
	case "", "log_only", stalledActionReconcile, "fail_pipeline":
		if action == "" {
			r.stalledAction = stalledActionReconcile
		} else {
			r.stalledAction = action
		}
	default:
		r.logger.Warn("invalid stalled action, using reconcile", "action", action)
		r.stalledAction = stalledActionReconcile
	}
	return r
}

// WithAdvisoryLocker enables distributed single-leader reaping using pg_try_advisory_lock.
func (r *Reaper) WithAdvisoryLocker(locker AdvisoryLocker) *Reaper {
	r.advisoryLocker = locker
	return r
}

func (r *Reaper) WithArchiveEnabled(enabled bool) *Reaper {
	r.archiveEnabled = enabled
	return r
}

// WithDeadLetterCap applies the dead-letter queue cap to runs the reaper ends.
func (r *Reaper) WithDeadLetterCap(limit DeadLetterCap) *Reaper {
	r.deadLetterCap = limit
	return r
}

// ReapOnce runs all reaper passes exactly once. Exported for integration tests.
func (r *Reaper) ReapOnce(ctx context.Context) {
	r.runMaintenanceCycle(ctx)
}

// minReaperScanTick is the shortest time between two looks for stale runs.
const minReaperScanTick = 100 * time.Millisecond

// reaperScanTicks splits the maintenance interval into ticks short enough that a
// run whose heartbeat stopped is found within a quarter of the stale threshold
// after it goes stale, and says how many ticks make one full maintenance cycle.
// Every tick looks for stale runs; every cycleEach-th tick runs the rest of the
// cycle, so the other passes keep the interval they were configured with.
func reaperScanTicks(interval, staleThreshold time.Duration) (tick time.Duration, cycleEach int) {
	if interval <= 0 || staleThreshold <= 0 {
		return interval, 1
	}
	longest := max(staleThreshold/staleScansPerThreshold, minReaperScanTick)
	if interval <= longest {
		return interval, 1
	}
	cycleEach = int((interval + longest - 1) / longest)
	return interval / time.Duration(cycleEach), cycleEach
}

// Jobs returns the reaper's passes: run recovery, pipeline repair and
// housekeeping. Each has its own lock, so a slow delete or pipeline repair does
// not hold up the look for stale runs.
func (r *Reaper) Jobs() []Job {
	return []Job{
		r.Job(),
		{
			Name: pipelineRepairName, Loop: pipelineRepairName, Interval: r.interval, Logger: r.logger,
			LockID: pipelineRepairLockID, Locker: r.advisoryLocker,
			Pass: func(ctx context.Context) error {
				r.repairPipelines(ctx)
				return nil
			},
		},
		{
			Name: reaperHousekeepingName, Long: true, Loop: reaperHousekeepingName, Interval: r.interval, Logger: r.logger,
			LockID: reaperHousekeepingLockID, Locker: r.advisoryLocker,
			Pass: func(ctx context.Context) error {
				r.keepHouse(ctx)
				if r.retentionEnabled {
					r.reapOutboxRetention(ctx)
				}
				return nil
			},
		},
	}
}

// Job looks for stale runs every tick and runs the rest of run recovery every
// configured interval.
func (r *Reaper) Job() Job {
	tick, cycleEach := reaperScanTicks(r.interval, r.staleThreshold)
	// ticks counts the passes that took the lock; only the job's goroutine
	// reads or writes it.
	ticks := 0
	return Job{
		Name: reaperName, Loop: reaperName, Interval: tick, Logger: r.logger,
		LockID: reaperAdvisoryLockID, Locker: r.advisoryLocker,
		Pass: func(ctx context.Context) error {
			ticks++
			if cycleEach > 1 && ticks%cycleEach != 0 {
				r.reapStale(ctx)
				return nil
			}
			r.recoverRuns(ctx)
			return nil
		},
	}
}

func (r *Reaper) recordOperation(ctx context.Context, operation, status string) {
	if r.metrics == nil {
		return
	}
	r.metrics.ReaperOperations.Add(ctx, 1, metric.WithAttributes(
		attribute.String("operation", operation),
		attribute.String("status", status),
	))
}

func (r *Reaper) recordDeleted(ctx context.Context, recordType string, count int64) {
	if r.metrics == nil || count <= 0 {
		return
	}
	r.metrics.ReaperRecordsDeleted.Add(ctx, count, metric.WithAttributes(attribute.String("type", recordType)))
}

// notifyEndedRuns tells the pipeline engine about the runs a pass ended.
func (r *Reaper) notifyEndedRuns(ctx context.Context, runs []*domain.JobRun) {
	if len(runs) == 0 || r.pipelineCallback == nil {
		return
	}
	if err := r.pipelineCallback.OnJobRunsTerminal(ctx, runs); err != nil {
		r.logger.Error("pipeline callback failed", "runs", len(runs), "error", err)
	}
}

func (r *Reaper) runMaintenanceCycle(ctx context.Context) {
	r.recoverRuns(ctx)
	r.repairPipelines(ctx)
	r.keepHouse(ctx)
}

// recoverRuns also rotates API keys: a rotation has no guard of its own, and
// this lock is the one a node of an earlier release rotates under.
func (r *Reaper) recoverRuns(ctx context.Context) {
	r.reapStale(ctx)
	r.reapExpired(ctx)
	r.reapStuckWebhookDeliveries(ctx)
	r.autoRotateAPIKeys(ctx)
}

func (r *Reaper) repairPipelines(ctx context.Context) {
	r.reapApprovalReminders(ctx)
	r.reapInconsistentEventTriggers(ctx)
	r.reapStalledPipelines(ctx)
	r.reapOrphanedStepRuns(ctx)
}

// keepHouse holds both depth monitors, which share the cooldown pruning.
func (r *Reaper) keepHouse(ctx context.Context) {
	r.reapOldPipelineRuns(ctx)
	r.reapOldEventTriggers(ctx)
	r.monitorDLQDepth(ctx)
	r.monitorQueueDepth(ctx)
	r.purgeDeadAPIKeys(ctx)
	r.reclaimAuditDeadletter(ctx)
	r.reapDeadletter(ctx)
}

// retentionNow reads the database clock for a pass that deletes what is older
// than a window. ok is false when it cannot be read, and the pass then deletes
// nothing: the process clock must not stand in for it.
func (r *Reaper) retentionNow(ctx context.Context, operation string) (time.Time, bool) {
	now, err := r.store.DatabaseTime(ctx)
	if err != nil {
		slog.Error("failed to read the database clock for retention", "operation", operation, "error", err)
		r.recordOperation(ctx, operation, "error")
		return time.Time{}, false
	}
	return now, true
}

// batchLimit is how many rows one delete takes.
func (r *Reaper) batchLimit() int {
	if r.deleteBatchLimit > 0 {
		return r.deleteBatchLimit
	}
	return defaultDeleteBatchLimit
}

// agedDelete is a delete of what is older than a window, one batch each pass.
type agedDelete struct {
	// operation and records are the metric labels of the pass.
	operation, records string
	window             time.Duration
	delete             func(ctx context.Context, before time.Time, limit int) (int64, error)
}

func (r *Reaper) deleteAged(ctx context.Context, d agedDelete) {
	now, ok := r.retentionNow(ctx, d.operation)
	if !ok {
		return
	}
	before := now.Add(-d.window)
	count, err := d.delete(ctx, before, r.batchLimit())
	if err != nil {
		slog.Error("failed to delete rows past retention", "records", d.records, "error", err)
		r.recordOperation(ctx, d.operation, "error")
		return
	}
	r.recordOperation(ctx, d.operation, "success")
	r.recordDeleted(ctx, d.records, count)
	if count > 0 {
		slog.Info("deleted rows past retention", "records", d.records, "count", count, "before", before.UTC())
	}
}

func (r *Reaper) reapOldPipelineRuns(ctx context.Context) {
	if r.pipelineRetention <= 0 {
		return
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.ReapOldPipelineRuns")
	defer span.End()

	r.deleteAged(ctx, agedDelete{
		operation: "reap_old_pipeline_runs", records: "pipeline_runs",
		window: r.pipelineRetention, delete: r.store.DeletePipelineRunsFinishedBefore,
	})
}

func (r *Reaper) reapApprovalReminders(ctx context.Context) {
	// Clean stale entries from reminderSent once the approval has expired.
	now := time.Now()
	for id, expiresAt := range r.reminderSent {
		if now.After(expiresAt) {
			delete(r.reminderSent, id)
		}
	}

	approvals, err := r.store.ListApprovalsPastReminderPoint(ctx)
	if err != nil {
		slog.Warn("failed to list approvals past reminder point", "error", err)
		return
	}
	if len(approvals) == 0 {
		return
	}

	pipelineRuns, projectIDs := r.approvalReminderRuns(ctx, approvals)
	channelsByProject := make(map[string][]domain.NotificationChannel)
	if len(projectIDs) > 0 {
		bulkChannels, chBulkErr := r.store.ListEnabledNotificationChannelsByProjectIDs(ctx, projectIDs)
		if chBulkErr != nil {
			slog.Warn("failed to bulk-list notification channels for approval reminders", "error", chBulkErr)
		} else {
			maps.Copy(channelsByProject, bulkChannels)
		}
	}

	for i := range approvals {
		approval := &approvals[i]
		if _, sent := r.reminderSent[approval.ID]; sent {
			continue
		}
		wfRun := pipelineRuns[approval.PipelineRunID]
		if wfRun == nil {
			continue
		}
		r.sendApprovalReminder(ctx, *approval, wfRun, channelsByProject, now)
	}
}

// approvalReminderRuns reads the pipeline runs of the approvals still to be
// reminded, and the projects of those runs. A run that cannot be read is left
// out.
func (r *Reaper) approvalReminderRuns(
	ctx context.Context,
	approvals []domain.PipelineStepApproval,
) (pipelineRuns map[string]*domain.PipelineRun, projectIDs []string) {
	pipelineRuns = make(map[string]*domain.PipelineRun)
	projectIDs = make([]string, 0, len(approvals))
	seenProjectIDs := make(map[string]struct{})
	for i := range approvals {
		approval := &approvals[i]
		if _, sent := r.reminderSent[approval.ID]; sent {
			continue
		}

		wfRun, ok := pipelineRuns[approval.PipelineRunID]
		if !ok {
			var wfErr error
			wfRun, wfErr = r.store.GetPipelineRun(ctx, approval.PipelineRunID)
			if wfErr != nil {
				slog.Warn("failed to get pipeline run for approval reminder", "pipeline_run_id", approval.PipelineRunID, "error", wfErr)
				continue
			}
			if wfRun == nil {
				slog.Warn("failed to get pipeline run for approval reminder", "pipeline_run_id", approval.PipelineRunID)
				continue
			}
			pipelineRuns[approval.PipelineRunID] = wfRun
		}

		if _, seen := seenProjectIDs[wfRun.ProjectID]; !seen {
			seenProjectIDs[wfRun.ProjectID] = struct{}{}
			projectIDs = append(projectIDs, wfRun.ProjectID)
		}
	}
	return pipelineRuns, projectIDs
}

// approvalReminderPayload is the body of one approval reminder.
func approvalReminderPayload(approval domain.PipelineStepApproval, wfRun *domain.PipelineRun) (json.RawMessage, error) {
	var timeRemainingSecs float64
	if approval.ExpiresAt != nil {
		timeRemainingSecs = time.Until(*approval.ExpiresAt).Seconds()
	}
	return json.Marshal(struct {
		ApprovalID        string  `json:"approval_id"`
		PipelineRunID     string  `json:"pipeline_run_id"`
		PipelineID        string  `json:"pipeline_id"`
		StepRunID         string  `json:"step_run_id"`
		TimeRemainingSecs float64 `json:"time_remaining_secs"`
	}{
		ApprovalID:        approval.ID,
		PipelineRunID:     approval.PipelineRunID,
		PipelineID:        wfRun.PipelineID,
		StepRunID:         approval.PipelineStepRunID,
		TimeRemainingSecs: timeRemainingSecs,
	})
}

// sendApprovalReminder queues one reminder on each channel that receives the
// run's environment and remembers the approval until it expires.
func (r *Reaper) sendApprovalReminder(
	ctx context.Context,
	approval domain.PipelineStepApproval,
	wfRun *domain.PipelineRun,
	channelsByProject map[string][]domain.NotificationChannel,
	now time.Time,
) {
	channels, ok := channelsByProject[wfRun.ProjectID]
	if !ok {
		var chErr error
		channels, chErr = r.store.ListEnabledNotificationChannels(ctx, wfRun.ProjectID)
		if chErr != nil {
			slog.Warn("failed to list notification channels for approval reminder", "error", chErr)
			return
		}
		channelsByProject[wfRun.ProjectID] = channels
	}

	payload, marshalErr := approvalReminderPayload(approval, wfRun)
	if marshalErr != nil {
		return
	}

	deliveries := lo.FilterMap(channels, func(ch domain.NotificationChannel, _ int) (domain.NotificationDelivery, bool) {
		return domain.NotificationDelivery{
			ChannelID: ch.ID,
			ProjectID: wfRun.ProjectID,
			EventType: domain.NotificationEventApprovalReminder,
			Payload:   payload,
		}, ch.Receives(wfRun.EnvironmentID)
	})
	for i, err := range fanout.Notifications(ctx, r.store, deliveries) {
		if err != nil {
			slog.Warn("failed to create approval reminder delivery", "channel_id", deliveries[i].ChannelID, "error", err)
		}
	}

	if approval.ExpiresAt != nil {
		r.reminderSent[approval.ID] = *approval.ExpiresAt
	} else {
		r.reminderSent[approval.ID] = now.Add(time.Hour)
	}
}

// reapInconsistentEventTriggers finds triggers marked 'received' whose associated
// step run or job run is still 'waiting'. This happens when the process crashes
// between the trigger status update and the step/run completion. The 30-second
// grace period in the query prevents interfering with in-flight operations.
//
//nolint:gocognit // crash recovery of received triggers stays whole
func (r *Reaper) reapInconsistentEventTriggers(ctx context.Context) {
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.ReapInconsistentEventTriggers")
	defer span.End()

	triggers, err := r.store.ListReceivedEventTriggersWithStaleSteps(ctx)
	if err != nil {
		slog.Error("failed to list inconsistent event triggers", "error", err)
		return
	}

	for i := range triggers {
		trigger := &triggers[i]
		switch trigger.SourceType {
		case domain.EventSourcePipelineStep:
			if r.pipelineCallback != nil {
				// Sleep triggers use OnStepCompleted; event triggers use OnEventReceived.
				if trigger.TriggerType == domain.TriggerTypeSleep {
					r.pipelineCallback.OnStepCompleted(ctx, trigger.PipelineRunID, trigger.PipelineStepRunID)
				} else if err := r.pipelineCallback.OnEventReceived(ctx, trigger); err != nil {
					slog.Error("failed to reconcile event trigger step completion", "trigger_id", trigger.ID, "error", err)
					continue
				}
				slog.Info("reconciled inconsistent event trigger", "trigger_id", trigger.ID, "source_type", trigger.SourceType, "trigger_type", trigger.TriggerType)
			}

		case domain.EventSourceJobRun:
			if trigger.JobRunID == "" {
				continue
			}
			resumed, err := r.store.ResumeFromReceivedWait(ctx, trigger.ID, trigger.JobRunID)
			if err != nil {
				slog.Error("failed to reconcile event trigger job run", "trigger_id", trigger.ID, "job_run_id", trigger.JobRunID, "error", err)
			} else if resumed {
				slog.Info("reconciled inconsistent event trigger", "trigger_id", trigger.ID, "source_type", trigger.SourceType)
			}
		}
	}
}

//nolint:gocognit // stalled run recovery finalizes runs and stays whole
func (r *Reaper) reapStalledPipelines(ctx context.Context) {
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.ReapStalledPipelines")
	defer span.End()

	runs, err := r.store.ListStalledPipelineRuns(ctx, r.stalledThreshold)
	if err != nil {
		slog.Error("failed to list stalled pipeline runs", "error", err)
		return
	}
	for i := range runs {
		run := &runs[i]
		slog.Warn("detected stalled pipeline run", "pipeline_run_id", run.ID, "pipeline_id", run.PipelineID, "started_at", run.StartedAt, "action", r.stalledAction)
		if r.metrics != nil {
			r.metrics.PipelineStalledRuns.Add(ctx, 1)
		}
		switch r.stalledAction {
		case "fail_pipeline":
			if r.pipelineCallback == nil {
				slog.Warn("stalled pipeline failure requested without callback", "pipeline_run_id", run.ID)
				continue
			}
			// The run is failed under its own project, whatever scope the reaper runs under.
			scope, err := store.NewProjectScope(run.ProjectID)
			if err == nil {
				_, err = r.pipelineCallback.EndRuns(ctx, scope, []string{run.ID}, domain.PipelineRunEnd{
					Status: domain.WfStatusFailed,
					Error:  "failed by stalled pipeline recovery policy",
					From:   []domain.PipelineRunStatus{run.Status},
				})
			}
			if err != nil {
				slog.Error("failed to fail stalled pipeline run", "pipeline_run_id", run.ID, "error", err)
			}
		case stalledActionReconcile:
			if r.pipelineCallback == nil {
				slog.Warn("stalled pipeline reconcile requested without callback", "pipeline_run_id", run.ID)
				continue
			}
			// A stalled run is `running`, which ResumePipelineRun refuses (it
			// resumes a paused run), so reconcile it in place.
			if err := r.pipelineCallback.ReconcilePipelineRun(ctx, run.ID); err != nil {
				slog.Error("failed to reconcile stalled pipeline run", "pipeline_run_id", run.ID, "error", err)
			} else {
				slog.Info("reconciled stalled pipeline run", "pipeline_run_id", run.ID)
			}
		}
	}
}

func (r *Reaper) reapOldEventTriggers(ctx context.Context) {
	if r.eventTriggerRetention <= 0 {
		return
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.ReapOldEventTriggers")
	defer span.End()

	r.deleteAged(ctx, agedDelete{
		operation: "reap_old_event_triggers", records: "event_triggers",
		window: r.eventTriggerRetention, delete: r.store.DeleteEventTriggersFinishedBefore,
	})
}

func (r *Reaper) reapStale(ctx context.Context) {
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.ReapStale")
	defer span.End()
	const operation = "reap_stale"

	runs, err := r.store.ListStaleRuns(ctx, r.staleThreshold)
	if err != nil {
		slog.Error("failed to list stale runs", "error", err)
		r.recordOperation(ctx, operation, "error")
		return
	}
	r.recordOperation(ctx, operation, "success")
	if len(runs) == 0 {
		return
	}

	moves, moving := r.judgeStaleRuns(ctx, runs)

	crashpoint.Hit(crashpoint.SchedulerBeforeStaleMoves)
	results := r.moveRuns(ctx, operation, moves)
	crashpoint.Hit(crashpoint.SchedulerAfterStaleMoves)

	var ended []*domain.JobRun
	for i := range moves {
		move := &moves[i]
		run := moving[i] //nolint:nilaway // moving is parallel to moves, and results is nil only with no moves
		//nolint:nilaway // moving is parallel to moves, and results is nil only with no moves
		if err := results[i]; err != nil {
			if errors.Is(err, store.ErrRunConflict) {
				slog.Info("stale run moved on before the reaper could move it", "run_id", run.ID, "job_id", run.JobID, "to", move.To)
				continue
			}
			slog.Error("failed to move stale run; leaving the run for the next pass", "run_id", run.ID, "job_id", run.JobID, "to", move.To, "error", err)
			continue
		}
		run.Status = move.To
		recordHeartbeatReclaim(ctx)
		if move.To == domain.RunStateQueued {
			slog.Warn("stale run requeued after heartbeat loss", "run_id", run.ID, "job_id", run.JobID,
				"attempt", move.Fields["attempt"], "next_retry_at", move.Fields["next_retry_at"])
			continue
		}
		run.FailureReason = domain.FailureReasonCrash
		run.Error, _ = move.Fields[runFieldError].(string)
		ended = append(ended, run)
		slog.Warn("stale run ended after heartbeat loss", "run_id", run.ID, "job_id", run.JobID, "status", move.To)
	}

	// Anything the callback writes to these runs stays fenced on the claims that
	// were judged stale.
	claims := lo.SliceToMap(ended, func(run *domain.JobRun) (string, int64) { return run.ID, run.ClaimGeneration })
	r.notifyEndedRuns(store.WithRunClaims(ctx, claims), ended)
}

// judgeStaleRuns returns the move of every stale run that can be judged in this pass, and parallel to
// them the runs.
func (r *Reaper) judgeStaleRuns(ctx context.Context, runs []domain.JobRun) (moves []store.RunMove, moving []*domain.JobRun) {
	jobs, unread := r.staleRunJobs(ctx, runs)
	steps, stepsRead := r.staleRunSteps(ctx, runs)
	moves = make([]store.RunMove, 0, len(runs))
	moving = make([]*domain.JobRun, 0, len(runs))
	var exhausted []*domain.JobRun
	endings := make(map[string]string)
	now, clockRead := r.staleRetryClock(ctx, jobs)
	for i := range runs {
		run := &runs[i]
		if unread[run.JobID] {
			continue
		}
		job := jobs[run.JobID]
		if job == nil {
			exhausted = append(exhausted, run)
			continue
		}
		rules := staleRunRules(job, steps[run.PipelineStepRunID])
		if run.PipelineStepRunID != "" && !stepsRead || !clockRead && rules.ReadsClock() {
			continue
		}
		next := rules.Next(domain.FailedAttempt{
			Attempt: run.Attempt, MaxAttempts: run.AttemptBudget(job.MaxAttempts), Reason: domain.FailureReasonCrash,
			Now: now, FirstStartedAt: run.FirstFailureStart(now),
			Random: mathrand.Float64(), //nolint:gosec // retry jitter needs no cryptographic randomness
		})
		if !next.Retry() {
			if next.Stop == domain.RetryStopTime {
				endings[run.ID] = rules.TimeUpError(heartbeatLostError)
			}
			exhausted = append(exhausted, run)
			continue
		}
		moves, moving = append(moves, requeueStaleMove(run, next.Wait, now)), append(moving, run)
	}
	moves = append(moves, r.crashStaleMoves(ctx, exhausted, endings)...)
	moving = append(moving, exhausted...)
	return moves, moving
}

// staleRunRules is the retry policy of a run of job, which step executes unless it is nil.
func staleRunRules(job *domain.Job, step *domain.PipelineStep) domain.RetryPolicy {
	if step == nil {
		return job.RetryRules()
	}
	return job.RetryRules().ForStep(step)
}

// recordHeartbeatReclaim counts a run taken from a worker whose heartbeat stopped.
func recordHeartbeatReclaim(ctx context.Context) {
	if m, err := queue.Metrics(); err == nil {
		m.HeartbeatReclaims.Add(ctx, 1)
	}
}

// heartbeatLostError is the error of a run whose last attempt lost its heartbeat.
const heartbeatLostError = "heartbeat lost"

// staleRetryClock returns the time the retry decisions of a pass are made at. A policy with a time
// window or a limit on the time spent needs the clock of the database; when that cannot be read,
// ok is false and the runs under such a policy wait for the next pass.
func (r *Reaper) staleRetryClock(ctx context.Context, jobs map[string]*domain.Job) (now time.Time, ok bool) {
	for _, job := range jobs {
		if job == nil || !job.RetryRules().ReadsClock() {
			continue
		}
		now, err := r.store.DatabaseTime(ctx)
		if err != nil {
			slog.Warn("failed to read the database clock; leaving stale runs whose retry policy needs it for the next pass", "error", err)
			return time.Now(), false
		}
		return now, true
	}
	return time.Now(), true
}

// staleRunJobs loads the jobs of runs. A job that no longer exists has no
// entry; one that could not be read is in unread, and its runs wait for the
// next pass: ending them could end a run that still has attempts left.
func (r *Reaper) staleRunJobs(ctx context.Context, runs []domain.JobRun) (jobs map[string]*domain.Job, unread map[string]bool) {
	ids := lo.Uniq(lo.Map(runs, func(run domain.JobRun, _ int) string { return run.JobID }))
	jobs, err := r.store.GetJobsByIDs(ctx, store.NewSystemScope("stale_run_reaper"), ids)
	if err == nil {
		return jobs, nil
	}
	// One job that cannot be read must not defer the runs of every other.
	slog.Warn("failed to load the jobs of stale runs together; loading them one at a time", "jobs", len(ids), "error", err)
	jobs, unread = make(map[string]*domain.Job, len(ids)), make(map[string]bool)
	failures := 0
	for _, id := range ids {
		if failures >= reaperMoveFailureLimit || ctx.Err() != nil {
			unread[id] = true
			continue
		}
		job, err := r.store.GetJob(ctx, id)
		switch {
		case errors.Is(err, store.ErrJobNotFound):
			failures = 0
		case err != nil:
			slog.Warn("failed to load job for stale run retry decision; leaving its runs for the next pass", "job_id", id, "error", err)
			unread[id] = true
			failures++
		default:
			jobs[id] = job
			failures = 0
		}
	}
	return jobs, unread
}

// staleRunSteps loads what the pipeline steps of runs set about retries, by step run. When they cannot be
// read, ok is false and the runs of steps wait for the next pass: the job's own delays are not theirs.
func (r *Reaper) staleRunSteps(ctx context.Context, runs []domain.JobRun) (steps map[string]*domain.PipelineStep, ok bool) {
	ids := lo.FilterMap(runs, func(run domain.JobRun, _ int) (string, bool) {
		return run.PipelineStepRunID, run.PipelineStepRunID != ""
	})
	if len(ids) == 0 {
		return nil, true
	}
	steps, err := r.store.ListRetrySettingsOfSteps(ctx, store.NewSystemScope("stale_run_reaper"), ids)
	if err != nil {
		slog.Warn("failed to load the pipeline steps of stale runs; leaving their runs for the next pass", "steps", len(ids), "error", err)
		return nil, false
	}
	return steps, true
}

// staleRunMove is a move of a run judged stale. It is fenced on the claim this
// pass read and on that claim's last heartbeat, so a run that moved on or
// reported in since the read is left alone.
func staleRunMove(run *domain.JobRun, to domain.RunStateName, fields map[string]any) store.RunMove {
	return store.RunMove{
		RunID:   run.ID,
		From:    domain.RunStateRunning,
		To:      to,
		Fields:  fields,
		Claim:   run.ClaimGeneration,
		Silence: &store.RunSilence{LastBeat: run.HeartbeatAt},
	}
}

// requeueStaleMove requeues the run and sets its retry time in one write, so a
// crash cannot leave one without the other.
func requeueStaleMove(run *domain.JobRun, wait time.Duration, now time.Time) store.RunMove {
	return staleRunMove(run, domain.RunStateQueued, map[string]any{
		"attempt":          run.Attempt + 1,
		"started_at":       nil,
		runFieldFinishedAt: nil,
		"next_retry_at":    time.Now().Add(wait),
		"retrying_since":   run.FirstFailureStart(now),
		runFieldError:      "heartbeat lost; retry scheduled",
	})
}

// crashStaleMoves ends the runs that lost their heartbeat on their last
// attempt. A run the dead-letter cap turns away ends failed, with the overflow
// stated in its error. errMsgs holds, by run id, the error of a run that ends for another reason than its
// attempts.
func (r *Reaper) crashStaleMoves(ctx context.Context, runs []*domain.JobRun, errMsgs map[string]string) []store.RunMove {
	if len(runs) == 0 {
		return nil
	}
	var admitted []bool
	var trim store.DLQLimits
	if r.deadLetterCap != nil {
		trim = r.deadLetterCap.TrimOnEntry()
		var err error
		admitted, err = r.deadLetterCap.AdmitDeadLetters(ctx, lo.Map(runs, func(run *domain.JobRun, _ int) store.DLQScope {
			return store.DLQScope{ProjectID: run.ProjectID, JobID: run.JobID}
		}))
		if err != nil {
			slog.Warn("dlq cap check failed; allowing dead-letter transition", "runs", len(runs), "error", err)
		}
	}
	now := time.Now()
	moves := make([]store.RunMove, len(runs))
	for i, run := range runs {
		target, errMsg := domain.RunStateDeadLetter, cmp.Or(errMsgs[run.ID], heartbeatLostError)
		if i < len(admitted) && !admitted[i] {
			target, errMsg = deadletter.TurnedAway(errMsg)
		}
		moves[i] = staleRunMove(run, target, map[string]any{
			runFieldFinishedAt: now,
			runFieldError:      errMsg,
			"failure_reason":   domain.FailureReasonCrash,
		})
		if target == domain.RunStateDeadLetter {
			moves[i].DeadLetterLimits = trim
		}
	}
	return moves
}

func (r *Reaper) reapExpired(ctx context.Context) {
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.ReapExpired")
	defer span.End()
	const operation = "reap_expired"

	runs, err := r.store.ListExpiredRuns(ctx)
	if err != nil {
		slog.Error("failed to list expired runs", "error", err)
		r.recordOperation(ctx, operation, "error")
		return
	}
	r.recordOperation(ctx, operation, "success")

	now := time.Now()
	results := r.moveRuns(ctx, operation, lo.Map(runs, func(run domain.JobRun, _ int) store.RunMove {
		return store.RunMove{
			RunID: run.ID, From: run.Status, To: domain.RunStateExpired,
			Fields: map[string]any{runFieldFinishedAt: now, runFieldError: "run expired"},
		}
	}))
	var expired []*domain.JobRun
	for i := range results {
		run := &runs[i]
		from := run.Status
		if err := results[i]; err != nil {
			slog.Error("failed to expire run", "run_id", run.ID, "job_id", run.JobID, "from_status", from, "error", err)
			continue
		}
		run.Status = domain.RunStateExpired
		expired = append(expired, run)

		slog.Warn("run marked expired", "run_id", run.ID, "job_id", run.JobID, "from_status", from)
	}
	r.notifyEndedRuns(ctx, expired)
}

// reapOutboxRetention moves consumed enqueue outbox rows to history and drops
// old history, when archiving is on. Finished runs are deleted by Retention.
func (r *Reaper) reapOutboxRetention(ctx context.Context) {
	if !r.archiveEnabled {
		return
	}
	ctx, span := otel.Tracer("strait").Start(ctx, "reaper.ReapOutboxRetention")
	defer span.End()

	r.archiveConsumedOutbox(ctx)
	r.purgeStaleQuarantinedOutbox(ctx)
	r.reapOutboxHistoryRetention(ctx)
}

func (r *Reaper) archiveConsumedOutbox(ctx context.Context) {
	const operation = "archive_consumed_outbox"
	archived, err := r.store.ArchiveConsumedOutboxBatch(ctx, r.shortRetention, r.batchLimit())
	if err != nil {
		slog.Error("failed to archive consumed outbox rows", "error", err)
		r.recordOperation(ctx, operation, "error")
		return
	}
	r.recordOperation(ctx, operation, "success")
	r.recordDeleted(ctx, "archived_outbox", archived)
	if archived > 0 {
		slog.Info("archived consumed outbox rows to history", "count", archived)
	}
}

func (r *Reaper) reapOutboxHistoryRetention(ctx context.Context) {
	r.deleteAged(ctx, agedDelete{
		operation: "reap_outbox_history_retention", records: "outbox_history",
		window: r.longRetention, delete: r.store.DeleteOutboxHistoryPastRetention,
	})
}

func (r *Reaper) purgeStaleQuarantinedOutbox(ctx context.Context) {
	r.deleteAged(ctx, agedDelete{
		operation: "purge_stale_quarantined_outbox", records: "quarantined_outbox",
		window: r.longRetention, delete: r.store.PurgeQuarantinedOutboxOlderThan,
	})
}

// alertCooldownPruneTTL is the maximum age of an entry retained in the
// DLQ / queue-depth alert cooldown maps before it is dropped on the next
// monitoring pass.
const alertCooldownPruneTTL = 24 * time.Hour

// pruneAlertCooldowns removes entries from the DLQ and queue-depth alert
// cooldown maps once they are older than alertCooldownPruneTTL. Without
// this, a long-lived reaper accumulates one entry per ever-seen job, since
// job IDs are never removed even when the job is deleted. Called at the
// start of each monitoring pass so the maps stay bounded by
// recently-active job IDs.
func (r *Reaper) pruneAlertCooldowns(now time.Time) {
	for k, t := range r.dlqAlertCooldown {
		if now.Sub(t) > alertCooldownPruneTTL {
			delete(r.dlqAlertCooldown, k)
		}
	}
	for k, t := range r.queueAlertCooldown {
		if now.Sub(t) > alertCooldownPruneTTL {
			delete(r.queueAlertCooldown, k)
		}
	}
}

// jobDepth is a job whose dead letters or waiting runs reached its alert
// threshold.
type jobDepth struct {
	jobID            string
	count, threshold int
}

// depthAlert is how one kind of job depth is reported.
type depthAlert struct {
	gauge    metric.Int64Gauge
	cooldown map[string]time.Time
	message  string
	countKey string
}

// alertOnDepth warns once an hour for each job over its threshold and records
// how many runs those jobs hold together. The gauge has no job label: nothing
// bounds the number of jobs.
func (r *Reaper) alertOnDepth(ctx context.Context, depths []jobDepth, alert depthAlert) {
	// Recorded when no job is over its threshold too, so an alert on the gauge clears.
	if alert.gauge != nil {
		alert.gauge.Record(ctx, int64(lo.SumBy(depths, func(d jobDepth) int { return d.count })))
	}

	now := time.Now()
	r.pruneAlertCooldowns(now)
	for _, d := range depths {
		// Skip a job alerted within the last hour.
		if lastAlert, exists := alert.cooldown[d.jobID]; exists && now.Sub(lastAlert) < time.Hour {
			continue
		}

		r.logger.Warn(alert.message, "job_id", d.jobID, alert.countKey, d.count, "threshold", d.threshold)
		alert.cooldown[d.jobID] = now
	}
}

func (r *Reaper) monitorDLQDepth(ctx context.Context) {
	depths, err := r.store.ListDLQDepthByJob(ctx)
	if err != nil {
		r.logger.Error("failed to query DLQ depth", "error", err)
		return
	}
	alert := depthAlert{cooldown: r.dlqAlertCooldown, message: "DLQ threshold exceeded", countKey: "dlq_count"}
	if r.metrics != nil {
		alert.gauge = r.metrics.DLQDepth
	}
	r.alertOnDepth(ctx, lo.Map(depths, func(d store.DLQJobDepth, _ int) jobDepth {
		return jobDepth{jobID: d.JobID, count: d.DLQCount, threshold: d.DLQAlertThreshold}
	}), alert)
}

// stepRepairGrace keeps the step repairs clear of a step that its own process
// is still advancing.
const stepRepairGrace = 30 * time.Second

// StepRepairStore is what the reaper repairs pipeline
// runs that stopped moving: a step that was never advanced, and a waiting step
// with no wait row.
type StepRepairStore interface {
	ScheduleStepRepairs(ctx context.Context, grace time.Duration, limit int) (int64, error)
	ListWaitingStepRunsWithoutWait(ctx context.Context, grace time.Duration, limit int) ([]store.ApprovalStepMissingApproval, error)
	ReopenWaitingStepRun(ctx context.Context, id string) (bool, error)
}

// reapOrphanedStepRuns finishes steps that are still `running` after their job
// run reached a terminal state, which is what a kill between the job run's
// completion write and the step's update leaves behind. It hands the terminal
// job run to the callback, which maps its status onto the step, applies the
// retry and failure policy, and advances the run.
func (r *Reaper) reapOrphanedStepRuns(ctx context.Context) {
	orphans, err := r.store.ListOrphanedStepRuns(ctx)
	if err != nil {
		r.logger.Error("failed to list orphaned step runs", "error", err)
		return
	}

	for _, o := range orphans {
		r.logger.Warn("reconciling orphaned step run",
			"step_run_id", o.StepRunID,
			"pipeline_run_id", o.PipelineRunID,
			"job_run_id", o.JobRunID,
			"job_status", o.JobStatus,
		)
		if r.pipelineCallback == nil {
			continue
		}
		jobRun, getErr := r.store.GetRun(ctx, o.JobRunID)
		if getErr != nil || jobRun == nil {
			r.logger.Error("failed to load job run for orphaned step run", "step_run_id", o.StepRunID, "job_run_id", o.JobRunID, "error", getErr)
			continue
		}
		if err := r.pipelineCallback.OnJobRunTerminal(ctx, jobRun); err != nil {
			r.logger.Error("failed to reconcile orphaned step run", "step_run_id", o.StepRunID, "job_run_id", o.JobRunID, "error", err)
		}
	}

	r.repairStalledRuns(ctx)
	r.repairWaitingStepsWithoutWait(ctx)
}

// repairStalledRuns hands the steps of pipeline runs that stopped moving to the
// timer driver, which retries them like any failed pipeline event. A step
// advances its run in the transaction that ends it, so this is a backstop.
func (r *Reaper) repairStalledRuns(ctx context.Context) {
	scheduled, err := r.store.ScheduleStepRepairs(ctx, stepRepairGrace, 100)
	if err != nil {
		r.logger.Error("failed to schedule step repairs", "error", err)
		return
	}
	if scheduled > 0 {
		r.logger.Warn("scheduled repairs of stalled pipeline steps", "steps", scheduled)
	}
}

// repairWaitingStepsWithoutWait restarts a step that waits with neither an
// approval row nor an event trigger. Nothing can settle such a step, so it goes
// back to `pending` and the run starts it again, which writes the wait row.
func (r *Reaper) repairWaitingStepsWithoutWait(ctx context.Context) {
	waiting, err := r.store.ListWaitingStepRunsWithoutWait(ctx, stepRepairGrace, 100)
	if err != nil {
		r.logger.Error("failed to list waiting step runs without a wait row", "error", err)
		return
	}
	for _, w := range waiting {
		reopened, err := r.store.ReopenWaitingStepRun(ctx, w.StepRunID)
		if err != nil {
			r.logger.Error("failed to reopen waiting step run", "step_run_id", w.StepRunID, "error", err)
			continue
		}
		if !reopened {
			continue
		}
		r.logger.Warn("restarting step that waited with no wait row",
			"step_run_id", w.StepRunID, "pipeline_run_id", w.PipelineRunID)
		if r.pipelineCallback != nil {
			if err := r.pipelineCallback.ReconcilePipelineRun(ctx, w.PipelineRunID); err != nil {
				r.logger.Error("failed to restart reopened step", "step_run_id", w.StepRunID, "error", err)
			}
		}
	}
}

func (r *Reaper) reapStuckWebhookDeliveries(ctx context.Context) {
	count, err := r.store.ResetStuckWebhookDeliveries(ctx)
	if err != nil {
		r.logger.Error("failed to reset stuck webhook deliveries", "error", err)
		return
	}

	if count > 0 {
		r.logger.Info("reset stuck webhook deliveries", "count", count)
	}
}

// monitorQueueDepth warns for each job whose queued runs reached its alert
// threshold and records how many queued runs those jobs hold together. The
// gauge has no job label: nothing bounds the number of jobs.
func (r *Reaper) monitorQueueDepth(ctx context.Context) {
	depths, err := r.store.ListQueueDepthByJob(ctx)
	if err != nil {
		r.logger.Error("failed to query queue depth", "error", err)
		return
	}
	alert := depthAlert{cooldown: r.queueAlertCooldown, message: "queue depth threshold exceeded", countKey: "queued_count"}
	if r.metrics != nil {
		alert.gauge = r.metrics.QueueDepthPerJob
	}
	r.alertOnDepth(ctx, lo.Map(depths, func(d store.QueueJobDepth, _ int) jobDepth {
		return jobDepth{jobID: d.JobID, count: d.QueuedCount, threshold: d.QueueDepthAlertThreshold}
	}), alert)
}
