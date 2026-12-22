package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// statusError is the status label of a reaper operation that failed.
const statusError = "error"

// The background deletes: finished runs and inbound events past their project's
// retention, webhook and notification deliveries that ended, expired
// keys, deployments no longer in use, old ready-event rows, health scores of endpoints nothing calls,
// the finished-run totals no window reads any more,
// buffered triggers long past their fire time,
// deleted projects, revoked connections and Record entries. Each job
// holds an advisory lock, so one scheduler does it at a time, and works in short
// transactions: it lists what is due outside them and then takes one project at a
// time.

const (
	retentionRunBatch = 500
	// retentionPipelineBatch is smaller: each run takes its steps with it.
	retentionPipelineBatch = 100
	retentionEngineBatch   = 5000
	retentionAlertBatch    = 100
	retentionEventsBatch   = 2000
	// retentionDeploymentBatch is small, because each deployment has a manifest of up to a megabyte.
	retentionDeploymentBatch = 200
	retentionDeliveryBatch   = 2000
	// retentionDeliveriesFor is how long a webhook or notification delivery that
	// ended is kept, counted from when it was made.
	retentionDeliveriesFor = 30 * 24 * time.Hour
	// retentionPassBudget is how long one pass keeps starting transactions. The
	// next pass takes up what is left.
	retentionPassBudget = time.Minute
	// retentionExportLag is how far the analytics export may be behind before the
	// retention of runs and events waits for it, because the export reads parts of a
	// run from its row. It must stay below the shortest retention a project can set,
	// or a pass could delete what the export has not read (specs/retention).
	retentionExportLag = 6 * time.Hour
)

// RetentionStore is what the run, key, engine and buffer sweeps need from the
// database.
type RetentionStore interface {
	ListRetentionProjects(ctx context.Context, system store.SystemScope) ([]store.RetentionProject, error)
	DeleteRetainedRuns(ctx context.Context, scope store.ProjectScope, cutoffs store.RunRetentionCutoffs, limit int) (int64, error)
	DeleteRetainedPipelineRuns(ctx context.Context, scope store.ProjectScope, finishedBefore time.Time, limit int) (int64, error)
	AnalyticsExportLagging(ctx context.Context, system store.SystemScope, before time.Time) (bool, error)
	SweepExpiredKeys(ctx context.Context, system store.SystemScope) (int64, error)
	SweepReadyEvents(ctx context.Context, system store.SystemScope, limit int) (int64, error)
	SweepParkedRuns(ctx context.Context, system store.SystemScope, limit int) (int64, error)
	SweepDeadLetterEvents(ctx context.Context, system store.SystemScope, limit int) (int64, error)
	SweepIdleHealthScores(ctx context.Context, system store.SystemScope, limit int) (int64, error)
	SweepJobRunStats(ctx context.Context, system store.SystemScope, limit int) (int64, error)
	SweepStaleBuffers(ctx context.Context, system store.SystemScope, limit int) (int64, error)
	SweepRetainedEvents(ctx context.Context, system store.SystemScope, asOf time.Time, limit int) (int64, error)
	SweepWebhookDeliveries(ctx context.Context, system store.SystemScope, before time.Time, limit int) (int64, error)
	SweepNotificationDeliveries(ctx context.Context, system store.SystemScope, before time.Time, limit int) (int64, error)
	ListDeploymentRetentionProjects(ctx context.Context, system store.SystemScope) ([]string, error)
	DeleteRetainedDeployments(ctx context.Context, scope store.ProjectScope, limit int) (int64, error)
	ListUnannouncedProjectDeletes(ctx context.Context, system store.SystemScope, limit int) ([]domain.ProjectDelete, error)
	AnnounceProjectDelete(ctx context.Context, system store.SystemScope, deleted domain.ProjectDelete) (bool, error)
	DatabaseTime(ctx context.Context) (time.Time, error)
}

var _ RetentionStore = (*store.Queries)(nil)

// ProjectPurger removes deleted projects, and then their Records, one
// transaction at a time.
type ProjectPurger interface {
	Due(ctx context.Context, now time.Time) ([]string, error)
	PurgeBatch(ctx context.Context, projectID string, now time.Time) (deleted int64, done bool, err error)
	DueRecords(ctx context.Context) ([]string, error)
	// PurgesRecords is false with no strait_purge connection: Records are kept.
	PurgesRecords() bool
	PurgeRecordBatch(ctx context.Context, projectID string) (deleted int64, done bool, err error)
}

// RecordRetention trims the oldest Record entries past each project's
// retention and returns how many it removed.
type RecordRetention interface {
	Run(ctx context.Context) (int64, error)
}

// ProjectDeleteNotifier tells the operator about a project delete.
type ProjectDeleteNotifier interface {
	ProjectDeleteRequested(ctx context.Context, deleted domain.ProjectDelete) error
}

// ConnectionPurger removes connections revoked long enough ago.
type ConnectionPurger interface {
	PurgeRevoked(ctx context.Context, now time.Time) (int64, error)
}

// RetentionConfig wires Retention. Store, Projects and Connections are required.
type RetentionConfig struct {
	Store       RetentionStore
	Projects    ProjectPurger
	Connections ConnectionPurger
	// Alerts may be nil: the operator then has the log and the Record.
	Alerts ProjectDeleteNotifier
	// RunDaysLimit is the longest the deployment lets a project keep finished
	// runs; ok is false when it sets no limit. It may be nil.
	RunDaysLimit func(projectID string) (days int, ok bool)
	// PipelineDefault is how long the pipeline runs of a project without settings
	// of its own are kept. Zero or less is the default of the other runs.
	PipelineDefault time.Duration
	// Records, when set, is trimmed every RecordsInterval.
	Records         RecordRetention
	RecordsInterval time.Duration
	Locker          AdvisoryLocker
	Metrics         *telemetry.Metrics
	Logger          *slog.Logger
}

// Retention runs the background deletes.
type Retention struct {
	cfg    RetentionConfig
	logger *slog.Logger
	now    func() time.Time
}

// NewRetention returns a Retention over cfg.
func NewRetention(cfg RetentionConfig) *Retention {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Retention{cfg: cfg, logger: logger, now: time.Now}
}

type retentionJob struct {
	name     string
	lockID   int64
	interval time.Duration
	pass     func(ctx context.Context, now time.Time) (int64, error)
}

// Jobs returns the background deletes, one job for each.
func (r *Retention) Jobs() []Job {
	jobs := r.jobs()
	scheduled := make([]Job, 0, len(jobs))
	for _, job := range jobs {
		scheduled = append(scheduled, Job{
			Name: job.name, Long: true, Interval: job.interval, AtStart: true, Logger: r.logger,
			LockID: job.lockID, Locker: r.cfg.Locker,
			Pass: func(ctx context.Context) error { return r.pass(ctx, job) },
		})
	}
	if r.cfg.Records != nil {
		scheduled = append(scheduled, Job{
			Name: "retention_records", Long: true, Interval: r.cfg.RecordsInterval, Logger: r.logger,
			LockID: retentionRecordsLockID, Locker: r.cfg.Locker, Pass: r.trimRecords,
		})
	}
	return scheduled
}

// RunOnce makes one pass of every job.
func (r *Retention) RunOnce(ctx context.Context) error {
	var errs []error
	for _, job := range r.Jobs() {
		if err := job.RunOnce(ctx); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", job.Name, err))
		}
	}
	return errors.Join(errs...)
}

func (r *Retention) jobs() []retentionJob {
	return []retentionJob{
		{name: "retention_runs", lockID: retentionRunsLockID, interval: 5 * time.Minute, pass: r.deleteRuns},
		{name: "retention_events", lockID: retentionEventsLockID, interval: 10 * time.Minute, pass: r.deleteEvents},
		{name: "retention_deliveries", lockID: retentionDeliveriesLockID, interval: 10 * time.Minute, pass: r.deleteDeliveries},
		{name: "sweep_keys", lockID: retentionKeysLockID, interval: 5 * time.Minute, pass: r.sweepKeys},
		{name: "sweep_engine", lockID: retentionEngineLockID, interval: 15 * time.Minute, pass: r.sweepEngine},
		{name: "sweep_buffers", lockID: retentionBuffersLockID, interval: 15 * time.Minute, pass: r.sweepBuffers},
		{name: "announce_project_deletes", lockID: retentionAlertsLockID, interval: time.Minute, pass: r.announceProjectDeletes},
		{name: "purge_project", lockID: retentionPurgeLockID, interval: time.Hour, pass: r.purgeProjects},
		{name: "retention_deployments", lockID: retentionDeploymentsLockID, interval: time.Hour, pass: r.deleteDeployments},
		{name: "purge_connections", lockID: retentionConnectionsLockID, interval: time.Hour, pass: r.purgeConnections},
	}
}

func (r *Retention) pass(ctx context.Context, job retentionJob) error {
	// Every window is counted on the database clock, and a pass that cannot
	// read it deletes nothing.
	now, err := r.cfg.Store.DatabaseTime(ctx)
	if err != nil {
		r.record(ctx, job.name, 0, err)
		return err
	}
	deleted, err := job.pass(ctx, now)
	r.record(ctx, job.name, deleted, err)
	return err
}

// trimRecords runs Record retention. The trim reads the database clock itself,
// and the metric labels are its own, so it does not go through pass.
func (r *Retention) trimRecords(ctx context.Context) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "scheduler.Retention.TrimRecords")
	defer span.End()

	// A failed chain does not undo the others, so count what was removed first.
	deleted, err := r.cfg.Records.Run(ctx)
	status := "ok"
	if err != nil {
		status = "error"
	}
	if m := r.cfg.Metrics; m != nil {
		if deleted > 0 {
			m.ReaperRecordsDeleted.Add(ctx, deleted, metric.WithAttributes(attribute.String("type", "audit_events")))
			m.AuditRetentionDeleted.Add(ctx, deleted)
		}
		m.ReaperOperations.Add(ctx, 1, metric.WithAttributes(
			attribute.String("operation", "audit_retention"), attribute.String("status", status)))
	}
	if err != nil {
		return fmt.Errorf("trim records: %w", err)
	}
	return nil
}

func (r *Retention) record(ctx context.Context, job string, deleted int64, err error) {
	if deleted > 0 {
		r.logger.Info("retention job deleted rows", "job", job, "deleted", deleted)
	}
	m := r.cfg.Metrics
	if m == nil {
		return
	}
	status := "success"
	if err != nil {
		status = statusError
	}
	m.ReaperOperations.Add(ctx, 1, metric.WithAttributes(
		attribute.String("operation", job), attribute.String("status", status)))
	if deleted > 0 {
		m.ReaperRecordsDeleted.Add(ctx, deleted, metric.WithAttributes(attribute.String("type", job)))
	}
}

// deadline returns a check that is true while a pass may start another
// transaction.
func (r *Retention) deadline(ctx context.Context) func() bool {
	end := r.now().Add(retentionPassBudget)
	return func() bool { return ctx.Err() == nil && r.now().Before(end) }
}

// waitsForExport reports whether the analytics export is so far behind at now that
// nothing it may still read can be deleted. A pass asks once, before its first
// delete, and counts every age from the same now.
func (r *Retention) waitsForExport(ctx context.Context, system store.SystemScope, job string, now time.Time) (bool, error) {
	lagging, err := r.cfg.Store.AnalyticsExportLagging(ctx, system, now.Add(-retentionExportLag))
	if err != nil {
		return false, err
	}
	if lagging {
		r.logger.Warn("retention is waiting for the analytics export", "job", job, "older_than", retentionExportLag)
	}
	return lagging, nil
}

// sweepBatches repeats each sweep until it comes up short or the pass is out of
// time. One that fails does not stop the others.
func (r *Retention) sweepBatches(ctx context.Context, limit int, sweeps ...func(context.Context, int) (int64, error)) (int64, error) {
	var (
		deleted int64
		errs    []error
	)
	for _, sweep := range sweeps {
		for within := r.deadline(ctx); within(); {
			n, err := sweep(ctx, limit)
			deleted += n
			if err != nil {
				errs = append(errs, err)
				break
			}
			if n < int64(limit) {
				break
			}
		}
	}
	return deleted, errors.Join(errs...)
}

// deleteRuns takes one batch from each project in turn until none has runs past
// its retention, so a project with a long backlog does not hold up the others.
func (r *Retention) deleteRuns(ctx context.Context, now time.Time) (int64, error) {
	system := store.NewSystemScope("run_retention")
	if waits, err := r.waitsForExport(ctx, system, "retention_runs", now); err != nil || waits {
		return 0, err
	}
	pending, err := r.cfg.Store.ListRetentionProjects(ctx, system)
	if err != nil {
		return 0, err
	}
	// A pass that runs out of time must not always leave out the same projects.
	rand.Shuffle(len(pending), func(i, j int) { pending[i], pending[j] = pending[j], pending[i] })

	return r.deleteInRounds(ctx, pending, now)
}

// deleteInRounds takes one batch from each project in turn until none has runs past its
// retention or the pass is out of time.
func (r *Retention) deleteInRounds(ctx context.Context, pending []store.RetentionProject, now time.Time) (int64, error) {
	var (
		deleted int64
		errs    []error
		within  = r.deadline(ctx)
	)
	for len(pending) > 0 && within() {
		var more []store.RetentionProject
		for _, p := range pending {
			if !within() {
				break
			}
			n, err := r.deleteProjectRuns(ctx, p, now)
			if err != nil {
				errs = append(errs, err)
			}
			deleted += n
			if n > 0 {
				more = append(more, p)
			}
		}
		pending = more
	}
	return deleted, errors.Join(errs...)
}

func (r *Retention) deleteProjectRuns(ctx context.Context, p store.RetentionProject, now time.Time) (int64, error) {
	scope, err := store.NewProjectScope(p.ProjectID)
	if err != nil {
		return 0, fmt.Errorf("retention of project %s: %w", p.ProjectID, err)
	}
	finished, deadLetter := now.AddDate(0, 0, -p.RunsDays), now.AddDate(0, 0, -p.DeadLetterDays)
	pipelines := finished
	if !p.Own && r.cfg.PipelineDefault > 0 {
		pipelines = now.Add(-r.cfg.PipelineDefault)
	}
	if r.cfg.RunDaysLimit != nil {
		if limit, ok := r.cfg.RunDaysLimit(p.ProjectID); ok {
			longest := now.AddDate(0, 0, -limit)
			finished, deadLetter, pipelines = laterOf(finished, longest), laterOf(deadLetter, longest), laterOf(pipelines, longest)
		}
	}
	n, err := r.cfg.Store.DeleteRetainedRuns(ctx, scope, store.RunRetentionCutoffs{
		Finished: finished, DeadLetter: deadLetter,
	}, retentionRunBatch)
	if err != nil {
		return 0, fmt.Errorf("retention of project %s: %w", p.ProjectID, err)
	}
	// The job runs of a pipeline run go first, so that a pass can take both.
	m, err := r.cfg.Store.DeleteRetainedPipelineRuns(ctx, scope, pipelines, retentionPipelineBatch)
	if err != nil {
		return n, fmt.Errorf("retention of pipeline runs of project %s: %w", p.ProjectID, err)
	}
	return n + m, nil
}

func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// deleteEvents deletes the inbound events past their project's retention, unless
// the analytics export is behind.
func (r *Retention) deleteEvents(ctx context.Context, now time.Time) (int64, error) {
	system := store.NewSystemScope("event_retention")
	if waits, err := r.waitsForExport(ctx, system, "retention_events", now); err != nil || waits {
		return 0, err
	}
	return r.sweepBatches(ctx, retentionEventsBatch, func(ctx context.Context, limit int) (int64, error) {
		return r.cfg.Store.SweepRetainedEvents(ctx, system, now, limit)
	})
}

// deleteDeliveries deletes old deliveries that ended. The analytics export reads
// none, so it does not wait for it.
func (r *Retention) deleteDeliveries(ctx context.Context, now time.Time) (int64, error) {
	system := store.NewSystemScope("delivery_retention")
	before := now.Add(-retentionDeliveriesFor)
	return r.sweepBatches(ctx, retentionDeliveryBatch,
		func(ctx context.Context, limit int) (int64, error) {
			return r.cfg.Store.SweepWebhookDeliveries(ctx, system, before, limit)
		},
		func(ctx context.Context, limit int) (int64, error) {
			return r.cfg.Store.SweepNotificationDeliveries(ctx, system, before, limit)
		})
}

func (r *Retention) sweepKeys(ctx context.Context, _ time.Time) (int64, error) {
	return r.cfg.Store.SweepExpiredKeys(ctx, store.NewSystemScope("key_sweep"))
}

func (r *Retention) sweepEngine(ctx context.Context, _ time.Time) (int64, error) {
	system := store.NewSystemScope("engine_sweep")
	in := func(sweep func(context.Context, store.SystemScope, int) (int64, error)) func(context.Context, int) (int64, error) {
		return func(ctx context.Context, limit int) (int64, error) { return sweep(ctx, system, limit) }
	}
	return r.sweepBatches(ctx, retentionEngineBatch,
		in(r.cfg.Store.SweepReadyEvents), in(r.cfg.Store.SweepParkedRuns), in(r.cfg.Store.SweepDeadLetterEvents),
		in(r.cfg.Store.SweepIdleHealthScores), in(r.cfg.Store.SweepJobRunStats))
}

// sweepBuffers drops buffered triggers their poller never fired. Each is a
// trigger the caller was told would run, so a pass that drops any says so.
func (r *Retention) sweepBuffers(ctx context.Context, _ time.Time) (int64, error) {
	system := store.NewSystemScope("buffer_sweep")
	deleted, err := r.sweepBatches(ctx, retentionEngineBatch, func(ctx context.Context, limit int) (int64, error) {
		return r.cfg.Store.SweepStaleBuffers(ctx, system, limit)
	})
	if deleted > 0 {
		r.logger.Warn("dropped buffered triggers long past their fire time", "dropped", deleted)
	}
	return deleted, err
}

// purgeProjects purges the due projects and then the Records of purged ones. A
// project that fails is reported and does not stop the rest.
// announceProjectDeletes warns the operator of each new project delete: an entry
// in the platform chain, a log line, and a call to the operator webhook. It
// deletes nothing, so it counts nothing.
func (r *Retention) announceProjectDeletes(ctx context.Context, _ time.Time) (int64, error) {
	system := store.NewSystemScope("project_delete_alert")
	due, err := r.cfg.Store.ListUnannouncedProjectDeletes(ctx, system, retentionAlertBatch)
	if err != nil {
		return 0, err
	}
	var errs []error
	for _, deleted := range due {
		announced, err := r.cfg.Store.AnnounceProjectDelete(ctx, system, deleted)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !announced {
			continue
		}
		r.logger.Warn("project delete requested: its audit log can be erased unless the project is revived or held",
			"project_id", deleted.ProjectID, "org_id", deleted.OrgID,
			"deleted_at", deleted.DeletedAt.UTC(), "erase_after", deleted.EraseAfter().UTC())
		if r.cfg.Alerts == nil {
			continue
		}
		if err := r.cfg.Alerts.ProjectDeleteRequested(ctx, deleted); err != nil {
			r.logger.Error("the operator was not notified of a project delete",
				"project_id", deleted.ProjectID, "error", err)
		}
	}
	return 0, errors.Join(errs...)
}

func (r *Retention) purgeProjects(ctx context.Context, now time.Time) (int64, error) {
	within := r.deadline(ctx)
	due, err := r.cfg.Projects.Due(ctx, now)
	if err != nil {
		return 0, err
	}
	deleted, errs := purgeEach(due, within, func(projectID string) (int64, bool, error) {
		return r.cfg.Projects.PurgeBatch(ctx, projectID, now)
	})

	records, err := r.cfg.Projects.DueRecords(ctx)
	if err != nil {
		return deleted, errors.Join(append(errs, err)...)
	}
	if !r.cfg.Projects.PurgesRecords() {
		if len(records) > 0 {
			r.logger.Warn("kept the records of purged projects: DATABASE_PURGE_URL is not set",
				"projects_waiting", len(records))
		}
		return deleted, errors.Join(errs...)
	}
	entries, recordErrs := purgeEach(records, within, func(projectID string) (int64, bool, error) {
		return r.cfg.Projects.PurgeRecordBatch(ctx, projectID)
	})
	return deleted + entries, errors.Join(append(errs, recordErrs...)...)
}

// purgeEach repeats batch for each project until it is done or time runs out.
func purgeEach(
	projectIDs []string, within func() bool, batch func(projectID string) (int64, bool, error),
) (deleted int64, errs []error) {
	for _, projectID := range projectIDs {
		for within() {
			n, done, err := batch(projectID)
			deleted += n
			if err != nil {
				errs = append(errs, err)
				break
			}
			if done || n == 0 {
				break
			}
		}
	}
	return deleted, errs
}

// deleteDeployments deletes the deployments that no environment uses and no rollback goes to.
func (r *Retention) deleteDeployments(ctx context.Context, _ time.Time) (int64, error) {
	within := r.deadline(ctx)
	projects, err := r.cfg.Store.ListDeploymentRetentionProjects(ctx, store.NewSystemScope("deployment_retention"))
	if err != nil {
		return 0, err
	}
	// A pass that runs out of time must not always leave out the same projects.
	rand.Shuffle(len(projects), func(i, j int) { projects[i], projects[j] = projects[j], projects[i] })
	deleted, errs := purgeEach(projects, within, func(projectID string) (int64, bool, error) {
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			return 0, false, fmt.Errorf("deployment retention of project %s: %w", projectID, err)
		}
		n, err := r.cfg.Store.DeleteRetainedDeployments(ctx, scope, retentionDeploymentBatch)
		if err != nil {
			return 0, false, fmt.Errorf("deployment retention of project %s: %w", projectID, err)
		}
		return n, n < retentionDeploymentBatch, nil
	})
	return deleted, errors.Join(errs...)
}

func (r *Retention) purgeConnections(ctx context.Context, now time.Time) (int64, error) {
	return r.cfg.Connections.PurgeRevoked(ctx, now)
}
