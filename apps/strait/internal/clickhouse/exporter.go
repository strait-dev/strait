package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/httputil"
	"strait/internal/telemetry"
)

// ExporterConfig controls the async export worker behavior.
type ExporterConfig struct {
	BatchSize      int           // Max events per batch insert.
	FlushInterval  time.Duration // Max time between flushes.
	MaxBufferBytes int           // Max approximate bytes buffered before dropping oldest records.
	Enabled        bool          // Feature gate.
}

// RunEventRecord maps to the run_events ClickHouse table.
type RunEventRecord struct {
	EventID       string
	RunID         string
	ProjectID     string
	EnvironmentID string // empty for the whole project
	JobID         string
	EventType     string
	Level         string
	Message       string
	Metadata      string
	CreatedAt     time.Time
}

// RunAnalyticsRecord maps to the run_analytics ClickHouse table.
type RunAnalyticsRecord struct {
	RunID               string
	JobID               string
	ProjectID           string
	EnvironmentID       string // empty for the whole project
	Status              string
	ExecutionMode       string
	Attempt             int
	DurationMs          uint64
	QueueWaitMs         uint64
	CostMicrousd        int64
	ComputeCostMicrousd int64
	TriggeredBy         string
	Tags                string // JSON-encoded tags map
	JobVersionID        string
	CreatedAt           time.Time
	StartedAt           *time.Time
	FinishedAt          *time.Time
}

// PipelineApprovalEventRecord maps to the pipeline_approval_events ClickHouse table.
type PipelineApprovalEventRecord struct {
	ApprovalID    string
	PipelineRunID string
	StepRunID     string
	ProjectID     string
	EnvironmentID string // empty for the whole project
	Status        string
	RequestedAt   time.Time
	ApprovedAt    *time.Time
}

// JobMetadataRecord maps to the job_metadata ClickHouse table.
type JobMetadataRecord struct {
	JobID     string
	ProjectID string
	Slug      string
}

// EventTriggerEventRecord maps to the event_trigger_events ClickHouse table.
type EventTriggerEventRecord struct {
	TriggerID      string
	EventKey       string
	ProjectID      string
	EnvironmentID  string // empty for the whole project
	SourceType     string
	Status         string
	TimeoutSecs    uint32
	WaitDurationMs uint64
	CreatedAt      time.Time
	ReceivedAt     *time.Time
}

// PipelineRunAnalyticsRecord maps to the pipeline_run_analytics ClickHouse table.
type PipelineRunAnalyticsRecord struct {
	PipelineRunID string
	PipelineID    string
	ProjectID     string
	EnvironmentID string // empty for the whole project
	Status        string
	TriggeredBy   string
	StepCount     uint16
	DurationMs    uint64
	CreatedAt     time.Time
	StartedAt     *time.Time
	FinishedAt    *time.Time
}

// PipelineStepAnalyticsRecord maps to the pipeline_step_analytics ClickHouse table.
type PipelineStepAnalyticsRecord struct {
	StepRunID     string
	PipelineRunID string
	PipelineID    string
	ProjectID     string
	EnvironmentID string // empty for the whole project
	StepRef       string
	Status        string
	DurationMs    uint64
	Attempt       uint8
	Error         string
	CreatedAt     time.Time
	StartedAt     *time.Time
	FinishedAt    *time.Time
}

// WebhookDeliveryEventRecord maps to the webhook_delivery_events ClickHouse table.
type WebhookDeliveryEventRecord struct {
	DeliveryID     string
	RunID          string
	JobID          string
	ProjectID      string
	WebhookURL     string
	Status         string
	Attempts       uint8
	LastStatusCode uint16
	DurationMs     uint64
	EventType      string
	CreatedAt      time.Time
	DeliveredAt    *time.Time
}

// BillingEventRecord maps to the billing_events ClickHouse table.
type BillingEventRecord struct {
	Timestamp time.Time
	OrgID     string
	ProjectID string
	EventType string // "gate_rejected", "spending_limit_hit", "plan_changed", "addon_purchased"
	Feature   string // e.g. "canary_deployments", "large-2x", "http_mode"
	PlanTier  string
	Details   string // JSON blob
}

const (
	// defaultFlushTimeout bounds one periodic insert; defaultFinalFlushTimeout
	// bounds the last one, which Stop and the shutdown wait for.
	defaultFlushTimeout      = 15 * time.Second
	defaultFinalFlushTimeout = 10 * time.Second

	// maxFlushRetries is the maximum number of consecutive flush failures before
	// a batch is dropped to prevent unbounded growth.
	maxFlushRetries = 2

	// defaultMaxBufferBytes caps queued ClickHouse export records by approximate
	// in-memory payload size. The record-count cap alone does not protect the
	// exporter from large event metadata or failure messages.
	defaultMaxBufferBytes = 16 << 20
)

// The reasons a record is dropped, as the attribute of the drop counter. The
// options are built once so that counting a drop allocates nothing.
var (
	dropOverflow    = dropReason("overflow")
	dropOversize    = dropReason("oversize")
	dropFlushFailed = dropReason("flush_failed")
)

func dropReason(reason string) []metric.AddOption {
	return []metric.AddOption{metric.WithAttributeSet(attribute.NewSet(attribute.String("reason", reason)))}
}

// ExporterMetrics holds optional OTel counters for exporter observability.
type ExporterMetrics struct {
	DroppedRecords metric.Int64Counter
	FlushFailures  metric.Int64Counter
}

// Exporter batches events and periodically flushes them to ClickHouse.
type Exporter struct {
	client  *Client
	config  ExporterConfig
	logger  *slog.Logger
	metrics *ExporterMetrics

	mu                  sync.Mutex
	queue               recordRing
	consecutiveFailures int
	// unreportedDrops counts drops since the last flush logged them.
	unreportedDrops atomic.Int64
	stopping        atomic.Bool
	stopOnce        sync.Once
	stopCh          chan struct{}
	// loop holds the flush loop from Start on. It is nil before.
	loop *tick.Scope

	// flushTimeout and finalFlushTimeout override the defaults when set.
	flushTimeout      time.Duration
	finalFlushTimeout time.Duration
}

const defaultFlushInterval = 5 * time.Second

// NewExporter creates a new async exporter. Returns nil if client is nil or disabled.
func NewExporter(client *Client, config ExporterConfig, logger *slog.Logger) *Exporter {
	if client == nil || !config.Enabled {
		return nil
	}
	if config.BatchSize <= 0 {
		config.BatchSize = 1000
	}
	if config.FlushInterval <= 0 {
		config.FlushInterval = defaultFlushInterval
	}
	if config.MaxBufferBytes <= 0 {
		config.MaxBufferBytes = defaultMaxBufferBytes
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Exporter{
		client: client,
		config: config,
		logger: logger,
		stopCh: make(chan struct{}),
	}
}

// WithMetrics attaches optional OTel counters to the exporter.
func (e *Exporter) WithMetrics(m *ExporterMetrics) *Exporter {
	if e == nil {
		return nil
	}
	e.metrics = m
	return e
}

// Enqueue adds a record to the export buffer, dropping the oldest records when
// the buffer is at its cap. Safe for concurrent use. Returns false if the
// exporter is stopping or the record is too large to retain within the
// byte-size buffer cap.
func (e *Exporter) Enqueue(record any) bool {
	if e == nil || e.stopping.Load() {
		return false
	}
	size := estimateRecordBytes(record)
	if size > e.maxBufferBytes() {
		e.countDropped(dropOversize, 1)
		return false
	}

	e.mu.Lock()
	e.queue.pushBack(queuedRecord{record: record, size: size})
	dropped := 0
	for e.overCapLocked() {
		e.queue.popFront()
		dropped++
	}
	e.mu.Unlock()

	e.countDropped(dropOverflow, dropped)
	return true
}

// Start begins the background flush loop. Only the first call starts one.
func (e *Exporter) Start(ctx context.Context) {
	if e == nil || e.loop != nil {
		return
	}
	// The loop watches ctx itself and flushes once more after it ended, so its scope must not end
	// with ctx.
	e.loop = tick.Open(context.WithoutCancel(ctx), 1)
	e.loop.Go("clickhouse exporter", func(context.Context) (tick.None, error) {
		e.run(ctx)
		return tick.None{}, nil
	})
}

// Stop signals the exporter to flush remaining records and shut down.
// Records enqueued after Stop() returns are silently dropped.
// Safe to call multiple times, and without Start; each call waits for the loop.
func (e *Exporter) Stop() {
	if e == nil {
		return
	}
	e.stopOnce.Do(func() {
		e.stopping.Store(true)
		close(e.stopCh)
	})
	if e.loop == nil {
		return
	}
	// The timeout of the last flush bounds this wait.
	if err := e.loop.Close(context.Background()); err != nil {
		e.logger.Error("clickhouse exporter loop failed", "error", err)
	}
}

// PendingCount returns the number of records waiting to be flushed.
func (e *Exporter) PendingCount() int {
	if e == nil {
		return 0
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.queue.count
}

// PendingSnapshot returns a copy of queued records for diagnostics and tests.
func (e *Exporter) PendingSnapshot() []any {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.queue.records()
}

// run flushes until ctx ends or Stop is called, and then once more. A flush that panics loses its
// batch and not the loop.
func (e *Exporter) run(ctx context.Context) {
	ticker := time.NewTicker(e.config.FlushInterval)
	defer ticker.Stop()

	flush := func(ctx context.Context, timeout time.Duration) {
		telemetry.RunRecovered("clickhouse exporter", func() { e.flushWithin(ctx, timeout) })
	}
	for {
		select {
		case <-ticker.C:
			flush(ctx, e.flushTimeoutOrDefault())
		case <-e.stopCh:
			// ctx can have ended in the same moment, and must not fail the last flush.
			flush(context.WithoutCancel(ctx), e.finalFlushTimeoutOrDefault())
			return
		case <-ctx.Done():
			flush(context.WithoutCancel(ctx), e.finalFlushTimeoutOrDefault())
			return
		}
	}
}

// countDropped counts dropped records. It does not log: while ClickHouse is
// stalled every Enqueue drops, so the next flush reports the total once.
func (e *Exporter) countDropped(reason []metric.AddOption, n int) {
	if n == 0 {
		return
	}
	e.unreportedDrops.Add(int64(n))
	if e.metrics != nil && e.metrics.DroppedRecords != nil {
		e.metrics.DroppedRecords.Add(context.Background(), int64(n), reason...)
	}
}

func (e *Exporter) logDropped() {
	if n := e.unreportedDrops.Swap(0); n > 0 {
		e.logger.Warn("clickhouse exporter dropped records",
			"dropped", n,
			"max_records", e.maxBufferRecords(),
			"max_bytes", e.maxBufferBytes(),
		)
	}
}

// flush sends the buffered records within the periodic flush timeout.
func (e *Exporter) flush(ctx context.Context) { e.flushWithin(ctx, e.flushTimeoutOrDefault()) }

func (e *Exporter) flushTimeoutOrDefault() time.Duration {
	if e.flushTimeout > 0 {
		return e.flushTimeout
	}
	return defaultFlushTimeout
}

func (e *Exporter) finalFlushTimeoutOrDefault() time.Duration {
	if e.finalFlushTimeout > 0 {
		return e.finalFlushTimeout
	}
	return defaultFinalFlushTimeout
}

// flushWithin sends the buffered records and gives the insert at most timeout.
// ClickHouse is never required for correctness, so a stalled server must cost
// this loop one timeout and must never hold Stop, and so the shutdown, open.
func (e *Exporter) flushWithin(ctx context.Context, timeout time.Duration) {
	e.logDropped()

	e.mu.Lock()
	taken := e.queue
	if taken.count > 0 {
		e.queue = recordRing{}
	}
	e.mu.Unlock()
	if taken.count == 0 {
		return
	}

	batch := taken.records()
	flushCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err := e.client.EnsureSchema(flushCtx)
	if err == nil {
		err = e.insertBatch(flushCtx, batch)
	}
	if err != nil {
		e.logger.Error("clickhouse exporter flush failed", "count", len(batch), "error", err)
		if e.metrics != nil && e.metrics.FlushFailures != nil {
			e.metrics.FlushFailures.Add(ctx, 1)
		}
		e.retryOrDrop(taken) //nolint:contextcheck // a drop is counted even when the flush context ended
		return
	}
	e.mu.Lock()
	e.consecutiveFailures = 0
	e.mu.Unlock()
}

// retryOrDrop requeues a batch that failed to insert, until it has failed too
// often in a row.
func (e *Exporter) retryOrDrop(failed recordRing) {
	e.mu.Lock()
	e.consecutiveFailures++
	attempt := e.consecutiveFailures
	if attempt > maxFlushRetries {
		e.mu.Unlock()
		e.logger.Error("clickhouse dropping batch after max retries", "dropped", failed.count)
		e.countDropped(dropFlushFailed, failed.count)
		return
	}
	dropped := e.requeueLocked(failed)
	e.mu.Unlock()

	e.logger.Warn("clickhouse requeued failed batch", "attempt", attempt, "dropped", dropped)
	e.countDropped(dropOverflow, dropped)
}

// requeueLocked puts a failed batch back ahead of what arrived during its
// flush, and drops the newest records until the bounds hold, so the batch keeps
// its place for the retry.
func (e *Exporter) requeueLocked(failed recordRing) int {
	for e.queue.count > 0 {
		failed.pushBack(e.queue.popFront())
	}
	e.queue = failed
	dropped := 0
	for e.overCapLocked() {
		e.queue.popBack()
		dropped++
	}
	return dropped
}

func (e *Exporter) overCapLocked() bool {
	return e.queue.count > 0 && (e.queue.count > e.maxBufferRecords() || e.queue.bytes > e.maxBufferBytes())
}

func (e *Exporter) maxBufferRecords() int {
	if e == nil || e.config.BatchSize <= 0 {
		return 1000 * 10
	}
	return e.config.BatchSize * 10
}

type exportRecordBatch struct {
	events            []RunEventRecord
	analytics         []RunAnalyticsRecord
	approvals         []PipelineApprovalEventRecord
	jobMeta           []JobMetadataRecord
	webhookDeliveries []WebhookDeliveryEventRecord
	pipelineRuns      []PipelineRunAnalyticsRecord
	pipelineSteps     []PipelineStepAnalyticsRecord
	eventTriggers     []EventTriggerEventRecord
	billing           []BillingEventRecord
}

func (b *exportRecordBatch) add(logger *slog.Logger, rec any) {
	switch r := rec.(type) {
	case RunEventRecord:
		b.events = append(b.events, sanitizeRunEventRecord(r))
	case RunAnalyticsRecord:
		b.analytics = append(b.analytics, r)
	case PipelineApprovalEventRecord:
		b.approvals = append(b.approvals, r)
	case JobMetadataRecord:
		b.jobMeta = append(b.jobMeta, r)
	case WebhookDeliveryEventRecord:
		b.webhookDeliveries = append(b.webhookDeliveries, sanitizeWebhookDeliveryEventRecord(r))
	case PipelineRunAnalyticsRecord:
		b.pipelineRuns = append(b.pipelineRuns, r)
	case PipelineStepAnalyticsRecord:
		b.pipelineSteps = append(b.pipelineSteps, r)
	case EventTriggerEventRecord:
		b.eventTriggers = append(b.eventTriggers, r)
	case BillingEventRecord:
		b.billing = append(b.billing, r)
	default:
		logger.Warn("clickhouse exporter: unknown record type", "type", fmt.Sprintf("%T", rec))
	}
}

func (b *exportRecordBatch) insert(ctx context.Context, e *Exporter, insertedAt time.Time) error {
	var errs []error
	errs = appendBatchInsertError(ctx, errs, tableRunEvents, b.events, at(insertedAt, e.insertRunEvents))
	errs = appendBatchInsertError(ctx, errs, tableRunAnalytics, b.analytics, at(insertedAt, e.insertRunAnalytics))
	errs = appendBatchInsertError(ctx, errs, tablePipelineApprovals, b.approvals, at(insertedAt, e.insertPipelineApprovalEvents))
	errs = appendBatchInsertError(ctx, errs, "job_metadata", b.jobMeta, e.insertJobMetadata)
	errs = appendBatchInsertError(ctx, errs, "webhook_delivery_events", b.webhookDeliveries, e.insertWebhookDeliveryEvents)
	errs = appendBatchInsertError(ctx, errs, tablePipelineRuns, b.pipelineRuns, at(insertedAt, e.insertPipelineRunAnalytics))
	errs = appendBatchInsertError(ctx, errs, tablePipelineSteps, b.pipelineSteps, at(insertedAt, e.insertPipelineStepAnalytics))
	errs = appendBatchInsertError(ctx, errs, tableEventTriggers, b.eventTriggers, at(insertedAt, e.insertEventTriggerEvents))
	errs = appendBatchInsertError(ctx, errs, "billing_events", b.billing, e.insertBillingEvents)

	if len(errs) > 0 {
		return fmt.Errorf("batch insert errors: %w", errors.Join(errs...))
	}
	return nil
}

// at gives an insert the time its rows are filed under.
func at[T any](insertedAt time.Time, insert func(context.Context, time.Time, []T) error) func(context.Context, []T) error {
	return func(ctx context.Context, records []T) error { return insert(ctx, insertedAt, records) }
}

func appendBatchInsertError[T any](
	ctx context.Context,
	errs []error,
	table string,
	records []T,
	insert func(context.Context, []T) error,
) []error {
	if len(records) == 0 {
		return errs
	}
	if err := insert(ctx, records); err != nil {
		return append(errs, fmt.Errorf("%s: %w", table, err))
	}
	return errs
}

func (b *exportRecordBatch) logFlush(logger *slog.Logger) {
	logger.Debug("clickhouse exporter flushed batch",
		"events", len(b.events),
		"analytics", len(b.analytics),
		"approvals", len(b.approvals),
		"job_metadata", len(b.jobMeta),
		"webhook_deliveries", len(b.webhookDeliveries),
		"pipeline_runs", len(b.pipelineRuns),
		"pipeline_steps", len(b.pipelineSteps),
		"event_triggers", len(b.eventTriggers),
		"billing_events", len(b.billing),
	)
}

func (e *Exporter) maxBufferBytes() int {
	if e == nil || e.config.MaxBufferBytes <= 0 {
		return defaultMaxBufferBytes
	}
	return e.config.MaxBufferBytes
}

// insertBatch writes a batch of records to ClickHouse, grouped by record type.
func (e *Exporter) insertBatch(ctx context.Context, batch []any) error {
	return e.insertBatchAt(ctx, time.Now(), batch)
}

func (e *Exporter) insertBatchAt(ctx context.Context, insertedAt time.Time, batch []any) error {
	if len(batch) == 0 || e.client == nil {
		return nil
	}

	records := exportRecordBatch{}
	for _, rec := range batch {
		records.add(e.logger, rec)
	}

	if err := records.insert(ctx, e, insertedAt); err != nil {
		return err
	}
	records.logFlush(e.logger)
	return nil
}

func (e *Exporter) insertRunEvents(ctx context.Context, insertedAt time.Time, records []RunEventRecord) error {
	const row = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	query := "INSERT INTO run_events (event_id, run_id, project_id, environment_id, job_id, event_type, level, message_class, metadata_redacted, created_at, inserted_at) VALUES "
	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)*11)

	for i := range records {
		r := sanitizeRunEventRecord(records[i])
		placeholders[i] = row
		args = append(args, r.EventID, r.RunID, r.ProjectID, r.EnvironmentID, r.JobID, r.EventType, r.Level, r.Message, r.Metadata, r.CreatedAt, insertedAt)
	}

	return e.client.Exec(ctx, query+strings.Join(placeholders, ", "), args...)
}

func (e *Exporter) insertRunAnalytics(ctx context.Context, insertedAt time.Time, records []RunAnalyticsRecord) error {
	const row = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	query := "INSERT INTO run_analytics " +
		"(run_id, job_id, project_id, environment_id, status, execution_mode, attempt, duration_ms, queue_wait_ms, " +
		"cost_microusd, compute_cost_microusd, triggered_by, tags, job_version_id, created_at, started_at, finished_at, inserted_at) VALUES "
	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)*18)

	for i := range records {
		r := &records[i]
		placeholders[i] = row
		args = append(args, r.RunID, r.JobID, r.ProjectID, r.EnvironmentID, r.Status, r.ExecutionMode,
			r.Attempt, r.DurationMs, r.QueueWaitMs, r.CostMicrousd, r.ComputeCostMicrousd, r.TriggeredBy,
			r.Tags, r.JobVersionID, r.CreatedAt, r.StartedAt, r.FinishedAt, insertedAt)
	}

	return e.client.Exec(ctx, query+strings.Join(placeholders, ", "), args...)
}

func (e *Exporter) insertPipelineApprovalEvents(ctx context.Context, insertedAt time.Time, records []PipelineApprovalEventRecord) error {
	const row = "(?, ?, ?, ?, ?, ?, ?, ?, ?)"
	query := "INSERT INTO pipeline_approval_events (approval_id, pipeline_run_id, step_run_id, project_id, environment_id, status, requested_at, approved_at, inserted_at) VALUES "
	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)*9)

	for i := range records {
		r := &records[i]
		placeholders[i] = row
		args = append(args, r.ApprovalID, r.PipelineRunID, r.StepRunID, r.ProjectID, r.EnvironmentID,
			r.Status, r.RequestedAt, r.ApprovedAt, insertedAt)
	}

	return e.client.Exec(ctx, query+strings.Join(placeholders, ", "), args...)
}

func (e *Exporter) insertJobMetadata(ctx context.Context, records []JobMetadataRecord) error {
	const row = "(?, ?, ?)"
	query := "INSERT INTO job_metadata (job_id, project_id, slug) VALUES "
	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)*3)

	for i, r := range records {
		placeholders[i] = row
		args = append(args, r.JobID, r.ProjectID, r.Slug)
	}

	return e.client.Exec(ctx, query+strings.Join(placeholders, ", "), args...)
}

func (e *Exporter) insertEventTriggerEvents(ctx context.Context, insertedAt time.Time, records []EventTriggerEventRecord) error {
	const row = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	query := "INSERT INTO event_trigger_events " +
		"(trigger_id, event_key, project_id, environment_id, source_type, status, timeout_secs, wait_duration_ms, created_at, received_at, inserted_at) VALUES "
	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)*11)

	for i := range records {
		r := &records[i]
		placeholders[i] = row
		args = append(args, r.TriggerID, r.EventKey, r.ProjectID, r.EnvironmentID, r.SourceType,
			r.Status, r.TimeoutSecs, r.WaitDurationMs, r.CreatedAt, r.ReceivedAt, insertedAt)
	}

	return e.client.Exec(ctx, query+strings.Join(placeholders, ", "), args...)
}

func (e *Exporter) insertPipelineRunAnalytics(ctx context.Context, insertedAt time.Time, records []PipelineRunAnalyticsRecord) error {
	const row = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	query := "INSERT INTO pipeline_run_analytics " +
		"(pipeline_run_id, pipeline_id, project_id, environment_id, status, triggered_by, step_count, duration_ms, created_at, started_at, finished_at, inserted_at) VALUES "
	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)*12)

	for i := range records {
		r := &records[i]
		placeholders[i] = row
		args = append(args, r.PipelineRunID, r.PipelineID, r.ProjectID, r.EnvironmentID, r.Status, r.TriggeredBy,
			r.StepCount, r.DurationMs, r.CreatedAt, r.StartedAt, r.FinishedAt, insertedAt)
	}

	return e.client.Exec(ctx, query+strings.Join(placeholders, ", "), args...)
}

func (e *Exporter) insertPipelineStepAnalytics(ctx context.Context, insertedAt time.Time, records []PipelineStepAnalyticsRecord) error {
	const row = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	query := "INSERT INTO pipeline_step_analytics " +
		"(step_run_id, pipeline_run_id, pipeline_id, project_id, environment_id, step_ref, status, duration_ms, attempt, error, created_at, started_at, finished_at, inserted_at) VALUES "
	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)*14)

	for i := range records {
		r := &records[i]
		placeholders[i] = row
		args = append(args, r.StepRunID, r.PipelineRunID, r.PipelineID, r.ProjectID, r.EnvironmentID, r.StepRef,
			r.Status, r.DurationMs, r.Attempt, r.Error, r.CreatedAt, r.StartedAt, r.FinishedAt, insertedAt)
	}

	return e.client.Exec(ctx, query+strings.Join(placeholders, ", "), args...)
}

func sanitizeRunEventRecord(r RunEventRecord) RunEventRecord {
	r.Message = safeRunEventAnalyticsMessage(r)
	if strings.TrimSpace(r.Metadata) != "" {
		r.Metadata = "{}"
	}
	return r
}

func safeRunEventAnalyticsMessage(r RunEventRecord) string {
	if strings.EqualFold(strings.TrimSpace(r.Level), "error") {
		return safeRunFailureReason(r.Message)
	}
	switch normalizedAnalyticsLabel(r.EventType) {
	case "run_started", "run_completed", "run_failed", "run_timed_out", "run_canceled", "run_retrying", "run_snoozed":
		return normalizedAnalyticsLabel(r.EventType)
	}
	switch normalizedAnalyticsLabel(r.Level) {
	case "debug", "info", "warn", "warning", "error":
		return "level_" + normalizedAnalyticsLabel(r.Level)
	default:
		return "run_event"
	}
}

func normalizedAnalyticsLabel(label string) string {
	label = strings.ToLower(strings.TrimSpace(label))
	if label == "" || len(label) > 64 {
		return ""
	}
	for _, r := range label {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			continue
		}
		return ""
	}
	return label
}

func sanitizeWebhookDeliveryEventRecord(r WebhookDeliveryEventRecord) WebhookDeliveryEventRecord {
	r.WebhookURL = httputil.RedactURLForLog(r.WebhookURL)
	return r
}

func (e *Exporter) insertWebhookDeliveryEvents(ctx context.Context, records []WebhookDeliveryEventRecord) error {
	const row = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	query := "INSERT INTO webhook_delivery_events " +
		"(delivery_id, run_id, job_id, project_id, webhook_host, status, attempts, last_status_code, duration_ms, event_type, created_at, delivered_at) VALUES "
	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)*12)

	for i := range records {
		r := sanitizeWebhookDeliveryEventRecord(records[i])
		placeholders[i] = row
		args = append(args, r.DeliveryID, r.RunID, r.JobID, r.ProjectID, r.WebhookURL,
			r.Status, r.Attempts, r.LastStatusCode, r.DurationMs, r.EventType, r.CreatedAt, r.DeliveredAt)
	}

	return e.client.Exec(ctx, query+strings.Join(placeholders, ", "), args...)
}

func (e *Exporter) insertBillingEvents(ctx context.Context, records []BillingEventRecord) error {
	const row = "(?, ?, ?, ?, ?, ?, ?)"
	query := "INSERT INTO billing_events (timestamp, org_id, project_id, event_type, feature, plan_tier, details) VALUES "
	placeholders := make([]string, len(records))
	args := make([]any, 0, len(records)*7)

	for i, r := range records {
		placeholders[i] = row
		args = append(args, r.Timestamp, r.OrgID, r.ProjectID, r.EventType, r.Feature, r.PlanTier, r.Details)
	}

	return e.client.Exec(ctx, query+strings.Join(placeholders, ", "), args...)
}
