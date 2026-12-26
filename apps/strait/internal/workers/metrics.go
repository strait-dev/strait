package workers

import (
	"context"
	"errors"
	"slices"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var grpcMetrics = newWorkerPlaneMetrics()

type workerPlaneMetrics struct {
	streamsOpen       metric.Int64UpDownCounter
	streamDisconnects metric.Int64Counter
	dispatchE2E       metric.Float64Histogram
	apiKeyRechecks    metric.Int64Counter
	tokenRefreshes    metric.Int64Counter
	renewalFailures   metric.Int64Counter
	livenessFlushes   metric.Int64Counter
	livenessRows      metric.Int64Counter
	logLines          metric.Int64Counter
	messagesDelayed   metric.Int64Counter
	acks              metric.Int64Counter
	gatewayTasks      metric.Int64Counter
	gatewayErrors     metric.Int64Counter
	auditGroupCommits metric.Int64Counter
	auditGroupItems   metric.Int64Histogram
	auditGroupCommit  metric.Float64Histogram
	auditGroupWait    metric.Float64Histogram
	auditLost         metric.Int64Counter
}

func newWorkerPlaneMetrics() workerPlaneMetrics {
	meter := otel.Meter("strait/grpc_worker")
	streamsOpen, _ := meter.Int64UpDownCounter(
		"strait_grpc_worker_streams_open",
		metric.WithDescription("Open gRPC worker streams, each counted once, by the kind of its queues: default, custom or mixed"),
		metric.WithUnit("1"),
	)
	streamDisconnects, _ := meter.Int64Counter(
		"strait_grpc_worker_stream_disconnects_total",
		metric.WithDescription("gRPC worker stream disconnects by reason"),
		metric.WithUnit("1"),
	)
	dispatchE2E, _ := meter.Float64Histogram(
		"strait_grpc_run_dispatch_e2e_seconds",
		metric.WithDescription("End-to-end gRPC worker dispatch latency from assignment to result"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
	)
	apiKeyRechecks, _ := meter.Int64Counter(
		"strait_grpc_worker_api_key_rechecks_total",
		metric.WithDescription("API key re-reads of open streams, after a control channel gap or for a token refresh, by outcome"),
		metric.WithUnit("1"),
	)
	tokenRefreshes, _ := meter.Int64Counter(
		"strait_grpc_worker_token_refreshes_total",
		metric.WithDescription("Connection token refreshes by outcome: refreshed, refused, key_ended or unavailable"),
		metric.WithUnit("1"),
	)
	renewalFailures, _ := meter.Int64Counter(
		"strait_grpc_worker_connection_renewal_failures_total",
		metric.WithDescription("Failed worker connection reservation renewals: tolerated, or the lease ended"),
		metric.WithUnit("1"),
	)
	livenessFlushes, _ := meter.Int64Counter(
		"strait_grpc_worker_liveness_flushes_total",
		metric.WithDescription("Writes of worker stream liveness by result"),
		metric.WithUnit("1"),
	)
	livenessRows, _ := meter.Int64Counter(
		"strait_grpc_worker_liveness_rows_total",
		metric.WithDescription("Worker rows sent in liveness writes"),
		metric.WithUnit("1"),
	)
	m := workerPlaneMetrics{
		streamsOpen:       streamsOpen,
		streamDisconnects: streamDisconnects,
		dispatchE2E:       dispatchE2E,
		apiKeyRechecks:    apiKeyRechecks,
		tokenRefreshes:    tokenRefreshes,
		renewalFailures:   renewalFailures,
		livenessFlushes:   livenessFlushes,
		livenessRows:      livenessRows,
	}
	m.registerMessageInstruments(meter)
	m.registerGatewayInstruments(meter)
	m.registerAuditInstruments(meter)
	return m
}

// registerMessageInstruments adds the instruments of what workers send besides results.
func (m *workerPlaneMetrics) registerMessageInstruments(meter metric.Meter) {
	m.logLines, _ = meter.Int64Counter(
		"strait_grpc_worker_log_lines_total",
		metric.WithDescription("Worker log lines by result: published, dropped (queue full), or failed"),
		metric.WithUnit("1"),
	)
	m.acks, _ = meter.Int64Counter(
		"strait_grpc_worker_acks_total",
		metric.WithDescription("Task acknowledgements by result: stored, merged (written with the result), or dropped"),
		metric.WithUnit("1"),
	)
	m.messagesDelayed, _ = meter.Int64Counter(
		"strait_grpc_worker_messages_delayed_total",
		metric.WithDescription("Log lines and tool messages that waited because their stream was over its message limit"),
		metric.WithUnit("1"),
	)
}

// registerGatewayInstruments adds the instruments of a gateway's delivery loop.
func (m *workerPlaneMetrics) registerGatewayInstruments(meter metric.Meter) {
	m.gatewayTasks, _ = meter.Int64Counter(
		"strait_grpc_worker_gateway_tasks_total",
		metric.WithDescription("Tasks a gateway claimed, by result: queued, unreachable, no_slot, queue_full or not_built"),
		metric.WithUnit("1"),
	)
	m.gatewayErrors, _ = meter.Int64Counter(
		"strait_grpc_worker_gateway_errors_total",
		metric.WithDescription("Failed statements of a gateway's delivery loop by step"),
		metric.WithUnit("1"),
	)
}

// registerAuditInstruments adds the instruments of the audit group commit.
func (m *workerPlaneMetrics) registerAuditInstruments(meter metric.Meter) {
	m.auditGroupCommits, _ = meter.Int64Counter(
		"strait_grpc_worker_audit_group_commits_total",
		metric.WithDescription("Group commits of worker lifecycle audit events by result"),
		metric.WithUnit("1"),
	)
	m.auditGroupItems, _ = meter.Int64Histogram(
		"strait_grpc_worker_audit_group_batch_items",
		metric.WithDescription("Worker lifecycle audit events in one group commit"),
		metric.WithUnit("1"),
		metric.WithExplicitBucketBoundaries(1, 2, 4, 8, 16, 32, 64, 128, 256),
	)
	m.auditGroupCommit, _ = meter.Float64Histogram(
		"strait_grpc_worker_audit_group_commit_seconds",
		metric.WithDescription("Duration of one group commit of worker lifecycle audit events"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 10),
	)
	m.auditGroupWait, _ = meter.Float64Histogram(
		"strait_grpc_worker_audit_group_wait_seconds",
		metric.WithDescription("How long a worker lifecycle audit event waits from submit to commit"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 10),
	)
	// The counter of the API's audit writer, with the same help text, which Prometheus wants for one
	// name (internal/telemetry/metrics.go).
	m.auditLost, _ = meter.Int64Counter(
		"strait_audit_events_dropped_total",
		metric.WithDescription("Total audit events stored nowhere (rejected or unwritable), labeled by reason"),
		metric.WithUnit("1"),
	)
}

type logLineResult string

const (
	logLinePublished logLineResult = "published"
	logLineDropped   logLineResult = "dropped"
	logLineFailed    logLineResult = "failed"
)

func recordWorkerLogLines(ctx context.Context, result logLineResult, lines int) {
	grpcMetrics.logLines.Add(ctx, int64(lines), metric.WithAttributes(attribute.String("result", string(result))))
}

type ackResult string

const (
	ackStored  ackResult = "stored"
	ackMerged  ackResult = "merged"
	ackDropped ackResult = "dropped"
)

func recordWorkerAcks(ctx context.Context, result ackResult, acks int) {
	grpcMetrics.acks.Add(ctx, int64(acks), metric.WithAttributes(attribute.String("result", string(result))))
}

func recordWorkerLivenessFlush(ctx context.Context, rows int, err error) {
	result := "ok"
	if err != nil {
		result = fieldError
	}
	grpcMetrics.livenessFlushes.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	grpcMetrics.livenessRows.Add(ctx, int64(rows))
}

// recordGatewayDelivery counts one claimed task by what became of it.
func recordGatewayDelivery(ctx context.Context, err error) {
	result := "queued"
	switch {
	case errors.Is(err, ErrTargetUnreachable):
		result = "unreachable"
	case errors.Is(err, errNoFreeSlot):
		result = "no_slot"
	case errors.Is(err, errSendQueueFull):
		result = "queue_full"
	case err != nil:
		result = "not_built"
	}
	grpcMetrics.gatewayTasks.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func recordGatewayDeliveryError(ctx context.Context, step string) {
	grpcMetrics.gatewayErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("step", step)))
}

// recordWorkerStreamsOpen counts one stream, once for all its queues: the sum of the metric is the number
// of open streams.
func recordWorkerStreamsOpen(ctx context.Context, queues []string, delta int64) {
	grpcMetrics.streamsOpen.Add(ctx, delta, metric.WithAttributes(attribute.String("queue_kind", workerQueueMetricKind(queues))))
}

// workerQueueMetricKind says which kind of queue a stream serves without naming one: only the default
// queue, only queues of the customer, or both.
func workerQueueMetricKind(queues []string) string {
	isDefault := func(queue string) bool { return queue == "" || queue == wordDefault }
	switch {
	case !slices.ContainsFunc(queues, func(queue string) bool { return !isDefault(queue) }):
		return wordDefault
	case slices.ContainsFunc(queues, isDefault):
		return "mixed"
	default:
		return "custom"
	}
}

func recordWorkerStreamDisconnect(ctx context.Context, reason string) {
	if reason == "" {
		reason = wordUnknown
	}
	grpcMetrics.streamDisconnects.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
}

func recordGRPCDispatchE2E(ctx context.Context, started time.Time) {
	if started.IsZero() {
		return
	}
	grpcMetrics.dispatchE2E.Record(ctx, time.Since(started).Seconds())
}

func recordWorkerConnectionRenewalFailure(ctx context.Context, outcome string) {
	grpcMetrics.renewalFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

func recordWorkerAuditGroupCommit(ctx context.Context, events int, took time.Duration, err error) {
	result := "ok"
	if err != nil {
		result = "retried"
	}
	grpcMetrics.auditGroupCommits.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	grpcMetrics.auditGroupItems.Record(ctx, int64(events))
	grpcMetrics.auditGroupCommit.Record(ctx, took.Seconds())
}

func recordWorkerAuditGroupWait(ctx context.Context, waited time.Duration) {
	grpcMetrics.auditGroupWait.Record(ctx, waited.Seconds())
}
