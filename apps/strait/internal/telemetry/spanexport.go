package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	// DefaultSpanQueueSize bounds how many finished spans wait for export.
	DefaultSpanQueueSize = 4096

	spanExportBatchSize   = 512
	spanExportInterval    = 5 * time.Second
	spanExportTimeout     = 5 * time.Second
	spanDropLogInterval   = time.Minute
	spanShutdownDrainWait = 5 * time.Second
)

// NewTraceSampler returns the head sampler for the given rate. The decision
// is a pure function of the trace id, so every span of one trace is in or out
// together, and a child follows its parent in this process. A parent from outside
// never decides, sampled or not: else a caller could fill the trace store, or hide
// its errors from it. The trace context a run was stored with is such a parent too,
// and the same trace id gives the same decision there. A trace the rate rejects is
// recorded but not sampled, which lets BoundedSpanProcessor still export its
// error spans: tail sampling is not possible in process, so error spans are
// the one exception to the rate. A rate of 1 or more samples everything; 0 or
// less keeps only error spans.
func NewTraceSampler(rate float64) sdktrace.Sampler {
	if math.IsNaN(rate) || rate >= 1 {
		return sdktrace.AlwaysSample()
	}
	if rate < 0 {
		rate = 0
	}
	byTraceID := recordOnlyInsteadOfDrop{inner: sdktrace.TraceIDRatioBased(rate)}
	return sdktrace.ParentBased(byTraceID,
		sdktrace.WithRemoteParentSampled(byTraceID),
		sdktrace.WithRemoteParentNotSampled(byTraceID),
		// A local parent that is recorded and not sampled keeps its children recorded, for their errors.
		sdktrace.WithLocalParentNotSampled(recordOnlyInsteadOfDrop{inner: sdktrace.NeverSample()}),
	)
}

type recordOnlyInsteadOfDrop struct {
	inner sdktrace.Sampler
}

func (s recordOnlyInsteadOfDrop) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	res := s.inner.ShouldSample(p)
	if res.Decision == sdktrace.Drop {
		res.Decision = sdktrace.RecordOnly
	}
	return res
}

func (s recordOnlyInsteadOfDrop) Description() string {
	return "RecordOnlyInsteadOfDrop{" + s.inner.Description() + "}"
}

// BoundedSpanProcessor exports finished spans from a fixed-size queue so a slow
// or dead collector can never slow a request or grow memory. When the queue is
// full the oldest span is dropped. Spans of unsampled traces are exported only
// when they ended in error.
type BoundedSpanProcessor struct {
	exporter sdktrace.SpanExporter
	queue    chan sdktrace.ReadOnlySpan
	logger   *slog.Logger

	dropped    metric.Int64Counter
	exportErrs metric.Int64Counter

	droppedTotal atomic.Int64
	errorsTotal  atomic.Int64
	pendingLog   atomic.Int64

	// loops is stopped with stop and never canceled, so the last export can end. The
	// processor exists before the task hook does, so a failure here is only logged.
	loops    *tick.Scope
	stop     chan struct{}
	stopOnce sync.Once
	// finalErr is the loop's last export, made when stop closed. Shutdown reads
	// it after the loop has ended.
	finalErr error
	// shutdownErr is the result of the first Shutdown, returned by every later
	// call as well.
	shutdownErr error
}

// NewBoundedSpanProcessor starts the export loop. A nil meter disables the
// counters; a nil logger uses the default logger.
//
//nolint:contextcheck,nolintlint // the processor lives as long as the process.
func NewBoundedSpanProcessor(exporter sdktrace.SpanExporter, queueSize int, meter metric.Meter, logger *slog.Logger) *BoundedSpanProcessor {
	if queueSize <= 0 {
		queueSize = DefaultSpanQueueSize
	}
	if logger == nil {
		logger = slog.Default()
	}
	p := &BoundedSpanProcessor{
		exporter: exporter,
		queue:    make(chan sdktrace.ReadOnlySpan, queueSize),
		logger:   logger,
		stop:     make(chan struct{}),
		loops:    tick.Open(context.Background(), 1),
	}
	if meter != nil {
		p.dropped, _ = meter.Int64Counter(
			"strait_trace_spans_dropped_total",
			metric.WithDescription("Spans dropped because the export queue was full or the export failed"),
		)
		p.exportErrs, _ = meter.Int64Counter(
			"strait_trace_export_errors_total",
			metric.WithDescription("Failed trace export attempts"),
		)
	}
	p.loops.Go("span-exporter", func(context.Context) (tick.None, error) {
		p.loop()
		return tick.None{}, nil
	})
	return p
}

// OnStart is a no-op.
func (p *BoundedSpanProcessor) OnStart(context.Context, sdktrace.ReadWriteSpan) {}

// OnEnd queues a finished span without ever blocking the caller.
func (p *BoundedSpanProcessor) OnEnd(span sdktrace.ReadOnlySpan) {
	if !span.SpanContext().IsSampled() && span.Status().Code != codes.Error {
		return
	}
	for {
		select {
		case p.queue <- span:
			return
		default:
		}
		// Full: drop the oldest span to make room for the newest.
		select {
		case <-p.queue:
			p.recordDrop(1)
		default:
		}
	}
}

// DroppedSpans returns how many spans were dropped so far.
func (p *BoundedSpanProcessor) DroppedSpans() int64 { return p.droppedTotal.Load() }

// ExportErrors returns how many export attempts failed so far.
func (p *BoundedSpanProcessor) ExportErrors() int64 { return p.errorsTotal.Load() }

// QueueLen returns how many spans wait for export.
func (p *BoundedSpanProcessor) QueueLen() int { return len(p.queue) }

// ForceFlush exports everything queued now.
func (p *BoundedSpanProcessor) ForceFlush(ctx context.Context) error {
	batch := make([]sdktrace.ReadOnlySpan, 0, len(p.queue))
	for {
		select {
		case span := <-p.queue:
			batch = append(batch, span)
			continue
		default:
		}
		break
	}
	if len(batch) == 0 {
		return nil
	}
	return p.send(ctx, batch)
}

// Shutdown stops the loop, flushes within the context deadline (or a fixed
// bound when it has none) and shuts the exporter down. Every call returns the
// result of the first one.
func (p *BoundedSpanProcessor) Shutdown(ctx context.Context) error {
	p.stopOnce.Do(func() {
		close(p.stop)
		waitCtx := ctx
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			waitCtx, cancel = context.WithTimeout(ctx, spanShutdownDrainWait)
			defer cancel()
		}
		loopErr := p.loops.Close(waitCtx)
		p.logDrops()
		flushErr := p.ForceFlush(waitCtx)
		shutErr := p.exporter.Shutdown(waitCtx)
		p.shutdownErr = errors.Join(loopErr, p.finalErr, flushErr, shutErr)
	})
	return p.shutdownErr
}

func (p *BoundedSpanProcessor) recordDrop(n int64) {
	p.droppedTotal.Add(n)
	p.pendingLog.Add(n)
	if p.dropped != nil {
		p.dropped.Add(context.Background(), n)
	}
}

// loop exports what OnEnd queues until stop closes.
//
//nolint:contextcheck,nolintlint // the last export must not end with the task.
func (p *BoundedSpanProcessor) loop() {
	ticker := time.NewTicker(spanExportInterval)
	defer ticker.Stop()
	logTicker := time.NewTicker(spanDropLogInterval)
	defer logTicker.Stop()
	batch := make([]sdktrace.ReadOnlySpan, 0, spanExportBatchSize)
	for {
		select {
		case <-p.stop:
			// Spans already taken from the queue are exported, not lost, and a
			// failure is kept for Shutdown to report.
			p.finalErr = p.export(batch)
			return
		case span := <-p.queue:
			batch = append(batch, span)
			if len(batch) >= spanExportBatchSize {
				batch = p.exportAndReset(batch)
			}
		case <-ticker.C:
			batch = p.exportAndReset(batch)
		case <-logTicker.C:
			p.logDrops()
		}
	}
}

func (p *BoundedSpanProcessor) logDrops() {
	if n := p.pendingLog.Swap(0); n > 0 {
		p.logger.Warn("trace spans dropped", "dropped", n, "export_errors", p.errorsTotal.Load())
	}
}

// exportAndReset exports the batch and returns it emptied for reuse.
func (p *BoundedSpanProcessor) exportAndReset(batch []sdktrace.ReadOnlySpan) []sdktrace.ReadOnlySpan {
	_ = p.export(batch)
	return batch[:0]
}

// export sends the batch to the collector and returns the failure, if any. The
// dropped spans are counted before the error, so anyone who sees the error
// counter move also sees the drop.
func (p *BoundedSpanProcessor) export(batch []sdktrace.ReadOnlySpan) error {
	if len(batch) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), spanExportTimeout)
	defer cancel()
	err := p.send(ctx, batch)
	if err != nil {
		p.recordDrop(int64(len(batch)))
		p.errorsTotal.Add(1)
		if p.exportErrs != nil {
			p.exportErrs.Add(context.Background(), 1)
		}
	}
	return err
}

// errSpanExportPanicked is the failure of an export whose exporter panicked. The
// panic value stays in the log.
var errSpanExportPanicked = errors.New("span exporter panicked")

// send hands the batch to the exporter. An exporter that panics has failed to
// export that batch, like one that returns an error, so the spans are counted as
// dropped and the loop goes on to the next batch.
func (p *BoundedSpanProcessor) send(ctx context.Context, batch []sdktrace.ReadOnlySpan) (err error) {
	if RunRecovered("span exporter", func() { err = p.exporter.ExportSpans(ctx, batch) }) {
		return errSpanExportPanicked
	}
	return err
}
