// Package telemetrytest records the spans, metrics and logs of a test in memory, so a test reads
// what the code under test reported without a network.
//
// It imports only the OpenTelemetry SDK, so any package can use it without an import cycle.
package telemetrytest

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

// The globals OpenTelemetry starts with. Each passes everything on to the first one set after it, for as long as
// the process lives.
var (
	defaultTracer     = otel.GetTracerProvider()
	defaultMeter      = otel.GetMeterProvider()
	defaultPropagator = otel.GetTextMapPropagator()
)

// Recorder holds what one test reported. It is safe for concurrent use.
type Recorder struct {
	tb     testing.TB
	spans  *tracetest.SpanRecorder
	tracer *sdktrace.TracerProvider
	reader *sdkmetric.ManualReader
	meter  *sdkmetric.MeterProvider
	logs   *logStore
}

// New returns a recorder that code reaches only through the providers and the logger it gives. A
// test that uses it can run in parallel. The options reach the tracer provider: a test of a
// sampler passes it here.
func New(tb testing.TB, opts ...sdktrace.TracerProviderOption) *Recorder {
	tb.Helper()
	spans := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()
	return &Recorder{
		tb:     tb,
		spans:  spans,
		tracer: sdktrace.NewTracerProvider(append([]sdktrace.TracerProviderOption{sdktrace.WithSpanProcessor(spans)}, opts...)...),
		reader: reader,
		meter:  sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)),
		logs:   &logStore{},
	}
}

// Install returns a recorder that receives what the code reports through the globals: the tracer
// and meter providers and the default logger. It also sets the W3C trace propagator the server
// sets. The test ends with the previous globals back, or with ones that do nothing in place of the
// defaults, and it must not be parallel.
func Install(tb testing.TB, opts ...sdktrace.TracerProviderOption) *Recorder {
	tb.Helper()
	r := New(tb, opts...)
	replaceDefaults()
	tracer, meter, propagator, logger := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator(), slog.Default()
	otel.SetTracerProvider(r.tracer)
	otel.SetMeterProvider(r.meter)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	slog.SetDefault(r.Logger())
	tb.Cleanup(func() {
		slog.SetDefault(logger)
		otel.SetTextMapPropagator(propagator)
		otel.SetMeterProvider(meter)
		otel.SetTracerProvider(tracer)
	})
	return r
}

// replaceDefaults puts providers that do nothing in place of the globals OpenTelemetry starts with. Set over a
// default, a recorder would stay behind it after its test, and every later test of the package would get real spans.
func replaceDefaults() {
	if otel.GetTracerProvider() == defaultTracer {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	}
	if otel.GetMeterProvider() == defaultMeter {
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
	}
	if otel.GetTextMapPropagator() == defaultPropagator {
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	}
}

// TracerProvider returns the provider whose spans the recorder keeps.
func (r *Recorder) TracerProvider() *sdktrace.TracerProvider { return r.tracer }

// MeterProvider returns the provider whose metrics the recorder keeps.
func (r *Recorder) MeterProvider() *sdkmetric.MeterProvider { return r.meter }

// Logger returns a logger of every level whose records the recorder keeps.
func (r *Recorder) Logger() *slog.Logger { return slog.New(&logHandler{store: r.logs}) }

// Spans returns the spans that ended, in the order they ended.
func (r *Recorder) Spans() []sdktrace.ReadOnlySpan { return r.spans.Ended() }

// Open returns the spans that started and did not end: a test of a code path expects none.
func (r *Recorder) Open() []sdktrace.ReadOnlySpan {
	ended := make(map[trace.SpanID]bool)
	for _, span := range r.spans.Ended() {
		ended[span.SpanContext().SpanID()] = true
	}
	var open []sdktrace.ReadOnlySpan
	for _, span := range r.spans.Started() {
		if !ended[span.SpanContext().SpanID()] {
			open = append(open, span)
		}
	}
	return open
}

// SpansNamed returns the ended spans of one name, in the order they ended.
func (r *Recorder) SpansNamed(name string) []sdktrace.ReadOnlySpan {
	var named []sdktrace.ReadOnlySpan
	for _, span := range r.spans.Ended() {
		if span.Name() == name {
			named = append(named, span)
		}
	}
	return named
}

// Span returns the only ended span of a name, and fails the test when there is none or more than one.
func (r *Recorder) Span(name string) sdktrace.ReadOnlySpan {
	r.tb.Helper()
	named := r.SpansNamed(name)
	if len(named) != 1 {
		r.tb.Fatalf("telemetrytest: %d ended spans are named %q, want 1; the recorder has %v", len(named), name, r.names())
	}
	return named[0]
}

// Attribute returns the value of a span attribute, and whether the span has it.
func Attribute(span sdktrace.ReadOnlySpan, key string) (attribute.Value, bool) {
	for _, attr := range span.Attributes() {
		if string(attr.Key) == key {
			return attr.Value, true
		}
	}
	return attribute.Value{}, false
}

// Metric reads the metrics now and returns one by its name, and whether anything recorded it.
func (r *Recorder) Metric(name string) (metricdata.Metrics, bool) {
	r.tb.Helper()
	var data metricdata.ResourceMetrics
	// The recorder outlives the context of the test: a cleanup may read it.
	if err := r.reader.Collect(context.Background(), &data); err != nil {
		r.tb.Fatalf("telemetrytest: collect metrics: %v", err)
	}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == name {
				return m, true
			}
		}
	}
	return metricdata.Metrics{}, false
}

// Count returns the sum of an integer counter over the points that have every given attribute. It
// is zero when nothing recorded the counter, and the test fails when the metric is of another kind.
func (r *Recorder) Count(name string, attrs ...attribute.KeyValue) int64 {
	r.tb.Helper()
	m, ok := r.Metric(name)
	if !ok {
		return 0
	}
	sum, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		r.tb.Fatalf("telemetrytest: metric %q is a %T, not an integer counter", name, m.Data)
	}
	var total int64
	for _, point := range sum.DataPoints {
		if hasAll(point.Attributes, attrs) {
			total += point.Value
		}
	}
	return total
}

func hasAll(set attribute.Set, attrs []attribute.KeyValue) bool {
	for _, want := range attrs {
		if got, ok := set.Value(want.Key); !ok || got != want.Value {
			return false
		}
	}
	return true
}

// Log is one log record. Attrs holds its attributes by key, with the names of the open groups in
// front and dots between. TraceID and SpanID are those of the context the call passed.
type Log struct {
	Level   slog.Level
	Message string
	Attrs   map[string]slog.Value
	TraceID trace.TraceID
	SpanID  trace.SpanID
}

// Logs returns the log records, in the order they were made.
func (r *Recorder) Logs() []Log {
	r.logs.mu.Lock()
	defer r.logs.mu.Unlock()
	return slices.Clone(r.logs.records)
}

func (r *Recorder) names() []string {
	ended := r.spans.Ended()
	names := make([]string, 0, len(ended))
	for _, span := range ended {
		names = append(names, span.Name())
	}
	return names
}

type logStore struct {
	mu      sync.Mutex
	records []Log
}

type logHandler struct {
	store  *logStore
	prefix string
	attrs  []slog.Attr
}

func (h *logHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *logHandler) Handle(ctx context.Context, record slog.Record) error {
	entry := Log{Level: record.Level, Message: record.Message, Attrs: make(map[string]slog.Value, len(h.attrs)+record.NumAttrs())}
	for _, attr := range h.attrs {
		flatten(entry.Attrs, "", attr)
	}
	record.Attrs(func(attr slog.Attr) bool {
		flatten(entry.Attrs, h.prefix, attr)
		return true
	})
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		entry.TraceID, entry.SpanID = span.TraceID(), span.SpanID()
	}
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	h.store.records = append(h.store.records, entry)
	return nil
}

func (h *logHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := *h
	next.attrs = slices.Clone(h.attrs)
	for _, attr := range attrs {
		attr.Key = h.prefix + attr.Key
		next.attrs = append(next.attrs, attr)
	}
	return &next
}

func (h *logHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	next := *h
	next.prefix = h.prefix + name + "."
	return &next
}

func flatten(into map[string]slog.Value, prefix string, attr slog.Attr) {
	value := attr.Value.Resolve()
	if value.Kind() != slog.KindGroup {
		into[prefix+attr.Key] = value
		return
	}
	if attr.Key != "" {
		prefix += attr.Key + "."
	}
	for _, member := range value.Group() {
		flatten(into, prefix, member)
	}
}
