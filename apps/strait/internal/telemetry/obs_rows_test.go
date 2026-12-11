package telemetry

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
)

// --- OBS-017: tenant ids on spans, never on metric labels ---

func TestOBS017_TenantIDsStayOffMetricLabels(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithView(tenantLabelDenyView()))
	counter, err := provider.Meter("obs017").Int64Counter("strait_obs017_total")
	require.NoError(t, err)

	ctx := context.Background()
	for i := range 50 {
		counter.Add(ctx, 1, metric.WithAttributes(
			attribute.String("project_id", fmt.Sprintf("proj-%d", i)),
			attribute.String("environment_id", fmt.Sprintf("env-%d", i)),
			attribute.String("run_id", fmt.Sprintf("run-%d", i)),
			attribute.String("status", "ok"),
		))
	}

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &rm))
	require.Len(t, rm.ScopeMetrics, 1)
	sum, ok := rm.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, sum.DataPoints, 1, "50 tenants collapse into one series")
	assert.Equal(t, int64(50), sum.DataPoints[0].Value)
	for _, key := range metricDeniedAttributeKeys {
		_, present := sum.DataPoints[0].Attributes.Value(key)
		assert.False(t, present, string(key))
	}
	status, present := sum.DataPoints[0].Attributes.Value("status")
	assert.True(t, present)
	assert.Equal(t, "ok", status.AsString())
}

func TestOBS017_TenantIDsAreSpanAttributes(t *testing.T) {
	t.Parallel()

	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	ctx, span := tp.Tracer("obs017").Start(context.Background(), "request")
	SetSpanTenant(ctx, "proj-1", "env-1")
	SetSpanTenant(ctx, "", "")
	span.End()

	ended := recorder.Ended()
	require.Len(t, ended, 1)
	got := map[attribute.Key]string{}
	for _, kv := range ended[0].Attributes() {
		got[kv.Key] = kv.Value.AsString()
	}
	assert.Equal(t, "proj-1", got[TenantAttrProjectID])
	assert.Equal(t, "env-1", got[TenantAttrEnvironmentID])

	assert.NotPanics(t, func() { SetSpanTenant(context.Background(), "proj-1", "env-1") }, "no span in the context is a no-op")
}

func TestOBS017_InitMetricsProviderDeniesTenantLabels(t *testing.T) {
	t.Parallel()

	m, handler, shutdown, err := InitMetrics("obs017-svc", "test")
	require.NoError(t, err)
	t.Cleanup(func() { _ = shutdown(context.Background()) })
	require.NotNil(t, handler)

	m.RunTransitions.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("project_id", "proj-secret-1"),
		attribute.String("status", "completed"),
	))
}

// --- OBS-022: bad metric values are dropped and counted ---

func collectSum(t *testing.T, reader *sdkmetric.ManualReader, name string) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				reason, _ := dp.Attributes.Value("reason")
				out[reason.AsString()] += dp.Value
			}
		}
	}
	return out
}

func TestOBS022_BadMetricValuesAreDroppedAndCounted(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	meter := newGuardedMeter(provider.Meter("obs022"))
	ctx := context.Background()

	hist, err := meter.Float64Histogram("strait_obs022_duration_seconds")
	require.NoError(t, err)
	fc, err := meter.Float64Counter("strait_obs022_float_total")
	require.NoError(t, err)
	ic, err := meter.Int64Counter("strait_obs022_int_total")
	require.NoError(t, err)

	hist.Record(ctx, math.NaN())
	hist.Record(ctx, math.Inf(1))
	hist.Record(ctx, math.Inf(-1))
	hist.Record(ctx, 0.5)
	fc.Add(ctx, math.NaN())
	fc.Add(ctx, -1)
	fc.Add(ctx, 2.5)
	ic.Add(ctx, -100)
	ic.Add(ctx, math.MaxInt64/2)

	rejected := collectSum(t, reader, "strait_metric_values_rejected_total")
	assert.Equal(t, int64(4), rejected[MetricRejectNotFinite], "NaN, +Inf, -Inf on a histogram and NaN on a counter")
	assert.Equal(t, int64(2), rejected[MetricRejectNegative], "one negative float and one negative int counter add")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Histogram[float64]:
				require.Len(t, data.DataPoints, 1)
				assert.Equal(t, uint64(1), data.DataPoints[0].Count, "only the finite value was recorded")
				assert.InDelta(t, 0.5, data.DataPoints[0].Sum, 1e-9)
			case metricdata.Sum[float64]:
				require.Len(t, data.DataPoints, 1)
				assert.InDelta(t, 2.5, data.DataPoints[0].Value, 1e-9)
			}
		}
	}
}

// --- OBS-007, OBS-008, OBS-009: bounded export, drops counted, sampling ---

type blockingExporter struct {
	mu       sync.Mutex
	exported int
	block    chan struct{}
	err      error
}

func (e *blockingExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if e.block != nil {
		select {
		case <-e.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.err != nil {
		return e.err
	}
	e.exported += len(spans)
	return nil
}

func (e *blockingExporter) Shutdown(context.Context) error { return nil }

func (e *blockingExporter) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.exported
}

func newSpanStubs(n int, sampled bool, status codes.Code) tracetest.SpanStubs {
	stubs := make(tracetest.SpanStubs, n)
	flags := trace.TraceFlags(0)
	if sampled {
		flags = trace.FlagsSampled
	}
	for i := range stubs {
		stubs[i] = tracetest.SpanStub{
			Name: fmt.Sprintf("span-%d", i),
			SpanContext: trace.NewSpanContext(trace.SpanContextConfig{
				TraceID:    trace.TraceID{byte(i), byte(i >> 8), 1},
				SpanID:     trace.SpanID{byte(i), 1},
				TraceFlags: flags,
			}),
			Status: sdktrace.Status{Code: status},
		}
	}
	return stubs
}

func TestOBS007_SlowCollectorNeverBlocksSpanEnd(t *testing.T) {
	t.Parallel()

	exp := &blockingExporter{block: make(chan struct{})}
	p := NewBoundedSpanProcessor(exp, 64, nil, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	t.Cleanup(func() {
		close(exp.block)
		_ = p.Shutdown(context.Background())
	})

	spans := newSpanStubs(5000, true, codes.Unset).Snapshots()
	started := time.Now()
	for _, s := range spans {
		p.OnEnd(s)
	}
	assert.Less(t, time.Since(started), 2*time.Second, "OnEnd never waits for the exporter")
	assert.LessOrEqual(t, p.QueueLen(), 64, "the queue stays at its bound")
	assert.GreaterOrEqual(t, p.DroppedSpans(), int64(5000-64-spanExportBatchSize), "the overflow is counted")
}

func TestOBS007_ShutdownReportsFailedFinalExport(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	exp := &blockingExporter{err: errors.New("collector returned 500")}
	p := NewBoundedSpanProcessor(exp, 1024, provider.Meter("obs007"), slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))

	for _, s := range newSpanStubs(10, true, codes.Unset).Snapshots() {
		p.OnEnd(s)
	}
	err := p.Shutdown(context.Background())
	require.Error(t, err, "shutdown reports the failed final export")
	assert.Zero(t, exp.count())
}

func TestOBS007_ExportFailureIsCounted(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	exp := &blockingExporter{err: errors.New("collector returned 500")}
	p := NewBoundedSpanProcessor(exp, 4096, provider.Meter("obs007"), nil)
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })

	for _, s := range newSpanStubs(spanExportBatchSize, true, codes.Unset).Snapshots() {
		p.OnEnd(s)
	}
	require.Eventually(t, func() bool { return p.ExportErrors() >= 1 }, 5*time.Second, 10*time.Millisecond)
	assert.GreaterOrEqual(t, p.DroppedSpans(), int64(spanExportBatchSize))
	assert.GreaterOrEqual(t, collectSum(t, reader, "strait_trace_export_errors_total")[""], int64(1))
	assert.GreaterOrEqual(t, collectSum(t, reader, "strait_trace_spans_dropped_total")[""], int64(spanExportBatchSize))
}

func TestOBS008_SpanBurstKeepsMemoryBounded(t *testing.T) {
	t.Parallel()

	exp := &blockingExporter{block: make(chan struct{})}
	p := NewBoundedSpanProcessor(exp, 1000, nil, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	t.Cleanup(func() {
		close(exp.block)
		_ = p.Shutdown(context.Background())
	})

	const burst = 100_000
	snapshots := newSpanStubs(1000, true, codes.Unset).Snapshots()
	for i := range burst {
		p.OnEnd(snapshots[i%len(snapshots)])
	}
	assert.LessOrEqual(t, p.QueueLen(), 1000, "100000 spans in one burst never hold more than the queue bound")
	assert.GreaterOrEqual(t, p.DroppedSpans(), int64(burst-1000-spanExportBatchSize), "every span past the bound is counted as dropped")
}

func TestOBS009_SamplingByTraceIDKeepsErrorSpans(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		rate     float64
		wantAll  bool
		wantNone bool
	}{
		{name: "OBS-009 rate 1 samples every trace", rate: 1, wantAll: true},
		{name: "OBS-009 rate 0 samples no trace", rate: 0, wantNone: true},
		{name: "OBS-009 a rate above 1 is clamped to 1", rate: 7, wantAll: true},
		{name: "OBS-009 a negative rate samples no trace", rate: -1, wantNone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sampler := NewTraceSampler(tc.rate)
			sampled := 0
			for i := range 200 {
				res := sampler.ShouldSample(sdktrace.SamplingParameters{
					TraceID: trace.TraceID{byte(i), byte(i * 7), byte(i * 13), 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9},
					Name:    "x",
				})
				require.NotEqual(t, sdktrace.Drop, res.Decision, "an unsampled trace is still recorded so its error spans survive")
				if res.Decision == sdktrace.RecordAndSample {
					sampled++
				}
			}
			if tc.wantAll {
				assert.Equal(t, 200, sampled)
			}
			if tc.wantNone {
				assert.Zero(t, sampled)
			}
		})
	}

	t.Run("OBS-009 rate 0.1 lands near ten percent and is a pure function of the trace id", func(t *testing.T) {
		t.Parallel()
		sampler := NewTraceSampler(0.1)
		const traces = 20_000
		sampled := 0
		for i := range traces {
			id := trace.TraceID{}
			// The ratio sampler reads the low 8 bytes; spread the counter across them.
			binary.BigEndian.PutUint64(id[8:], uint64(i+1)*0x9E3779B97F4A7C15)
			params := sdktrace.SamplingParameters{TraceID: id, Name: "x"}
			first := sampler.ShouldSample(params).Decision
			require.Equal(t, first, sampler.ShouldSample(params).Decision, "same trace id, same decision")
			if first == sdktrace.RecordAndSample {
				sampled++
			}
		}
		assert.InDelta(t, 0.1, float64(sampled)/traces, 0.03)
	})

	t.Run("OBS-009 a child follows its parent so one trace is all in or all out", func(t *testing.T) {
		t.Parallel()
		sampler := NewTraceSampler(0)
		parentSampled := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled,
		})
		ctx := trace.ContextWithSpanContext(context.Background(), parentSampled)
		res := sampler.ShouldSample(sdktrace.SamplingParameters{ParentContext: ctx, TraceID: parentSampled.TraceID(), Name: "child"})
		assert.Equal(t, sdktrace.RecordAndSample, res.Decision)
	})

	t.Run("OBS-009 an unsampled error span is exported and an unsampled ok span is not", func(t *testing.T) {
		t.Parallel()
		exp := &blockingExporter{}
		p := NewBoundedSpanProcessor(exp, 128, nil, nil)
		for _, s := range newSpanStubs(5, false, codes.Unset).Snapshots() {
			p.OnEnd(s)
		}
		for _, s := range newSpanStubs(3, false, codes.Error).Snapshots() {
			p.OnEnd(s)
		}
		require.NoError(t, p.Shutdown(context.Background()))
		assert.Equal(t, 3, exp.count())
	})

	t.Run("OBS-009 a NaN rate samples everything", func(t *testing.T) {
		t.Parallel()
		res := NewTraceSampler(math.NaN()).ShouldSample(sdktrace.SamplingParameters{TraceID: trace.TraceID{1}, Name: "x"})
		assert.Equal(t, sdktrace.RecordAndSample, res.Decision)
	})
}

// --- OBS-026: Redis pool wait metrics ---

type mutableRedisStats struct {
	mu    sync.Mutex
	stats redis.PoolStats
}

func (m *mutableRedisStats) PoolStats() *redis.PoolStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := m.stats
	return &cp
}

func TestOBS026_RedisPoolWaitMetricsRecordGrowthOnly(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	stats := &mutableRedisStats{stats: redis.PoolStats{TotalConns: 4, IdleConns: 1}}
	hook := newRedisMetricsHook(newRedisRuntimeMetrics(provider.Meter("obs026")), "primary", stats)
	ctx := context.Background()
	run := func() {
		require.NoError(t, hook.ProcessHook(func(context.Context, redis.Cmder) error { return nil })(ctx, redis.NewStringCmd(ctx, "GET", "secret-key-name")))
	}

	run()
	stats.mu.Lock()
	stats.stats.WaitCount, stats.stats.WaitDurationNs, stats.stats.Timeouts = 3, int64(1500*time.Millisecond), 1
	stats.mu.Unlock()
	run()
	run() // no growth: nothing more is added

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &rm))
	seen := map[string]float64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				seen[m.Name] = float64(data.DataPoints[0].Value)
			case metricdata.Sum[float64]:
				seen[m.Name] = data.DataPoints[0].Value
			case metricdata.Histogram[float64]:
				for _, dp := range data.DataPoints {
					for _, kv := range dp.Attributes.ToSlice() {
						assert.NotContains(t, kv.Value.String(), "secret-key-name", "no key or argument ever becomes a label")
					}
				}
			}
		}
	}
	assert.InDelta(t, 3, seen["strait_redis_pool_waits_total"], 0)
	assert.InDelta(t, 1.5, seen["strait_redis_pool_wait_seconds_total"], 1e-9)
	assert.InDelta(t, 1, seen["strait_redis_pool_timeouts_total"], 0)
}

// --- OBS-027, OBS-028: structured, safe log lines ---

func decodeLogLine(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	require.Len(t, lines, 1, "one log call is exactly one line: %q", buf.String())
	var rec map[string]any
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &rec))
	return rec
}

func TestOBS027_LogLineCarriesTraceAndService(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := slog.New(NewJSONLogHandler(&buf, slog.LevelInfo, "strait", "staging"))

	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	ctx, span := tp.Tracer("obs027").Start(context.Background(), "op")
	defer span.End()

	logger.With("component", "worker").InfoContext(ctx, "claimed run", "run_id", "run-1")

	rec := decodeLogLine(t, &buf)
	assert.Equal(t, "INFO", rec["level"])
	assert.Equal(t, "claimed run", rec["msg"])
	assert.Equal(t, "strait", rec["service"])
	assert.Equal(t, "staging", rec["stage"])
	assert.Equal(t, span.SpanContext().TraceID().String(), rec["trace_id"])
	assert.Equal(t, span.SpanContext().SpanID().String(), rec["span_id"])
	assert.Equal(t, "worker", rec["component"])

	ts, ok := rec["time"].(string)
	require.True(t, ok)
	parsed, err := time.Parse(time.RFC3339Nano, ts)
	require.NoError(t, err)
	_, offset := parsed.Zone()
	assert.Zero(t, offset, "time is UTC: %s", ts)
	assert.True(t, strings.HasSuffix(ts, "Z"), ts)
}

func TestOBS027_LogLineWithoutSpanHasNoTraceFields(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	slog.New(NewJSONLogHandler(&buf, slog.LevelInfo, "strait", "dev")).Info("plain")
	rec := decodeLogLine(t, &buf)
	assert.NotContains(t, rec, "trace_id")
	assert.NotContains(t, rec, "span_id")
}

func TestOBS028_LogInjectionStaysOneEscapedLine(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := slog.New(NewJSONLogHandler(&buf, slog.LevelInfo, "strait", "dev"))

	logger.Info("login failed\n{\"level\":\"ERROR\",\"msg\":\"forged\"}\r\x1b[31mred\x1b[0m",
		"user", "bob\nadmin",
		"err", errors.New("boom\x1b[2J"))

	rec := decodeLogLine(t, &buf)
	msg, _ := rec["msg"].(string)
	assert.NotContains(t, msg, "\n")
	assert.NotContains(t, msg, "\x1b")
	assert.Contains(t, msg, `\n{"level":"ERROR"`)
	assert.Contains(t, msg, `\x1b[31mred`)
	assert.Equal(t, `bob\nadmin`, rec["user"])
	assert.Equal(t, `boom\x1b[2J`, rec["err"])
	assert.Equal(t, "INFO", rec["level"], "the injected level text stays inside the message")
}

func TestOBS028_OversizedTextIsCutWithMarker(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	logger := slog.New(NewJSONLogHandler(&buf, slog.LevelInfo, "strait", "dev"))
	logger.Info(strings.Repeat("a", 1<<20), "body", strings.Repeat("é", 1<<19))

	require.Less(t, buf.Len(), 4*LogMaxValueBytes, "a 1 MB message cannot produce a 1 MB line")
	rec := decodeLogLine(t, &buf)
	msg, _ := rec["msg"].(string)
	assert.True(t, strings.HasSuffix(msg, fmt.Sprintf("...[truncated %d bytes]", (1<<20)-LogMaxValueBytes)), msg[len(msg)-40:])
	body, _ := rec["body"].(string)
	assert.Contains(t, body, "...[truncated")
	assert.NotContains(t, body, "�", "the cut lands on a rune boundary")
}

// --- OBS-034: panics, wrapped typed errors, canceled contexts ---

func TestOBS034_TypedErrorWrappedThreeTimesCarriesTypeAndChain(t *testing.T) {
	t.Parallel()

	typed := &domain.InvalidTransitionError{From: "queued", To: "completed"}
	wrapped := fmt.Errorf("level3: %w", fmt.Errorf("level2: %w", fmt.Errorf("level1: %w", typed)))

	event := &sentry.Event{}
	got := BeforeSend(event, &sentry.EventHint{OriginalException: wrapped})
	require.NotNil(t, got)

	assert.Equal(t, "*domain.InvalidTransitionError", got.Tags[SentryTagErrorType])
	// Redaction rewrites context slices as []any, so compare the rendered values.
	chain := fmt.Sprint(got.Contexts[SentryContextError][SentryContextErrorChain])
	assert.Equal(t, "[*fmt.wrapError *fmt.wrapError *fmt.wrapError *domain.InvalidTransitionError]", chain)
	assert.Equal(t, []string{"domain.transition", "queued", "completed"}, got.Fingerprint, "grouping does not depend on message text")
}

func TestOBS034_ErrorTypeTagKeepsACaptureSiteValue(t *testing.T) {
	t.Parallel()

	event := &sentry.Event{Tags: map[string]string{SentryTagErrorType: "custom"}}
	got := BeforeSend(event, &sentry.EventHint{OriginalException: errors.New("x")})
	require.NotNil(t, got)
	assert.Equal(t, "custom", got.Tags[SentryTagErrorType])
}

func TestOBS034_JoinedErrorWalksFirstBranch(t *testing.T) {
	t.Parallel()

	chain := errorTypeChain(errors.Join(&domain.FieldError{Field: "name"}, errors.New("other")))
	assert.Equal(t, []string{"*errors.joinError", "*domain.FieldError"}, chain)
	assert.Equal(t, "*domain.FieldError", firstTypedError(chain))
}

func TestOBS034_CanceledRequestContextIsNotReported(t *testing.T) {
	t.Parallel()

	t.Run("OBS-034 a canceled request context is not reported", func(t *testing.T) {
		t.Parallel()

		wrapped := fmt.Errorf("claim run: %w", fmt.Errorf("query: %w", context.Canceled))
		event := &sentry.Event{Request: &sentry.Request{URL: "https://api.example.test/v1/runs"}}
		assert.Nil(t, BeforeSend(event, &sentry.EventHint{OriginalException: wrapped}))

		deadline := fmt.Errorf("claim run: %w", context.DeadlineExceeded)
		event = &sentry.Event{Request: &sentry.Request{URL: "https://api.example.test/v1/runs"}}
		assert.Nil(t, BeforeSend(event, &sentry.EventHint{OriginalException: deadline}))
	})
}

//nolint:paralleltest,tparallel // initializes the global Sentry client
func TestOBS034_RecoveredPanicIsCapturedWithStack(t *testing.T) {
	collector := &sentryEventCollector{}
	require.NoError(t, sentry.Init(sentry.ClientOptions{
		Dsn:              "https://examplePublicKey@o0.ingest.sentry.io/0",
		AttachStacktrace: true,
		BeforeSend: func(event *sentry.Event, hint *sentry.EventHint) *sentry.Event {
			return collector.collect(BeforeSend(event, hint), hint)
		},
		Transport: &sentry.HTTPSyncTransport{},
	}))
	t.Cleanup(func() { sentry.Flush(0) })

	func() {
		defer sentry.Recover()
		var items []int
		idx := 3
		_ = items[idx]
	}()

	require.Equal(t, 1, collector.len())
	event := collector.get(0)
	require.NotEmpty(t, event.Exception)
	last := event.Exception[len(event.Exception)-1]
	assert.Contains(t, last.Value, "index out of range")
	require.NotNil(t, last.Stacktrace, "a recovered panic carries its stack")
	assert.NotEmpty(t, last.Stacktrace.Frames)
}
