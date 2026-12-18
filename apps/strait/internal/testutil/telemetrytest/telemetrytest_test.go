package telemetrytest

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// What the code reports through the globals is readable in the test, and nothing of it is left after the test.
//
//nolint:paralleltest // installs the global providers
func TestOBS042_InstallRecordsTheGlobals(t *testing.T) {
	before, logger := otel.GetTracerProvider(), slog.Default()
	var rec *Recorder

	t.Run("record", func(t *testing.T) {
		rec = Install(t)

		ctx, span := otel.Tracer("strait").Start(t.Context(), "outer")
		carrier := propagation.MapCarrier{}
		otel.GetTextMapPropagator().Inject(ctx, carrier)
		_, inner := otel.Tracer("strait").Start(ctx, "inner")
		inner.SetAttributes(attribute.String("k", "v"))
		slog.InfoContext(ctx, "said", "id", 7)
		counter, err := otel.Meter("strait").Int64Counter("strait_things_total")
		require.NoError(t, err)
		counter.Add(ctx, 2, metric.WithAttributes(attribute.String("outcome", "ok")))
		counter.Add(ctx, 3, metric.WithAttributes(attribute.String("outcome", "error")))

		require.Len(t, rec.Open(), 2, "a span that did not end is reported as open")
		inner.End()
		span.End()
		assert.Empty(t, rec.Open())

		child, parent := rec.Span("inner"), rec.Span("outer")
		assert.Equal(t, parent.SpanContext().SpanID(), child.Parent().SpanID())
		value, ok := Attribute(child, "k")
		require.True(t, ok)
		assert.Equal(t, "v", value.AsString())
		_, ok = Attribute(parent, "k")
		assert.False(t, ok)
		assert.Contains(t, carrier["traceparent"], parent.SpanContext().TraceID().String())

		assert.Equal(t, int64(5), rec.Count("strait_things_total"))
		assert.Equal(t, int64(3), rec.Count("strait_things_total", attribute.String("outcome", "error")))
		assert.Zero(t, rec.Count("strait_things_total", attribute.String("outcome", "other")))
		assert.Zero(t, rec.Count("strait_nothing_total"))

		logs := rec.Logs()
		require.Len(t, logs, 1)
		assert.Equal(t, "said", logs[0].Message)
		assert.Equal(t, int64(7), logs[0].Attrs["id"].Int64())
		assert.Equal(t, parent.SpanContext().TraceID(), logs[0].TraceID)
		assert.Equal(t, parent.SpanContext().SpanID(), logs[0].SpanID)
	})

	assert.Same(t, logger, slog.Default())
	for name, provider := range map[string]trace.TracerProvider{"the global": otel.GetTracerProvider(), "the one from before": before} {
		ctx, span := provider.Tracer("strait").Start(context.Background(), "after")
		assert.False(t, span.SpanContext().IsValid(), "%s starts no span after the test", name)
		span.End()
		carrier := propagation.MapCarrier{}
		otel.GetTextMapPropagator().Inject(ctx, carrier)
		assert.Empty(t, carrier, name)
	}
	assert.Empty(t, rec.SpansNamed("after"), "the recorder of a test that ended hears nothing more")
}

// Two recorders made with New share nothing, so their tests can run in parallel.
func TestOBS042_NewRecordersAreIsolated(t *testing.T) {
	t.Parallel()
	first, second := New(t), New(t)

	_, span := first.TracerProvider().Tracer("strait").Start(context.Background(), "only-first")
	span.End()
	first.Logger().With("a", 1).WithGroup("g").With("b", 2).Info("m", "c", 3, slog.Group("h", "d", 4))

	assert.Len(t, first.SpansNamed("only-first"), 1)
	assert.Empty(t, second.Spans())
	assert.Empty(t, second.Logs())
	logs := first.Logs()
	require.Len(t, logs, 1)
	for key, want := range map[string]int64{"a": 1, "g.b": 2, "g.c": 3, "g.h.d": 4} {
		require.Contains(t, logs[0].Attrs, key)
		assert.Equal(t, want, logs[0].Attrs[key].Int64(), key)
	}
	assert.False(t, logs[0].TraceID.IsValid())
}
