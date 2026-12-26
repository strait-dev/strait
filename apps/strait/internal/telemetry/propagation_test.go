package telemetry

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	"strait/internal/testutil/telemetrytest"
)

const (
	callerTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
	callerSpan   = "00f067aa0ba902b7"
	callerParent = "00-" + callerTrace + "-" + callerSpan + "-01"
)

func extractAtEdge(header http.Header) context.Context {
	return EdgePropagator().Extract(context.Background(), propagation.HeaderCarrier(header))
}

func TestOBS010_ValidTraceparentIsContinued(t *testing.T) {
	t.Parallel()
	rec := telemetrytest.New(t)
	header := http.Header{}
	header.Set("Traceparent", callerParent)
	header.Add("Tracestate", "a=1")
	header.Add("Tracestate", "b=2")
	header.Set("Baggage", "tenant=someone")

	ctx := extractAtEdge(header)
	_, span := rec.TracerProvider().Tracer("strait").Start(ctx, "request")
	span.End()

	got := rec.Span("request")
	assert.Equal(t, callerTrace, got.SpanContext().TraceID().String())
	assert.Equal(t, callerSpan, got.Parent().SpanID().String())
	assert.True(t, got.Parent().IsRemote())
	assert.Equal(t, "a=1,b=2", got.SpanContext().TraceState().String(), "the headers are one list")
	assert.Zero(t, baggage.FromContext(ctx).Len(), "the caller's baggage does not follow the request")
}

func TestOBS011_InvalidHeadersStartANewTrace(t *testing.T) {
	t.Parallel()
	for name, parents := range map[string][]string{
		"missing":           nil,
		"empty":             {""},
		"garbage":           {"garbage"},
		"wrong length":      {callerParent[:54]},
		"longer":            {callerParent + "-extra"},
		"zero trace id":     {"00-" + strings.Repeat("0", 32) + "-" + callerSpan + "-01"},
		"zero span id":      {"00-" + callerTrace + "-" + strings.Repeat("0", 16) + "-01"},
		"upper case":        {strings.ToUpper(callerParent)},
		"forbidden version": {"ff" + callerParent[2:]},
		"two headers":       {callerParent, "00-" + strings.Repeat("1", 32) + "-" + callerSpan + "-01"},
		"the same twice":    {callerParent, callerParent},
		"two in one":        {callerParent + "," + callerParent},
		"very long":         {strings.Repeat("a", 100_000)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rec := telemetrytest.New(t)
			header := http.Header{"Traceparent": parents, "Tracestate": {"a=1"}}
			_, span := rec.TracerProvider().Tracer("strait").Start(extractAtEdge(header), "request")
			span.End()
			got := rec.Span("request")
			assert.False(t, got.Parent().IsValid(), "the span is a root")
			assert.NotEqual(t, callerTrace, got.SpanContext().TraceID().String())
			assert.Zero(t, got.SpanContext().TraceState().Len())
		})
	}
	for name, states := range map[string][]string{
		"garbage":   {"not a list"},
		"duplicate": {"a=1", "a=2"},
		"too long":  {"a=" + strings.Repeat("x", 250), "b=" + strings.Repeat("x", 250), "c=" + strings.Repeat("x", 250)},
	} {
		t.Run("tracestate "+name, func(t *testing.T) {
			t.Parallel()
			got := trace.SpanContextFromContext(extractAtEdge(http.Header{"Traceparent": {callerParent}, "Tracestate": states}))
			assert.Equal(t, callerTrace, got.TraceID().String(), "the traceparent is kept")
			assert.Zero(t, got.TraceState().Len())
		})
	}
}

// Whatever a caller sends, the edge gives either no parent or exactly the one in the header, and what it gives
// can be stored and sent on.
func FuzzOBS011_EdgePropagator(f *testing.F) {
	f.Add(callerParent, "a=1", false)
	f.Add("", "", false)
	f.Add("00-"+strings.Repeat("0", 32)+"-"+callerSpan+"-01", "a", true)
	f.Add(callerParent+"\x00", strings.Repeat("a=1,", 200), false)
	f.Fuzz(func(t *testing.T, parent, state string, twice bool) {
		header := http.Header{"Traceparent": {parent}, "Tracestate": {state}}
		if twice {
			header.Add("Traceparent", parent)
		}
		got := trace.SpanContextFromContext(extractAtEdge(header))
		if !got.IsValid() {
			require.False(t, !twice && domain.TraceID(parent) != "", "a valid header is continued")
			return
		}
		require.False(t, twice)
		require.Equal(t, parent[3:35], got.TraceID().String())
		require.Equal(t, parent[36:52], got.SpanID().String())
		require.LessOrEqual(t, len(got.TraceState().String()), maxTracestateBytes)
		for _, c := range got.TraceState().String() {
			require.True(t, ' ' <= c && c <= '~', "a kept tracestate is printable ASCII: %q", c)
		}
	})
}

// The trace of a caller goes on to the customer's code on a server that exports no spans.
//
//nolint:paralleltest // sets the global propagator
func TestOBS010_PropagatorIsSetWithoutAnExporter(t *testing.T) {
	previous := otel.GetTextMapPropagator()
	t.Cleanup(func() { otel.SetTextMapPropagator(previous) })
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())

	_, err := Init(t.Context(), "strait", "", "test")
	require.NoError(t, err)

	sent := http.Header{}
	ctx := extractAtEdge(http.Header{"Traceparent": {callerParent}})
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(sent))
	assert.Equal(t, callerParent, sent.Get("Traceparent"))
}

// The sampled flag of a caller decides nothing: the rate does, by the trace id, so a caller can neither fill the
// trace store nor hide its errors from it.
func TestOBS009_ACallersFlagDoesNotDecideSampling(t *testing.T) {
	t.Parallel()
	for _, rate := range []float64{0, 0.5, 1} {
		for trailing := range 64 {
			id := trace.TraceID{1, 15: byte(trailing)}
			id[8] = byte(trailing * 4)
			decide := func(flags trace.TraceFlags) sdktrace.SamplingDecision {
				parent := trace.NewSpanContext(trace.SpanContextConfig{TraceID: id, SpanID: trace.SpanID{1}, TraceFlags: flags, Remote: true})
				return NewTraceSampler(rate).ShouldSample(sdktrace.SamplingParameters{
					ParentContext: trace.ContextWithSpanContext(context.Background(), parent), TraceID: id, Name: "x",
				}).Decision
			}
			root := NewTraceSampler(rate).ShouldSample(sdktrace.SamplingParameters{TraceID: id, Name: "x"}).Decision
			require.Equal(t, root, decide(trace.FlagsSampled))
			require.Equal(t, root, decide(0))
			require.NotEqual(t, sdktrace.Drop, root)
		}
	}
}

// A trace the rate rejects still records every span of this process, so the one that fails is exported.
func TestOBS009_ChildOfAnUnsampledSpanIsRecorded(t *testing.T) {
	t.Parallel()
	rec := telemetrytest.New(t, sdktrace.WithSampler(NewTraceSampler(0)))
	ctx, parent := rec.TracerProvider().Tracer("strait").Start(context.Background(), "parent")
	_, child := rec.TracerProvider().Tracer("strait").Start(ctx, "child")
	assert.True(t, child.IsRecording())
	assert.False(t, child.SpanContext().IsSampled())
	child.End()
	parent.End()
}
