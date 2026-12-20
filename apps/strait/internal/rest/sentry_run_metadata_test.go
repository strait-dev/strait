package rest

import (
	"context"
	"maps"
	"testing"

	"github.com/getsentry/sentry-go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestSentryRunMetadataCarriesTraceContext(t *testing.T) {
	t.Parallel()

	traceID := trace.TraceID{1, 2, 3}
	spanID := trace.SpanID{4, 5, 6}
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))
	hub := sentry.NewHub(nil, sentry.NewScope())
	ctx = sentry.SetHubOnContext(ctx, hub)

	got := sentryRunMetadata(ctx, "POST /v2/jobs/{job_id}/trigger", map[string]string{
		"dependency_key": "dep-1",
	})
	require.Equal(t, "dep-1", got["dependency_key"])
	require.NotEmpty(t, got[domain.RunMetadataSentryTrace])

	wantTraceparent := "00-" + traceID.String() + "-" + spanID.String() + "-01"
	require.Equal(t, wantTraceparent, got[domain.RunMetadataTraceParent])
}

func TestSentryRunMetadataCopiesInputAndAddsRequestScope(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxRequestIDKey, "req-1")
	input := map[string]string{"dependency_key": "dep-1"}

	got := sentryRunMetadata(ctx, "POST /v2/jobs/{job_id}/trigger", input)
	require.Equal(t, map[string]string{
		"dependency_key":                  "dep-1",
		domain.RunMetadataSentryActorType: "api_key",
		domain.RunMetadataSentryRequestID: "req-1",
		domain.RunMetadataSentryRoute:     "POST /v2/jobs/{job_id}/trigger",
	}, got)

	got["dependency_key"] = "changed"
	got["extra"] = "value"
	require.Equal(t, map[string]string{"dependency_key": "dep-1"}, input)
	input["other"] = "value"
	require.NotContains(t, got, "other")
}

func TestTriggerRunMetadataMatchesSentryRunMetadataWithoutHeaders(t *testing.T) {
	t.Parallel()

	traceID := trace.TraceID{1, 2, 3}
	spanID := trace.SpanID{4, 5, 6}
	traced := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))
	scoped := context.WithValue(traced, ctxActorTypeKey, "api_key")
	scoped = context.WithValue(scoped, ctxRequestIDKey, "req-1")
	scoped = sentry.SetHubOnContext(scoped, sentry.NewHub(nil, sentry.NewScope()))

	for name, ctx := range map[string]context.Context{
		"background": context.Background(),
		"request scope": func() context.Context {
			scoped := context.WithValue(traced, ctxActorTypeKey, "user")
			return context.WithValue(scoped, ctxRequestIDKey, "req-2")
		}(),
		"trace context": scoped,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const route = "POST /v2/jobs/{job_id}/trigger"
			want := sentryRunMetadata(ctx, route, nil)
			got := newTriggerRunMetadata(ctx, &TriggerJobInput{}, route).newMap("")
			require.Equal(t, want, got)
		})
	}
}

// A run stores the trace of the request's span, where the edge put the caller's headers, and never header
// text. The Sentry headers are stored when they are valid.
func TestOBS011_TriggerRunMetadataStoresTheSpanAndNotTheHeaders(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(benchmarkTraceContext(t), ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxRequestIDKey, "req-1")
	metadata := newTriggerRunMetadata(ctx, &TriggerJobInput{
		Traceparent: "00-11111111111111111111111111111111-2222222222222222-01",
		Tracestate:  "vendor=value",
		SentryTrace: "0123456789abcdef0123456789abcdef-0123456789abcdef-1",
		Baggage:     "sentry-release=test-release",
	}, "POST /v2/jobs/{job_id}/trigger").newMap("dep-1")

	require.Equal(t, map[string]string{
		dependencyKeyMetadata:             "dep-1",
		domain.RunMetadataSentryActorType: "api_key",
		domain.RunMetadataSentryRequestID: "req-1",
		domain.RunMetadataSentryRoute:     "POST /v2/jobs/{job_id}/trigger",
		domain.RunMetadataTraceParent:     "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		domain.RunMetadataSentryTrace:     "0123456789abcdef0123456789abcdef-0123456789abcdef-1",
		domain.RunMetadataSentryBaggage:   "sentry-release=test-release",
	}, metadata)

	withState := store.ContextWithTrace(context.Background(), "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "vendor=value")
	require.Equal(t, "vendor=value", newTriggerRunMetadata(withState, nil, "r").newMap("")[domain.RunMetadataTraceState])
}

func TestOBS011_InvalidTraceHeadersAreNotStored(t *testing.T) {
	t.Parallel()

	const sentryTrace = "0123456789abcdef0123456789abcdef-0123456789abcdef"
	for name, tt := range map[string]struct {
		input TriggerJobInput
		want  map[string]string
	}{
		"no pair": {input: TriggerJobInput{Tracestate: "vendor=value", Baggage: "sentry-release=1"}},
		"garbage": {input: TriggerJobInput{Traceparent: "x", Tracestate: "y", SentryTrace: "abc-def-1", Baggage: "sentry-release=1"}},
		"garbage baggage": {
			input: TriggerJobInput{SentryTrace: sentryTrace, Baggage: "not a list"},
			want:  map[string]string{domain.RunMetadataSentryTrace: sentryTrace},
		},
		"wrong sampled flag": {input: TriggerJobInput{SentryTrace: sentryTrace + "-2"}},
		"zero ids":           {input: TriggerJobInput{SentryTrace: "00000000000000000000000000000000-0000000000000000"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			want := map[string]string{domain.RunMetadataSentryRoute: "route"}
			maps.Copy(want, tt.want)
			require.Equal(t, want, newTriggerRunMetadata(context.Background(), &tt.input, "route").newMap(""))
		})
	}
}

func TestSentryRunMetadataSkipsInvalidTraceContext(t *testing.T) {
	t.Parallel()

	got := sentryRunMetadata(context.Background(), "POST /v2/jobs/{job_id}/trigger", nil)
	require.NotContains(t, got, domain.RunMetadataTraceParent)
}

// A child run joins the trace of its parent, whatever trace the request of the SDK was in.
func TestOBS013_ChildRunJoinsTheTraceOfItsParent(t *testing.T) {
	t.Parallel()
	const parentTrace = "11111111111111111111111111111111"
	parent := &domain.JobRun{Metadata: map[string]string{
		domain.RunMetadataTraceParent: "00-" + parentTrace + "-2222222222222222-01",
		domain.RunMetadataTraceState:  "vendor=value",
		"note":                        "stays with the parent",
	}}
	inTrace := "00-" + parentTrace + "-3333333333333333-01"
	for name, tt := range map[string]struct {
		// header is the trace header of the request.
		header string
		parent *domain.JobRun
		want   map[string]string
	}{
		"no trace in the request": {
			parent: parent,
			want: map[string]string{
				domain.RunMetadataTraceParent: parent.Metadata[domain.RunMetadataTraceParent],
				domain.RunMetadataTraceState:  "vendor=value",
			},
		},
		"another trace": {
			header: "00-44444444444444444444444444444444-5555555555555555-01", parent: parent,
			want: map[string]string{
				domain.RunMetadataTraceParent: parent.Metadata[domain.RunMetadataTraceParent],
				domain.RunMetadataTraceState:  "vendor=value",
			},
		},
		"the header of the call sent back": {
			header: inTrace, parent: parent,
			want: map[string]string{domain.RunMetadataTraceParent: inTrace},
		},
		"a parent with no trace": {
			header: inTrace, parent: &domain.JobRun{},
			want: map[string]string{domain.RunMetadataTraceParent: inTrace},
		},
		"no trace at all": {parent: &domain.JobRun{}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, childRunTrace(store.ContextWithTrace(t.Context(), tt.header, ""), tt.parent))
		})
	}
}
