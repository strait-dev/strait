package api

import (
	"context"
	"testing"

	"github.com/getsentry/sentry-go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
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

	got := sentryRunMetadata(ctx, "POST /v1/jobs/{jobID}/trigger", map[string]string{
		"dependency_key": "dep-1",
	})
	require.Equal(t, "dep-1", got["dependency_key"])
	require.NotEmpty(t, got[domain.RunMetadataSentryTrace])

	wantTraceparent := "00-" + traceID.String() + "-" + spanID.String() + "-01"
	require.Equal(t, wantTraceparent, got[domain.RunMetadataTraceParent])
	require.True(t, validRunTraceSpanContext(trace.SpanContextFromContext(ctx)))
}

func TestSentryRunMetadataCopiesInputAndAddsRequestScope(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxRequestIDKey, "req-1")
	input := map[string]string{"dependency_key": "dep-1"}

	got := sentryRunMetadata(ctx, "POST /v1/jobs/{jobID}/trigger", input)
	require.Equal(t, map[string]string{
		"dependency_key":                  "dep-1",
		domain.RunMetadataSentryActorType: "api_key",
		domain.RunMetadataSentryRequestID: "req-1",
		domain.RunMetadataSentryRoute:     "POST /v1/jobs/{jobID}/trigger",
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
			const route = "POST /v1/jobs/{jobID}/trigger"
			want := sentryRunMetadata(ctx, route, nil)
			got := newTriggerRunMetadata(ctx, &TriggerJobInput{}, route).newMap("")
			require.Equal(t, want, got)
		})
	}
}

func TestNewTriggerRunMetadataTraceHeadersOverrideContext(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(benchmarkTraceContext(t), ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxRequestIDKey, "req-1")
	metadata := newTriggerRunMetadata(ctx, &TriggerJobInput{
		Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		Tracestate:  "vendor=value",
		SentryTrace: "0123456789abcdef0123456789abcdef-0123456789abcdef-1",
		Baggage:     "sentry-release=test-release",
	}, "POST /v1/jobs/{jobID}/trigger").newMap("dep-1")

	require.Equal(t, map[string]string{
		dependencyKeyMetadata:             "dep-1",
		domain.RunMetadataSentryActorType: "api_key",
		domain.RunMetadataSentryRequestID: "req-1",
		domain.RunMetadataSentryRoute:     "POST /v1/jobs/{jobID}/trigger",
		domain.RunMetadataTraceParent:     "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		domain.RunMetadataTraceState:      "vendor=value",
		domain.RunMetadataSentryTrace:     "0123456789abcdef0123456789abcdef-0123456789abcdef-1",
		domain.RunMetadataSentryBaggage:   "sentry-release=test-release",
	}, metadata)
}

func TestNewTriggerRunMetadataIgnoresUnpairedTraceHeaders(t *testing.T) {
	t.Parallel()

	metadata := newTriggerRunMetadata(context.Background(), &TriggerJobInput{
		Tracestate: "vendor=value",
		Baggage:    "sentry-release=test-release",
	}, "POST /v1/jobs/{jobID}/trigger").newMap("")

	require.Equal(t, map[string]string{
		domain.RunMetadataSentryRoute: "POST /v1/jobs/{jobID}/trigger",
	}, metadata)
}

func TestSentryRunMetadataSkipsInvalidTraceContext(t *testing.T) {
	t.Parallel()

	got := sentryRunMetadata(context.Background(), "POST /v1/jobs/{jobID}/trigger", nil)
	require.NotContains(t, got, domain.RunMetadataTraceParent)
	require.False(t, validRunTraceSpanContext(trace.SpanContextFromContext(context.Background())))
}

func TestApplyRunTraceHeaderMetadataOverridesContextTrace(t *testing.T) {
	t.Parallel()

	metadata := map[string]string{
		domain.RunMetadataSentryTrace: "context-sentry-trace",
		domain.RunMetadataTraceParent: "context-traceparent",
	}
	got := applyRunTraceHeaderMetadata(
		metadata,
		"00-abcdef1234567890abcdef1234567890-fedcba0987654321-01",
		"congo=t61rcWkgMzE",
		"0123456789abcdef0123456789abcdef-0123456789abcdef-1",
		"sentry-release=test-release,sentry-public_key=public",
	)
	require.Equal(t, "00-abcdef1234567890abcdef1234567890-fedcba0987654321-01", got[domain.RunMetadataTraceParent])
	require.Equal(t, "congo=t61rcWkgMzE", got[domain.RunMetadataTraceState])
	require.Equal(t, "0123456789abcdef0123456789abcdef-0123456789abcdef-1", got[domain.RunMetadataSentryTrace])
	require.Equal(t, "sentry-release=test-release,sentry-public_key=public", got[domain.RunMetadataSentryBaggage])
}

func TestApplyRunTraceHeaderMetadataNoHeadersReturnsSameMap(t *testing.T) {
	t.Parallel()

	metadata := map[string]string{"route": "trigger"}
	got := applyRunTraceHeaderMetadata(metadata, "", "", "", "")
	got["added"] = "true"

	require.Equal(t, "true", metadata["added"])
}
