package api

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
)

func sentryRunMetadata(ctx context.Context, route string, metadata map[string]string) map[string]string {
	_, hasTraceparent := metadata[domain.RunMetadataTraceParent]
	values := contextTriggerRunMetadata(ctx, route, hasTraceparent)
	out := make(map[string]string, len(metadata)+values.count(""))
	maps.Copy(out, metadata)
	values.apply(out, "")
	return out
}

// triggerRunMetadata is the metadata every run of one trigger request starts
// with. It holds values rather than a map so each run builds its own map
// without sharing mutable state with another run.
type triggerRunMetadata struct {
	actorType     string
	requestID     string
	route         string
	sentryTrace   string
	sentryBaggage string
	traceparent   string
	tracestate    string
}

func contextTriggerRunMetadata(ctx context.Context, route string, hasTraceparent bool) triggerRunMetadata {
	sentryTrace, sentryBaggage, traceparent := contextSentryTrace(ctx, hasTraceparent)
	return triggerRunMetadata{
		actorType:     actorTypeFromContext(ctx),
		requestID:     requestIDFromContext(ctx),
		route:         route,
		sentryTrace:   sentryTrace,
		sentryBaggage: sentryBaggage,
		traceparent:   traceparent,
	}
}

func newTriggerRunMetadata(ctx context.Context, input *TriggerJobInput, route string) triggerRunMetadata {
	metadata := contextTriggerRunMetadata(ctx, route, false)
	if input == nil {
		return metadata
	}
	if input.Traceparent != "" {
		metadata.traceparent = truncateTraceHeader(input.Traceparent, maxTraceparentLen)
		if input.Tracestate != "" {
			metadata.tracestate = truncateTraceHeader(input.Tracestate, maxTraceHeaderLen)
		}
	}
	if input.SentryTrace != "" {
		metadata.sentryTrace = truncateTraceHeader(input.SentryTrace, maxTraceHeaderLen)
		if input.Baggage != "" {
			metadata.sentryBaggage = truncateTraceHeader(input.Baggage, maxTraceHeaderLen)
		}
	}
	return metadata
}

func (m triggerRunMetadata) count(dependencyKey string) int {
	entries := 0
	if m.actorType != "" {
		entries++
	}
	if m.requestID != "" {
		entries++
	}
	if m.route != "" {
		entries++
	}
	if m.sentryTrace != "" {
		entries++
	}
	if m.sentryBaggage != "" {
		entries++
	}
	if m.traceparent != "" {
		entries++
	}
	if m.tracestate != "" {
		entries++
	}
	if dependencyKey != "" {
		entries++
	}
	return entries
}

func (m triggerRunMetadata) apply(metadata map[string]string, dependencyKey string) {
	if m.actorType != "" {
		metadata[domain.RunMetadataSentryActorType] = m.actorType
	}
	if m.requestID != "" {
		metadata[domain.RunMetadataSentryRequestID] = m.requestID
	}
	if m.route != "" {
		metadata[domain.RunMetadataSentryRoute] = m.route
	}
	if m.sentryTrace != "" {
		metadata[domain.RunMetadataSentryTrace] = m.sentryTrace
	}
	if m.sentryBaggage != "" {
		metadata[domain.RunMetadataSentryBaggage] = m.sentryBaggage
	}
	if m.traceparent != "" {
		metadata[domain.RunMetadataTraceParent] = m.traceparent
	}
	if m.tracestate != "" {
		metadata[domain.RunMetadataTraceState] = m.tracestate
	}
	if dependencyKey != "" {
		metadata[dependencyKeyMetadata] = dependencyKey
	}
}

// newMap builds the run metadata map for one run. The returned map is owned by
// that run, so the caller may hand it to runs.NewRun without another copy.
func (m triggerRunMetadata) newMap(dependencyKey string) map[string]string {
	entries := m.count(dependencyKey)
	if entries == 0 {
		return nil
	}
	metadata := make(map[string]string, entries)
	m.apply(metadata, dependencyKey)
	return metadata
}

// contextSentryTrace reads the trace fields of the request's sentry and
// OpenTelemetry scopes. A traceparent already in the metadata wins over the
// span's, so hasTraceparent skips it.
func contextSentryTrace(ctx context.Context, hasTraceparent bool) (sentryTrace, sentryBaggage, traceparent string) {
	if hub := sentry.GetHubFromContext(ctx); hub != nil {
		sentryTrace = hub.GetTraceparent()
		sentryBaggage = hub.GetBaggage()
	}
	if hasTraceparent {
		return sentryTrace, sentryBaggage, ""
	}
	sc := trace.SpanContextFromContext(ctx)
	if !validRunTraceSpanContext(sc) {
		return sentryTrace, sentryBaggage, ""
	}
	flags := "00"
	if sc.TraceFlags().IsSampled() {
		flags = "01"
	}
	return sentryTrace, sentryBaggage, apiTraceparent(sc, flags)
}

// Caps for trace headers persisted in run metadata. validateTriggerTraceHeaders
// rejects oversized headers up-front; truncateTraceHeader is defense-in-depth
// for any non-trigger code path that still feeds these values to the metadata
// helper.
const (
	maxTraceparentLen = 256
	maxTraceHeaderLen = 8192
)

func truncateTraceHeader(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	return s[:limit]
}

func validateTriggerTraceHeaders(input *TriggerJobInput) error {
	if len(input.Traceparent) > maxTraceparentLen {
		return fmt.Errorf("traceparent header exceeds maximum length of %d bytes", maxTraceparentLen)
	}
	if len(input.Tracestate) > maxTraceHeaderLen {
		return fmt.Errorf("tracestate header exceeds maximum length of %d bytes", maxTraceHeaderLen)
	}
	if len(input.SentryTrace) > maxTraceHeaderLen {
		return fmt.Errorf("sentry-trace header exceeds maximum length of %d bytes", maxTraceHeaderLen)
	}
	if len(input.Baggage) > maxTraceHeaderLen {
		return fmt.Errorf("baggage header exceeds maximum length of %d bytes", maxTraceHeaderLen)
	}
	return nil
}

//nolint:cyclop,gocyclo // each trace field is applied in header precedence order
func applyRunTraceHeaderMetadata(metadata map[string]string, traceparent, tracestate, sentryTrace, baggage string) map[string]string {
	if traceparent == "" && tracestate == "" && sentryTrace == "" && baggage == "" {
		return metadata
	}
	entries := 0
	if traceparent != "" {
		entries++
		if tracestate != "" {
			entries++
		}
	}
	if sentryTrace != "" {
		entries++
		if baggage != "" {
			entries++
		}
	}
	metadata = copyStringMapWithCapacity(metadata, entries)
	if traceparent != "" {
		metadata[domain.RunMetadataTraceParent] = truncateTraceHeader(traceparent, maxTraceparentLen)
		if tracestate != "" {
			metadata[domain.RunMetadataTraceState] = truncateTraceHeader(tracestate, maxTraceHeaderLen)
		}
	}
	if sentryTrace != "" {
		metadata[domain.RunMetadataSentryTrace] = truncateTraceHeader(sentryTrace, maxTraceHeaderLen)
		if baggage != "" {
			metadata[domain.RunMetadataSentryBaggage] = truncateTraceHeader(baggage, maxTraceHeaderLen)
		}
	}
	return metadata
}

func copyStringMapWithCapacity(in map[string]string, extra int) map[string]string {
	out := make(map[string]string, len(in)+extra)
	maps.Copy(out, in)
	return out
}

func applyTraceContextMetadata(ctx context.Context, metadata map[string]string) {
	if metadata == nil {
		return
	}
	_, hasTraceparent := metadata[domain.RunMetadataTraceParent]
	sentryTrace, sentryBaggage, traceparent := contextSentryTrace(ctx, hasTraceparent)
	if sentryTrace != "" {
		metadata[domain.RunMetadataSentryTrace] = sentryTrace
	}
	if sentryBaggage != "" {
		metadata[domain.RunMetadataSentryBaggage] = sentryBaggage
	}
	if traceparent != "" {
		metadata[domain.RunMetadataTraceParent] = traceparent
	}
}

func apiTraceparent(sc trace.SpanContext, flags string) string {
	traceID := sc.TraceID()
	spanID := sc.SpanID()

	var out [55]byte
	out[0] = '0'
	out[1] = '0'
	out[2] = '-'
	hex.Encode(out[3:35], traceID[:])
	out[35] = '-'
	hex.Encode(out[36:52], spanID[:])
	out[52] = '-'
	out[53] = flags[0]
	out[54] = flags[1]
	return string(out[:])
}

func validRunTraceSpanContext(sc trace.SpanContext) bool {
	if !sc.IsValid() {
		return false
	}
	if !sc.TraceID().IsValid() {
		return false
	}
	return sc.SpanID().IsValid()
}
