package rest

import (
	"context"
	"fmt"
	"maps"

	"github.com/getsentry/sentry-go"
	"go.opentelemetry.io/otel/baggage"

	"strait/internal/domain"
	"strait/internal/store"
)

func sentryRunMetadata(ctx context.Context, route string, metadata map[string]string) map[string]string {
	values := contextTriggerRunMetadata(ctx, route)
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

// contextTriggerRunMetadata reads the trace from the span of the request. The trace headers of the caller are
// in that span already, checked at the edge (telemetry.EdgePropagator), so no header text is stored with a run.
func contextTriggerRunMetadata(ctx context.Context, route string) triggerRunMetadata {
	sentryTrace, sentryBaggage := contextSentryTrace(ctx)
	return triggerRunMetadata{
		actorType:     actorTypeFromContext(ctx),
		requestID:     requestIDFromContext(ctx),
		route:         route,
		sentryTrace:   sentryTrace,
		sentryBaggage: sentryBaggage,
		traceparent:   store.Traceparent(ctx),
		tracestate:    store.Tracestate(ctx),
	}
}

func newTriggerRunMetadata(ctx context.Context, input *TriggerJobInput, route string) triggerRunMetadata {
	metadata := contextTriggerRunMetadata(ctx, route)
	if input == nil {
		return metadata
	}
	if validSentryTrace(input.SentryTrace) {
		metadata.sentryTrace = input.SentryTrace
		if validBaggage(input.Baggage) {
			metadata.sentryBaggage = input.Baggage
		}
	}
	return metadata
}

// validSentryTrace reports whether a Sentry-Trace header has the form Sentry writes: a trace id of 32 and a
// span id of 16 lower case hex digits, and an optional sampled flag.
func validSentryTrace(header string) bool {
	flag := ""
	if len(header) == sentryTraceLen+len("-1") {
		header, flag = header[:sentryTraceLen], header[sentryTraceLen:]
	}
	if len(header) != sentryTraceLen || flag != "" && flag != "-0" && flag != "-1" {
		return false
	}
	return domain.TraceID("00-"+header+"-00") != ""
}

// sentryTraceLen is the length of a Sentry-Trace header with no sampled flag.
const sentryTraceLen = 32 + len("-") + 16

func validBaggage(header string) bool {
	if header == "" || len(header) > maxTraceHeaderLen {
		return false
	}
	_, err := baggage.Parse(header)
	return err == nil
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

// contextSentryTrace reads the trace of the request's sentry scope.
func contextSentryTrace(ctx context.Context) (sentryTrace, sentryBaggage string) {
	hub := sentry.GetHubFromContext(ctx)
	if hub == nil {
		return "", ""
	}
	return hub.GetTraceparent(), hub.GetBaggage()
}

// Caps of the trace headers of a trigger. A longer one is refused; one that fits and is not valid is ignored.
const (
	maxTraceparentLen = 256
	maxTraceHeaderLen = 8192
)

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
