package store

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/http"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
)

// The trace of a run is stored with the run, as the W3C headers of the span that created it: in the
// metadata of a job or workflow run, and in runs.trace_context for a pipeline run. The helpers here are
// the writers and readers of that form, and they need no exporter and no global propagator.

const (
	traceparentKey = "traceparent"
	tracestateKey  = "tracestate"
)

// Traceparent returns the W3C traceparent of the span in ctx, or "" when ctx has none.
func Traceparent(ctx context.Context) string {
	span := trace.SpanContextFromContext(ctx)
	if !span.IsValid() {
		return ""
	}
	traceID, spanID := span.TraceID(), span.SpanID()
	// Written by hand because a trigger calls it for every run: one allocation.
	var out [55]byte
	copy(out[:], "00-")
	hex.Encode(out[3:35], traceID[:])
	out[35] = '-'
	hex.Encode(out[36:52], spanID[:])
	copy(out[52:], "-00")
	if span.IsSampled() {
		out[54] = '1'
	}
	return string(out[:])
}

// Tracestate returns the W3C tracestate of the span in ctx, or "".
func Tracestate(ctx context.Context) string {
	return trace.SpanContextFromContext(ctx).TraceState().String()
}

// WithRunTrace returns metadata with the span of ctx as the trace of the run, in place of one it already
// names. It returns metadata itself when ctx has no span, and else a copy.
func WithRunTrace(ctx context.Context, metadata map[string]string) map[string]string {
	traceparent := Traceparent(ctx)
	if traceparent == "" {
		return metadata
	}
	out := make(map[string]string, len(metadata)+2)
	maps.Copy(out, metadata)
	out[domain.RunMetadataTraceParent] = traceparent
	delete(out, domain.RunMetadataTraceState)
	if state := Tracestate(ctx); state != "" {
		out[domain.RunMetadataTraceState] = state
	}
	return out
}

// CopyRunTrace returns metadata with the trace another run was stored with, as WithRunTrace does.
func CopyRunTrace(from, metadata map[string]string) map[string]string {
	return WithRunTrace(ContextWithRunTrace(context.Background(), from), metadata)
}

// ContextWithRunTrace returns ctx in the trace a run was stored with, or ctx itself when the run has
// none or an invalid one.
func ContextWithRunTrace(ctx context.Context, metadata map[string]string) context.Context {
	return ContextWithTrace(ctx, metadata[domain.RunMetadataTraceParent], metadata[domain.RunMetadataTraceState])
}

// ContextWithTrace returns ctx in the trace of the W3C headers, or ctx itself when they are not valid.
func ContextWithTrace(ctx context.Context, traceparent, tracestate string) context.Context {
	if traceparent == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{traceparentKey: traceparent}
	if tracestate != "" {
		carrier[tracestateKey] = tracestate
	}
	return propagation.TraceContext{}.Extract(ctx, carrier)
}

// ContextInTrace is ContextWithTrace that never falls back to the span of ctx: with no valid headers the result has
// no trace.
func ContextInTrace(ctx context.Context, traceparent, tracestate string) context.Context {
	return ContextWithTrace(trace.ContextWithSpanContext(ctx, trace.SpanContext{}), traceparent, tracestate)
}

// maxTraceLinks bounds the links of one span. It is under the limit of the SDK, which drops the oldest links.
const maxTraceLinks = 100

// BatchTrace returns the traceparent of the newest item, whose trace the run of a batch continues, and links to the
// traces of the others, so each trigger of the batch leads to the run. Items without a trace are left out.
func BatchTrace(ctx context.Context, items []domain.BatchBufferItem) (traceparent string, links []trace.Link) {
	for i := len(items) - 1; i >= 0 && len(links) < maxTraceLinks; i-- {
		span := trace.SpanContextFromContext(ContextInTrace(ctx, items[i].Traceparent, ""))
		switch {
		case !span.IsValid():
		case traceparent == "":
			traceparent = items[i].Traceparent
		default:
			links = append(links, trace.Link{SpanContext: span})
		}
	}
	return traceparent, links
}

// SetTraceHeaders writes the span of ctx into the headers of a call to a customer, as the parent of what the
// customer does. The caller starts the span of the call first. It leaves the headers alone when ctx has no span.
func SetTraceHeaders(ctx context.Context, header http.Header) {
	traceparent := Traceparent(ctx)
	if traceparent == "" {
		return
	}
	header.Set("Traceparent", traceparent)
	if state := Tracestate(ctx); state != "" {
		header.Set("Tracestate", state)
	}
}

// runTraceDocument is the metadata of a run that holds nothing but its trace, for a statement that writes the
// column itself. The values are W3C headers built from a span, so they need no escape that JSON lacks.
func runTraceDocument(metadata map[string]string) string {
	if len(metadata) == 0 {
		return "{}"
	}
	document, err := json.Marshal(metadata)
	if err != nil {
		return "{}" // A map of strings always encodes.
	}
	return string(document)
}

// runTraceparentSQL is the traceparent a row of runs was stored with, read through alias.
func runTraceparentSQL(alias string) string {
	return "COALESCE(" + alias + ".metadata->>'" + domain.RunMetadataTraceParent + "', " +
		alias + ".trace_context->>'" + traceparentKey + "')"
}
