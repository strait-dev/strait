package telemetry

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/propagation"

	"strait/internal/domain"
)

// maxTracestateBytes bounds the tracestate kept from a caller: it is stored with the run and sent on.
// W3C asks to keep at least 512 bytes.
const maxTracestateBytes = 512

const (
	traceparentHeader = "traceparent"
	tracestateHeader  = "tracestate"
)

// EdgePropagator reads the trace headers of a request from outside. It is the one place that checks
// them: what it accepts is in the span context of the request, and everything after reads that.
//
// A request with no traceparent, more than one or one that is not valid starts a new trace. A tracestate
// that is not valid or too long is dropped and the traceparent kept. Neither is an error, and baggage is
// not read, because it would follow the caller's text through every call.
func EdgePropagator() propagation.TextMapPropagator { return edgePropagator{} }

type edgePropagator struct{ propagation.TraceContext }

func (p edgePropagator) Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	parents := headerValues(carrier, traceparentHeader)
	if len(parents) != 1 || domain.TraceID(parents[0]) == "" {
		return ctx
	}
	checked := propagation.MapCarrier{traceparentHeader: parents[0]}
	if state := strings.Join(headerValues(carrier, tracestateHeader), ","); state != "" && len(state) <= maxTracestateBytes {
		checked[tracestateHeader] = state
	}
	return p.TraceContext.Extract(ctx, checked)
}

func headerValues(carrier propagation.TextMapCarrier, key string) []string {
	if many, ok := carrier.(propagation.ValuesGetter); ok {
		return many.Values(key)
	}
	if value := carrier.Get(key); value != "" {
		return []string{value}
	}
	return nil
}
