package scheduler

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	"strait/internal/store"
)

// withTriggerTrace returns the metadata of a run that the scheduler starts for a trigger it held back: a span of the
// given name in the trace of that trigger, linked to the pass in ctx and to links. A trigger without a trace gets a
// new one.
func withTriggerTrace(ctx context.Context, name, traceparent string, links []trace.Link, metadata map[string]string) map[string]string {
	if domain.TraceID(traceparent) == "" {
		return withNewRunTrace(ctx, name, metadata)
	}
	links = append([]trace.Link{trace.LinkFromContext(ctx)}, links...)
	ctx, span := otel.Tracer("strait").Start(store.ContextWithTrace(ctx, traceparent, ""), name, trace.WithLinks(links...))
	defer span.End()
	return store.WithRunTrace(ctx, metadata)
}

// withNewRunTrace returns the metadata of a run that the scheduler starts, in a trace of its own: the root is a
// span of the given name, linked to the pass in ctx. With no exporter there is no span, and metadata is returned
// as it is.
func withNewRunTrace(ctx context.Context, name string, metadata map[string]string) map[string]string {
	ctx, span := otel.Tracer("strait").Start(ctx, name, trace.WithNewRoot(), trace.WithLinks(trace.LinkFromContext(ctx)))
	defer span.End()
	return store.WithRunTrace(ctx, metadata)
}
