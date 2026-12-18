package scheduler

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/store"
)

// withNewRunTrace returns the metadata of a run that the scheduler starts, in a trace of its own: the root is a
// span of the given name, linked to the pass in ctx. With no exporter there is no span, and metadata is returned
// as it is.
func withNewRunTrace(ctx context.Context, name string, metadata map[string]string) map[string]string {
	ctx, span := otel.Tracer("strait").Start(ctx, name, trace.WithNewRoot(), trace.WithLinks(trace.LinkFromContext(ctx)))
	defer span.End()
	return store.WithRunTrace(ctx, metadata)
}
