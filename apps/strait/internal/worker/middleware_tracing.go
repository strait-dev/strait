package worker

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// TracingMiddleware creates the top-level executor.Execute span and injects
// trace context from run metadata (W3C Traceparent/Tracestate).
func TracingMiddleware() ExecutionMiddleware {
	return func(next ExecutionHandler) ExecutionHandler {
		return func(ctx context.Context, ec *ExecutionContext) {
			ctx = withRunTraceParent(ctx, ec.Run.Metadata)
			ctx, span := otel.Tracer("strait").Start(ctx, "executor.Execute")
			defer span.End()

			span.SetAttributes(
				attribute.String("run.id", ec.Run.ID),
				attribute.String("job.id", ec.Run.JobID),
				attribute.String("project.id", ec.Run.ProjectID),
				attribute.Int("run.attempt", ec.Run.Attempt),
			)
			if ec.Job != nil {
				span.SetAttributes(
					attribute.String("job.endpoint", httputil.RedactURLForLog(ec.Job.EndpointURL)),
					attribute.Int("job.version", ec.Job.Version),
				)
			}

			next(ctx, ec)
		}
	}
}

// withRunTraceParent continues the trace the run's metadata carries, if it carries one.
func withRunTraceParent(ctx context.Context, metadata map[string]string) context.Context {
	traceParent := metadata[domain.RunMetadataTraceParent]
	if traceParent == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": traceParent}
	if traceState := metadata[domain.RunMetadataTraceState]; traceState != "" {
		carrier["tracestate"] = traceState
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}
