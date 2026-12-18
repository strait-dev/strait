package worker

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/httputil"
	"strait/internal/store"
)

// TracingMiddleware creates the top-level executor.Execute span, in the trace
// the run was stored with.
func TracingMiddleware() ExecutionMiddleware {
	return func(next ExecutionHandler) ExecutionHandler {
		return func(ctx context.Context, ec *ExecutionContext) {
			ctx = store.ContextWithRunTrace(ctx, ec.Run.Metadata)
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
