package worker

import (
	"context"

	"go.opentelemetry.io/otel/attribute"

	"strait/internal/httputil"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// TracingMiddleware creates the top-level executor.Execute span, in the trace
// the run was stored with.
func TracingMiddleware() ExecutionMiddleware {
	return func(next ExecutionHandler) ExecutionHandler {
		return func(ctx context.Context, ec *ExecutionContext) {
			ctx = store.ContextWithRunTrace(ctx, ec.Run.Metadata)
			ctx, span := telemetry.StartSpan(ctx, telemetry.SpanExecutorExecute)
			defer span.End()

			span.SetAttributes(
				attribute.String(telemetry.SpanKeyRunID, ec.Run.ID),
				attribute.String(telemetry.SpanKeyJobID, ec.Run.JobID),
				attribute.String(telemetry.SpanKeyProjectID, ec.Run.ProjectID),
				attribute.Int(telemetry.SpanKeyAttempt, ec.Run.Attempt),
			)
			if ec.Job != nil {
				span.SetAttributes(
					attribute.String(telemetry.SpanKeyEndpoint, httputil.RedactURLForLog(ec.Job.EndpointURL)),
					attribute.Int(telemetry.SpanKeyJobVersion, ec.Job.Version),
				)
			}

			next(ctx, ec)
		}
	}
}
