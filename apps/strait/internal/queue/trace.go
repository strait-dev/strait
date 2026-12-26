package queue

import (
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// markSpanError marks a queue span failed when the call returns an error, so
// failed claims and enqueues are exported even when their trace is not sampled.
func markSpanError(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
}
