package workers

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// workerMessageSpans names the span of each message of a worker that the gateway handles. A message about a run is in
// the trace of the run.
var workerMessageSpans = map[workerMessageKind]string{
	workerMessageRegistration: telemetry.SpanWorkerConnect,
	workerMessageTaskResult:   telemetry.SpanWorkerTaskResult,
	workerMessageAck:          telemetry.SpanWorkerAck,
	workerMessageStepSave:     telemetry.SpanWorkerStepSave,
	workerMessageTokenRefresh: telemetry.SpanWorkerTokenRefresh,
	workerMessageDrain:        telemetry.SpanWorkerDrain,
}

// workerMessagesWithoutSpan are the messages that only note something in memory and may come many times a second. A span for
// each would push the spans of runs out of the export queue, so metrics count them.
var workerMessagesWithoutSpan = map[workerMessageKind]string{
	workerMessageHeartbeat: "notes a time in memory",
	workerMessageCredits:   "changes a number in memory",
	workerMessageLogLine:   "is published to the live log of the run",
}

// startMessageSpan starts the span of a message of a worker. runID is the run the message names, or empty.
func (s *workerService) startMessageSpan(ctx context.Context, kind workerMessageKind, projectID, workerID, runID string) (context.Context, trace.Span) {
	attrs := []attribute.KeyValue{
		attribute.String(telemetry.SpanKeyProjectID, projectID), attribute.String(telemetry.SpanKeyWorkerID, workerID),
	}
	if runID != "" && len(runID) <= maxRunIDLen {
		runID = internalRunID(runID)
		attrs = append(attrs, attribute.String(telemetry.SpanKeyRunID, runID))
		ctx = store.ContextWithTrace(ctx, s.registry.traceOf(projectID, workerID, runID), "")
	}
	return telemetry.StartSpan(ctx, workerMessageSpans[kind], trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(attrs...))
}

// traceOf returns the traceparent this gateway sent the worker with the assignment of the run, or "" for a run that
// another gateway sent.
func (r *ConnectionRegistry) traceOf(projectID, workerID, runID string) string {
	if r == nil {
		return ""
	}
	r.mu.RLock()
	w := r.workers[workerRegistryKey(projectID, workerID)]
	r.mu.RUnlock()
	if w == nil {
		return ""
	}
	return w.runs.trace(runID)
}

// traceparentOf returns the traceparent an assignment carries, or "" for another message.
func traceparentOf(msg *workerv1.ServerMessage) string {
	return msg.GetTaskAssignment().GetMetadata()[traceHeaders[domain.RunMetadataTraceParent]]
}

// failMessageSpan marks the span of a message failed. A refusal has a gRPC status and is expected; an internal or unknown
// status is a defect.
func failMessageSpan(span trace.Span, err error) {
	if _, named := errors.AsType[telemetry.SpanCoder](err); !named {
		st, ok := status.FromError(err)
		if ok && st.Code() != codes.OK && st.Code() != codes.Internal && st.Code() != codes.Unknown {
			telemetry.FailSpanExpected(span, st.Code().String())
			return
		}
	}
	telemetry.FailSpan(span, err)
}
