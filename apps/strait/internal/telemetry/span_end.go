package telemetry

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math/rand/v2"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
)

// SpanTracerName is the tracer of every span of the server.
const SpanTracerName = "strait"

// The codes of errors that name no code of their own.
const (
	SpanCodeDefect   = "unexpected"
	SpanCodeCanceled = "canceled"
	SpanCodeTimeout  = "timeout"
	SpanCodeDeclared = "declared_error"
)

// StartSpan starts a span of the server.
func StartSpan(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return otel.Tracer(SpanTracerName).Start(ctx, name, opts...) //nolint:spancheck // The caller ends the span.
}

// SpanCoder is an error that is part of normal service and names itself with a fixed code. An error that returns ""
// is a defect.
type SpanCoder interface {
	error
	SpanErrorCode() string
}

// SpanCodeOf returns the code of err, and whether err is expected: a typed error, a declared error of the customer's
// code, or a context that ended. Everything else is a defect.
func SpanCodeOf(err error) (code string, expected bool) {
	if coder, ok := errors.AsType[SpanCoder](err); ok {
		if code := coder.SpanErrorCode(); code != "" {
			return code, true
		}
		return SpanCodeDefect, false
	}
	if tagged, ok := errors.AsType[domain.TaggedError](err); ok {
		return tagged.ErrorTag(), true
	}
	if _, ok := errors.AsType[*domain.DeclaredError](err); ok {
		return SpanCodeDeclared, true
	}
	switch {
	case errors.Is(err, context.Canceled):
		return SpanCodeCanceled, true
	case errors.Is(err, context.DeadlineExceeded):
		return SpanCodeTimeout, true
	}
	return SpanCodeDefect, false
}

// FailSpan marks the span failed with err, which keeps the span whatever the sampling rate. An expected error leaves its
// code. A defect also leaves an exception with its type and the stack. The text of err never leaves the process
// in a span, because it may hold what a customer sent: the log of the failure has it, with the trace id.
func FailSpan(span trace.Span, err error) {
	if err == nil || !span.IsRecording() {
		return
	}
	code, expected := SpanCodeOf(err)
	if !expected {
		span.RecordError(err, trace.WithStackTrace(true))
	}
	markSpan(span, code, expected)
}

// FailSpanExpected marks the span failed with the code of something that is part of normal service and has no typed
// error, such as a timeout.
func FailSpanExpected(span trace.Span, code string) { markSpan(span, code, true) }

// FailSpanDefect marks the span failed with the code of a failure of the server that has no error value.
func FailSpanDefect(span trace.Span, code string) { markSpan(span, code, false) }

func markSpan(span trace.Span, code string, expected bool) {
	span.SetAttributes(attribute.String(SpanKeyErrorCode, code), attribute.Bool(SpanKeyErrorExpected, expected))
	span.SetStatus(codes.Error, code)
}

type spanIDKey struct{}

// StepSpanID is the id of the span of the work of one try of a step of a workflow run. The same step of the same run
// gives the same id in every process, so a later call links to the span without a place to keep its id.
func StepSpanID(runID string, stepKey [16]byte, attempt int) trace.SpanID {
	text := make([]byte, 0, len(runID)+len(stepKey)+8)
	text = append(text, runID...)
	text = append(text, stepKey[:]...)
	text = binary.BigEndian.AppendUint64(text, uint64(max(attempt, 0)))
	sum := sha256.Sum256(text)
	var id trace.SpanID
	copy(id[:], sum[:])
	return id
}

// RecordSpanWithID records a span that has already ended, with an id the caller knows. It needs the tracer provider to
// have the generator of NewSpanIDGenerator; another one gives the span an id of its own. The span can have no child.
func RecordSpanWithID(ctx context.Context, name string, id trace.SpanID, fail func(trace.Span), end trace.SpanEndEventOption, opts ...trace.SpanStartOption) {
	_, span := StartSpan(context.WithValue(ctx, spanIDKey{}, id), name, opts...)
	if fail != nil {
		fail(span)
	}
	span.End(end)
}

// spanIDGenerator makes random ids, and the span id RecordSpanWithID asks for.
type spanIDGenerator struct{}

// NewSpanIDGenerator returns the id generator of the tracer provider of the server.
func NewSpanIDGenerator() sdktrace.IDGenerator { return spanIDGenerator{} }

func (g spanIDGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	var id trace.TraceID
	for !id.IsValid() {
		binary.NativeEndian.PutUint64(id[:8], rand.Uint64()) //nolint:gosec // A trace id is no secret.
		binary.NativeEndian.PutUint64(id[8:], rand.Uint64()) //nolint:gosec // A trace id is no secret.
	}
	return id, g.NewSpanID(ctx, id)
}

func (spanIDGenerator) NewSpanID(ctx context.Context, _ trace.TraceID) trace.SpanID {
	if id, ok := ctx.Value(spanIDKey{}).(trace.SpanID); ok && id.IsValid() {
		return id
	}
	var id trace.SpanID
	for !id.IsValid() {
		binary.NativeEndian.PutUint64(id[:], rand.Uint64()) //nolint:gosec // A span id is no secret.
	}
	return id
}
