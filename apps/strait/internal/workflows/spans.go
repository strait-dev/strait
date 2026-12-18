package workflows

import (
	"context"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// A workflow run is one trace: a span for each call, under it a span for the work of each step the call saved, and
// a span with replay=true for each result the call got back from the journal. The id of the span of a step's work
// comes from the run, the step and the try, so a replay links to it from any process and nothing is stored.

// maxReplaySpans bounds the replay spans of one call or one page of the journal: a run calls its code again after
// each wait, so a run of thousands of steps would give millions of spans. The span of the call has the number of
// rows in KeySteps.
const maxReplaySpans = 100

// outcomes of a call that has no answer of serve().
const (
	callOutcomeRefused  = "refused"
	callOutcomeFailed   = "failed"
	callOutcomeUnserved = "unserved"
	callOutcomeLimit    = "over_limit"
	// callOutcomeOther is an answer the protocol does not have: its text is the customer's.
	callOutcomeOther = "other"
)

// startCallSpan starts the span of one call, and records the results the call gets back.
func startCallSpan(ctx context.Context, open *store.WorkflowCallOpen) (context.Context, trace.Span) {
	run := open.Run
	ctx, span := telemetry.StartSpan(ctx, telemetry.SpanWorkflowCall, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		attribute.String(telemetry.SpanKeyRunID, run.RunID),
		attribute.String(telemetry.SpanKeyProjectID, run.ProjectID),
		attribute.String(telemetry.SpanKeyEnvironmentID, run.EnvironmentID),
		attribute.String(telemetry.SpanKeyWorkflowID, run.WorkflowID),
		attribute.String(telemetry.SpanKeyMode, string(run.Mode)),
		attribute.Int(telemetry.SpanKeyAttempt, run.Attempt),
		attribute.Int(telemetry.SpanKeySteps, open.Journal.Total),
	))
	if span.SpanContext().IsSampled() {
		replay := replayRecorder{runID: run.RunID}
		for i := range open.Journal.Rows {
			row := &open.Journal.Rows[i]
			replay.add(ctx, row.Key, row.Type, row.State, row.Attempt)
		}
	}
	return ctx, span
}

// markCallEnd writes how the call ended on its span. A call the customer's side did not answer well is expected; one
// that Strait could not make is a defect.
func markCallEnd(span trace.Span, end CallEnd) {
	outcome := callOutcomeLimit
	switch {
	case end.Failure != nil && end.FailureReason == domain.FailureReasonSystemError:
		outcome = callOutcomeFailed
		telemetry.FailSpan(span, end.Failure)
	case end.Failure != nil:
		outcome = callOutcomeFailed
		telemetry.FailSpanExpected(span, string(end.FailureReason))
	case end.Refusal != nil:
		outcome = callOutcomeRefused
		telemetry.FailSpanExpected(span, callOutcomeRefused)
	case end.Unserved != nil:
		outcome = callOutcomeUnserved
	case end.Outcome != nil:
		outcome = outcomeWord(end.Outcome.Outcome)
	}
	span.SetAttributes(attribute.String(telemetry.SpanKeyOutcome, outcome))
}

// outcomeWord is the outcome of an answer as a state, so a text the protocol does not have never reaches a span.
func outcomeWord(outcome string) string {
	switch outcome {
	case OutcomeCompleted, OutcomeFailed, OutcomeWaiting, OutcomeContinue, OutcomeCodeChanged, OutcomeStopped, OutcomeVersionGone:
		return outcome
	default:
		return callOutcomeOther
	}
}

// callContext is ctx in the span of the call that sends a save or reads the journal over HTTP.
func callContext(ctx context.Context, caller Caller) context.Context {
	return store.ContextWithTrace(ctx, caller.Traceparent, "")
}

// recordSavedSteps records the work of the steps a save wrote. A row that was there before is a save sent again, whose
// work has its span already.
func recordSavedSteps(ctx context.Context, caller Caller, req *SaveRequest, reply *SaveReply) {
	ctx = callContext(ctx, caller)
	now := time.Now()
	for i := range reply.Saved {
		if i >= len(req.Steps) || !reply.Saved[i].Fresh {
			continue
		}
		step, saved := &req.Steps[i], &reply.Saved[i]
		key := domain.StepKey(step.Branch, step.Name, step.Counter)
		var fail func(trace.Span)
		if step.State == StepFailed {
			fail = func(span trace.Span) { telemetry.FailSpanExpected(span, "step_failed") }
		}
		attrs := append(stepAttributes(caller.RunID, key, step.Type, saved.State, saved.Attempt),
			attribute.String(telemetry.SpanKeyProjectID, caller.ProjectID),
			attribute.Int(telemetry.SpanKeyResultSize, len(step.Result)))
		telemetry.RecordSpanWithID(ctx, telemetry.SpanWorkflowStep, telemetry.StepSpanID(caller.RunID, key, saved.Attempt), fail,
			trace.WithTimestamp(now), trace.WithAttributes(attrs...),
			trace.WithTimestamp(now.Add(-time.Duration(step.TookMs)*time.Millisecond)))
	}
}

// recordReplayedSteps records the rows of a page of the journal that a call got back.
func recordReplayedSteps(ctx context.Context, runID string, rows []JournalStep) {
	replay := replayRecorder{runID: runID}
	for i := range rows {
		row := &rows[i]
		replay.add(ctx, domain.StepKey(row.Branch, row.Name, row.Counter), row.Type, row.State, row.Attempt)
	}
}

// replayRecorder records the replay spans of one page of the journal.
type replayRecorder struct {
	runID string
	count int
}

// add records one row, when it has a result the code gets back and does not work for again.
func (r *replayRecorder) add(ctx context.Context, key uuid.UUID, stepType, state string, attempt int) {
	parent := trace.SpanContextFromContext(ctx)
	if (state != StepCompleted && state != StepFailed) || r.count >= maxReplaySpans || !parent.IsValid() {
		return
	}
	r.count++
	first := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: parent.TraceID(), SpanID: telemetry.StepSpanID(r.runID, key, attempt), TraceFlags: parent.TraceFlags(), Remote: true,
	})
	_, span := telemetry.StartSpan(ctx, telemetry.SpanWorkflowStep, trace.WithLinks(trace.Link{SpanContext: first}),
		trace.WithAttributes(append(stepAttributes(r.runID, key, stepType, state, attempt), attribute.Bool(telemetry.SpanKeyReplay, true))...))
	span.End()
}

func stepAttributes(runID string, key uuid.UUID, stepType, state string, attempt int) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String(telemetry.SpanKeyRunID, runID),
		attribute.String(telemetry.SpanKeyStep, KeyText(key)),
		attribute.String(telemetry.SpanKeyStepType, stepType),
		attribute.String(telemetry.SpanKeyStepState, state),
		attribute.Int(telemetry.SpanKeyStepAttempt, attempt),
	}
}
