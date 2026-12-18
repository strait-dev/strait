package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/testutil/telemetrytest"
)

const (
	spanTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
	spanParent = "00-" + spanTrace + "-00f067aa0ba902b7-01"
)

// freshSaveStore answers every save as the first one of its steps.
type freshSaveStore struct{ answeringSaveStore }

func (freshSaveStore) SaveWorkflowSteps(_ context.Context, saves []store.WorkflowSave) ([]store.WorkflowSaveAnswer, error) {
	answers := make([]store.WorkflowSaveAnswer, len(saves))
	for i := range saves {
		answers[i].Verdict = store.WorkflowSaved
		for j := range saves[i].Steps {
			step := &saves[i].Steps[j]
			answers[i].Steps = append(answers[i].Steps, store.WorkflowSavedStep{Fresh: true, State: step.State, Attempt: step.Attempt})
		}
	}
	return answers, nil
}

func (freshSaveStore) OpenWorkflowWaits(_ context.Context, open store.WorkflowWaitOpening, _ store.WaitFilter) (store.WorkflowSaveAnswer, error) {
	answer := store.WorkflowSaveAnswer{Verdict: store.WorkflowSaved}
	for range open.Steps {
		answer.Steps = append(answer.Steps, store.WorkflowSavedStep{Fresh: true, State: StepWaiting, Attempt: 1})
	}
	return answer, nil
}

func spanText(t *testing.T, span sdktrace.ReadOnlySpan, key string) string {
	t.Helper()
	value, ok := telemetrytest.Attribute(span, key)
	require.True(t, ok, "%s has no %s", span.Name(), key)
	return value.AsString()
}

// OBS-043: a step of every type has a span when it is saved, in the trace of the call that the token names.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS043_EveryStepTypeHasASpan(t *testing.T) {
	waits := map[domain.StepType]StepWrite{
		domain.StepTypeSleep:        {Wait: json.RawMessage(`{"ms":1000}`)},
		domain.StepTypeSleepUntil:   {Wait: json.RawMessage(`{"until":"2030-01-01T00:00:00Z"}`)},
		domain.StepTypeWaitForEvent: {Wait: json.RawMessage(`{"event":"order.paid"}`)},
		domain.StepTypeInvoke:       {Wait: json.RawMessage(`{"invoke":{"kind":"job","slug":"j"}}`)},
		domain.StepTypeSelect:       {Branches: json.RawMessage(`{"timer":{"ms":1000},"paid":{"event":"order.paid"}}`)},
	}
	for _, stepType := range domain.StepTypes() {
		t.Run(string(stepType), func(t *testing.T) {
			rec := telemetrytest.Install(t)
			step, isWait := waits[stepType]
			step.Name, step.Type, step.State = "the name is the customer's", string(stepType), StepWaiting
			if !isWait {
				step.State, step.TookMs = savableTypes[stepType][0], 40
				if step.State == StepFailed {
					step.Error = &StepError{Message: "hidden"}
				}
				if stepType == domain.StepTypeRace || stepType == domain.StepTypeAll {
					step.DecidedBy = "a"
				}
			}
			caller := Caller{RunID: httpRun, ProjectID: httpProject, Attempt: 1, Claim: 1, Traceparent: spanParent}
			caller.Cleanup = stepType == domain.StepTypeCleanup
			_, err := NewSaver(freshSaveStore{}).Save(t.Context(), caller, &SaveRequest{Steps: []StepWrite{step}})
			require.NoError(t, err)

			span := rec.Span(telemetry.SpanWorkflowStep)
			assert.Equal(t, spanTrace, span.SpanContext().TraceID().String())
			assert.Equal(t, "00f067aa0ba902b7", span.Parent().SpanID().String(), "the step is under its call")
			assert.Equal(t, string(stepType), spanText(t, span, telemetry.SpanKeyStepType))
			assert.Equal(t, step.State, spanText(t, span, telemetry.SpanKeyStepState))
			assert.Equal(t, step.TookMs, span.EndTime().Sub(span.StartTime()).Milliseconds())
			_, replay := telemetrytest.Attribute(span, telemetry.SpanKeyReplay)
			assert.False(t, replay)
			for _, attr := range span.Attributes() {
				assert.NotContains(t, attr.Value.String(), "customer", "the name of a step stays out of its span")
			}
		})
	}
}

// journalStore is a call store whose journal has rows.
type journalStore struct {
	*p530Store

	rows []store.JournalRow
}

func (s *journalStore) ReadWorkflowJournal(context.Context, store.ProjectScope, string, uuid.UUID, int) (store.JournalPage, error) {
	return store.JournalPage{Rows: s.rows, Total: len(s.rows)}, nil
}

func spanJournalRow(name, state string) store.JournalRow {
	return store.JournalRow{Key: domain.StepKey("", name, 0), Name: name, Type: "run", State: state, Attempt: 2}
}

func spanEngine(t *testing.T, db CallStore) *Engine {
	t.Helper()
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "run-token-key-of-the-span-tests!!", AllowPrivateEndpoints: true})
	require.NoError(t, err)
	return engine
}

// OBS-014: a call has one span, under it one with replay=true for each result it gets back, linked to the span of the
// work. The token of the call carries the span, so the work of a new step is under it too.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS014_ACallRecordsTheResultsItGetsBack(t *testing.T) {
	rec := telemetrytest.Install(t, sdktrace.WithIDGenerator(telemetry.NewSpanIDGenerator()))
	const key = "run-token-key-of-the-span-tests!!"
	var token string
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token = r.Header.Get(HeaderRunToken)
		_, _ = w.Write([]byte(`{"protocol":"1.0","outcome":"completed","met":1,"output":null}`))
	}))
	defer endpoint.Close()
	db := &journalStore{p530Store: newP530Store(endpoint.URL, 2, 3), rows: []store.JournalRow{
		spanJournalRow("done", StepCompleted), spanJournalRow("declined", StepFailed), spanJournalRow("open", StepWaiting), spanJournalRow("again", StepRunning),
	}}
	engine := spanEngine(t, db)
	_, err := engine.RunCall(store.ContextWithTrace(t.Context(), spanParent, ""), p530RunID, 4)
	require.NoError(t, err)

	call := rec.Span(telemetry.SpanWorkflowCall)
	assert.Equal(t, spanTrace, call.SpanContext().TraceID().String())
	assert.Equal(t, "completed", spanText(t, call, telemetry.SpanKeyOutcome))
	replayed := rec.SpansNamed(telemetry.SpanWorkflowStep)
	require.Len(t, replayed, 2, "a step with no result is not replayed")
	for i, name := range []string{"done", "declined"} {
		span := replayed[i]
		assert.Equal(t, call.SpanContext().SpanID(), span.Parent().SpanID())
		replay, _ := telemetrytest.Attribute(span, telemetry.SpanKeyReplay)
		assert.True(t, replay.AsBool())
		require.Len(t, span.Links(), 1)
		assert.Equal(t, spanTrace, span.Links()[0].SpanContext.TraceID().String())
		assert.Equal(t, telemetry.StepSpanID(p530RunID, domain.StepKey("", name, 0), 2), span.Links()[0].SpanContext.SpanID())
	}

	claims, err := ParseCallToken(key, token, engine.now)
	require.NoError(t, err)
	assert.Equal(t, call.SpanContext().SpanID().String(), claims.Caller().Traceparent[36:52])
}

// A run that calls its code after each of thousands of waits would record every step in every call.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS014_TheReplaySpansOfACallAreBounded(t *testing.T) {
	rec := telemetrytest.Install(t)
	db := &journalStore{p530Store: newP530Store("http://127.0.0.1:1", 1, 3)}
	for i := range maxReplaySpans + 50 {
		db.rows = append(db.rows, spanJournalRow(strconv.Itoa(i), StepCompleted))
	}
	_, err := spanEngine(t, db).RunCall(t.Context(), p530RunID, 4)
	require.NoError(t, err)
	assert.Len(t, rec.SpansNamed(telemetry.SpanWorkflowStep), maxReplaySpans)
	steps, _ := telemetrytest.Attribute(rec.Span(telemetry.SpanWorkflowCall), telemetry.SpanKeySteps)
	assert.Equal(t, int64(maxReplaySpans+50), steps.AsInt64())
}

// OBS-019: a call the customer's side fails is expected, and one Strait cannot make is a defect.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS019_ACallEndsExpectedOrAsADefect(t *testing.T) {
	for name, tc := range map[string]struct {
		end      CallEnd
		code     string
		expected bool
	}{
		"no answer": {CallEnd{Failure: errors.New("no answer"), FailureReason: failureReasonTimeout}, "unreachable", true},
		"a refusal": {CallEnd{Refusal: &Refusal{}}, callOutcomeRefused, true},
		"a defect":  {CallEnd{Failure: errors.New("no body"), FailureReason: domain.FailureReasonSystemError}, telemetry.SpanCodeDefect, false},
	} {
		t.Run(name, func(t *testing.T) {
			rec := telemetrytest.Install(t)
			_, span := telemetry.StartSpan(t.Context(), telemetry.SpanWorkflowCall)
			markCallEnd(span, tc.end)
			span.End()
			got := rec.Span(telemetry.SpanWorkflowCall)
			assert.Equal(t, sdktrace.Status{Code: codes.Error, Description: tc.code}, got.Status())
			expected, _ := telemetrytest.Attribute(got, telemetry.SpanKeyErrorExpected)
			assert.Equal(t, tc.expected, expected.AsBool())
		})
	}
	code, expected := telemetry.SpanCodeOf(refuse(CodeClaimLost, "", "another call holds the run"))
	assert.Equal(t, CodeClaimLost, code)
	assert.True(t, expected)
	_, expected = telemetry.SpanCodeOf(refuse(CodeInternal, "", "x"))
	assert.False(t, expected)
}

// An answer with an outcome the protocol does not have puts no text of the customer in the span.
func TestOBS016_AnUnknownOutcomeIsOther(t *testing.T) {
	t.Parallel()
	assert.Equal(t, OutcomeWaiting, outcomeWord(OutcomeWaiting))
	assert.Equal(t, callOutcomeOther, outcomeWord("hidden-field"))
}
