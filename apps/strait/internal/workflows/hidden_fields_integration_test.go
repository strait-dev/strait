//go:build integration

package workflows_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// A run whose step result and typed step error hold fields named like secrets, and whose output does too. The
// journal keeps each as the client sent it, and the journal read gives it back to the code (WFL-024). Nothing of
// them reaches a log line, an outbox event or a span: the server logs ids and codes, events carry the run and
// its state, and spans the ids of the statement (WFL-024, WFL-170). The run is recorded against workflowcall: its
// claim, three saves and the end that completes it.
//
// Not parallel: it swaps the default logger and the global tracer provider to read what they got.
func TestConform_HiddenFieldsStayInTheJournal_WFL024_WFL170(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		otel.SetTracerProvider(previousProvider)
		_ = provider.Shutdown(context.WithoutCancel(t.Context()))
	})

	const (
		resultSecret = "canary-result-hunter2"
		errorSecret  = "canary-error-sk_live_1"
		outputSecret = "canary-output-token"
	)
	s := newStepResults(t)
	rec := resultTrace(t)
	caller := s.claimed(t, rec)
	no := false

	t.Run("WFL-024 a result with secret-named fields is saved and read back as sent", func(t *testing.T) {
		reply, err := s.save(t, caller, "charge", json.RawMessage(`{"card":{"password":"`+resultSecret+`","api_key":"x"}}`))
		require.NoError(t, err)
		require.Len(t, reply.Saved, 1)
		require.NoError(t, rec.Record("Save", []any{1}, wftrace.Step("1", 1)))

		page, err := s.saver.ReadSteps(t.Context(), caller, "", nil)
		require.NoError(t, err)
		require.Len(t, page.Steps, 1)
		assert.Contains(t, string(page.Steps[0].Result), resultSecret, "the journal read gives the code what it saved")
	})

	t.Run("WFL-170 a typed error with a secret-named field is kept in the journal", func(t *testing.T) {
		// A failed try that will not retry is no step of the model, whose journal holds done
		// steps only, so the trace sees no change.
		reply, err := s.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{{
			Name: "refund", Type: string(domain.StepTypeRun), State: workflows.StepFailed, Attempt: 1,
			Error: &workflows.StepError{
				Type: "card_declined", Message: "declined", Retry: &no,
				Data: json.RawMessage(`{"secret":"` + errorSecret + `"}`),
			},
		}}})
		require.NoError(t, err)
		require.Len(t, reply.Saved, 1)
		require.NoError(t, rec.See())

		page, err := s.saver.ReadSteps(t.Context(), caller, "", nil)
		require.NoError(t, err)
		refund, found := lo.Find(page.Steps, func(step workflows.JournalStep) bool { return step.Name == "refund" })
		require.True(t, found, "the failed step is in the journal")
		require.NotNil(t, refund.Error)
		assert.Contains(t, string(refund.Error.Data), errorSecret, "the journal read gives the code the typed error it saved")

		// The model's second step is a wait, which an event resolves; its third a step after it.
		reply, err = s.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{{
			Name: "paid", Type: string(domain.StepTypeWaitForEvent), State: workflows.StepWaiting,
			Wait: json.RawMessage(`{"event":"order.paid"}`),
		}}})
		require.NoError(t, err)
		require.Len(t, reply.Saved, 1)
		require.NoError(t, rec.Record("OpenWait", []any{1}, wftrace.Set("wait", "open")))
		resolved, err := s.q.ResolveWorkflowSteps(t.Context(), caller.RunID, []store.WorkflowStepResolution{{
			Key: domain.StepKey("", "paid", 0), State: workflows.StepCompleted, Result: json.RawMessage(`"event"`),
		}})
		require.NoError(t, err)
		require.Equal(t, 1, resolved)
		require.NoError(t, rec.Record("Event", nil, wftrace.Set("wait", "resolved"), wftrace.Step("2", 6)))
		reply, err = s.save(t, caller, "ship", json.RawMessage(`true`))
		require.NoError(t, err)
		require.Len(t, reply.Saved, 1)
		require.NoError(t, rec.Record("Save", []any{1}, wftrace.Step("3", 1)))
	})

	scope, err := store.NewProjectScope(s.project)
	require.NoError(t, err)
	move, err := s.q.EndWorkflowCall(t.Context(), scope, store.WorkflowCallEnd{RunID: caller.RunID, Attempt: 1, Claim: 1},
		func(store.WorkflowCallState) store.WorkflowCallMove {
			return store.WorkflowCallMove{To: domain.RunStateCompleted, Result: json.RawMessage(`{"token":"` + outputSecret + `"}`)}
		})
	require.NoError(t, err)
	require.Equal(t, domain.RunStateCompleted, move.To)
	require.NoError(t, rec.Record("Complete", nil, wftrace.Run("completed"), wftrace.Set("open", false)))
	conformCall(t, rec)

	secrets := []string{resultSecret, errorSecret, outputSecret}
	t.Run("WFL-024 WFL-170 no log line holds a step result, a step error or the output", func(t *testing.T) {
		for _, secret := range secrets {
			assert.NotContains(t, logs.String(), secret)
		}
	})
	t.Run("WFL-024 WFL-170 no outbox event of the run holds them", func(t *testing.T) {
		var events int
		var payloads string
		require.NoError(t, s.pool.QueryRow(t.Context(), `
			SELECT count(*), COALESCE(string_agg(payload::text || ' ' || topic, ' '), '') FROM event_outbox
			WHERE aggregate_id = $1 OR payload::text LIKE '%' || $1 || '%'`, caller.RunID).Scan(&events, &payloads))
		require.Positive(t, events, "the end of the run writes its events, so their absence proves nothing")
		for _, secret := range secrets {
			assert.NotContains(t, payloads, secret)
		}
	})
	t.Run("WFL-024 WFL-170 no span holds them", func(t *testing.T) {
		ended := spans.Ended()
		require.NotEmpty(t, ended, "the save and the end make spans")
		var text strings.Builder
		for _, span := range ended {
			text.WriteString(span.Name())
			for _, attr := range span.Attributes() {
				text.WriteString(" " + string(attr.Key) + "=" + attr.Value.Emit())
			}
			for _, event := range span.Events() {
				text.WriteString(" " + event.Name)
				for _, attr := range event.Attributes {
					text.WriteString(" " + attr.Value.Emit())
				}
			}
			text.WriteString(" " + span.Status().Description)
		}
		for _, secret := range secrets {
			assert.NotContains(t, text.String(), secret)
		}
	})
}
