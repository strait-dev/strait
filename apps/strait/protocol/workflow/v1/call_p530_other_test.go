package v1_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// journalStore is the CallStore of an engine that only builds bodies: it holds one journal.
type journalStore struct{ rows []store.JournalRow }

func (s journalStore) GetWorkflowCallRun(context.Context, string) (*store.WorkflowCallRun, error) {
	return nil, store.ErrRunNotFound
}

func (s journalStore) ReadWorkflowJournal(context.Context, store.ProjectScope, string, uuid.UUID, int) (store.JournalPage, error) {
	return store.JournalPage{Rows: s.rows, Total: len(s.rows)}, nil
}

func (s journalStore) OpenWorkflowEndpoint(context.Context, store.TenantScope, string) (store.WorkflowSigningSecrets, error) {
	return store.WorkflowSigningSecrets{}, store.ErrRunNotFound
}

func (s journalStore) EndWorkflowCall(context.Context, store.ProjectScope, store.WorkflowCallEnd, func(store.WorkflowCallState) store.WorkflowCallMove) (store.WorkflowCallMove, error) {
	return store.WorkflowCallMove{}, store.ErrRunNotFound
}

// Each call Strait sends to serve() has a defined body: the workflow, the run and its code version, the input,
// the saved results, the protocol version, the attempt and the key, and the schema of the protocol accepts it with
// no field it does not name (PROTO-039).
func TestCallBodyHasEveryField_PROTO039(t *testing.T) {
	t.Parallel()
	run := &store.WorkflowCallRun{
		RunID: uuid.Must(uuid.NewV7()).String(), ProjectID: uuid.NewString(), Workflow: "checkout", CodeVersion: "2026-12-14.1",
		State: domain.RunStateRunning, Attempt: 3, Claim: 5, IdempotencyKey: "ik_5f0c2d6b8e1a4f7390bd21c6a8e4d713",
		Payload: json.RawMessage(`{"order":42}`), Mode: domain.ExecutionModeHTTP, WaitsResolved: 1,
	}
	rows := []store.JournalRow{
		{Key: domain.StepKey("", "charge", 0), Name: "charge", Type: string(domain.StepTypeRun), State: workflows.StepCompleted, Attempt: 1, Order: 1, Result: json.RawMessage(`{"id":"ch_1"}`)},
		{Key: domain.StepKey("", "mail", 0), Name: "mail", Type: string(domain.StepTypeRun), State: workflows.StepCompleted, Attempt: 2, Order: 2, Result: json.RawMessage(`{"sent":true}`)},
	}
	engine, err := workflows.NewEngine(journalStore{rows: rows}, workflows.EngineConfig{RunTokenKey: "run-token-key", Client: &http.Client{Transport: http.DefaultTransport}})
	require.NoError(t, err)
	scope, err := store.NewProjectScope(run.ProjectID)
	require.NoError(t, err)

	raw, err := engine.Body(t.Context(), scope, run, workflows.DefaultHTTPBudget, workflows.DefaultHTTPTimeout)

	require.NoError(t, err)
	var body map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &body))
	for _, field := range []string{
		"protocol", "run_id", "workflow", "code_version", "claim", "attempt", "idempotency_key", "budget_ms", "timeout_ms",
		"input", "journal", "steps", "limits",
	} {
		assert.Contains(t, body, field)
	}
	var got workflows.CallBody
	require.NoError(t, json.Unmarshal(raw, &got))
	assert.Equal(t, workflows.ProtocolVersion, got.Protocol)
	assert.Equal(t, "checkout", got.Workflow)
	assert.Equal(t, "2026-12-14.1", got.CodeVersion)
	assert.Equal(t, 3, got.Attempt)
	assert.Equal(t, int64(5), got.Claim)
	assert.Equal(t, run.IdempotencyKey, got.IdempotencyKey)
	assert.JSONEq(t, `{"order":42}`, string(got.Input))
	require.Len(t, got.Journal, 2, "the saved results travel with the call")
	assert.JSONEq(t, `{"id":"ch_1"}`, string(got.Journal[0].Result))
	assert.Equal(t, 2, got.Steps)
	assert.True(t, strings.HasPrefix(got.RunID, "run_"), "the run is named by its public id: %s", got.RunID)

	schemas := compile(t, true)
	require.NoError(t, schemas["call"].Validate(parse(t, raw)), "the body of a call is what the protocol schema says")
}

// An answer is decoded in a time that does not depend on how hostile it is, and the size caps hold at their edge
// (PROTO-035, PROTO-040).
func TestAnswerDecodingIsBoundedInTimeAndSize_PROTO035_PROTO040(t *testing.T) {
	t.Parallel()
	frame := func(output string) string {
		return `{"protocol":"1.0","outcome":"completed","met":1,"output":` + output + `}`
	}
	at := workflows.MaxOutcomeBytes

	t.Run("PROTO-035 a hostile answer of the largest size is refused within a second", func(t *testing.T) {
		t.Parallel()
		hostile := map[string]string{
			"10,000 levels":       frame(strings.Repeat("[", 10_000) + strings.Repeat("]", 10_000)),
			"levels to the cap":   frame(strings.Repeat("[", at/2-100) + strings.Repeat("]", at/2-100)),
			"objects to the cap":  frame(strings.Repeat(`{"a":`, at/10) + "1" + strings.Repeat("}", at/10)),
			"many top-level keys": `{"protocol":"1.0","outcome":"continue","met":1` + strings.Repeat(`,"k":1`, at/8) + `}`,
			"invalid UTF-8":       frame(`"` + strings.Repeat("\xff", at/2) + `"`),
			"lone surrogates":     frame(`"` + strings.Repeat(`\ud800`, at/10) + `"`),
			"NaN list":            frame("[" + strings.Repeat("NaN,", at/8) + "NaN]"),
		}
		for name, body := range hostile {
			require.LessOrEqual(t, len(body), at, name)
			started := time.Now()
			_, err := workflows.ParseOutcome([]byte(body))
			elapsed := time.Since(started)
			require.Error(t, err, name)
			assert.Less(t, elapsed, time.Second, "%s took %s", name, elapsed)
		}
	})

	t.Run("PROTO-040 the size caps hold at their edge", func(t *testing.T) {
		t.Parallel()
		head := frame(`"`)
		padded := func(size int) []byte {
			return []byte(head + strings.Repeat("a", size-len(head)-len(`"}`)) + `"}`)
		}
		_, over := workflows.ParseOutcome(padded(at + 1))
		require.Error(t, over, "an answer one byte over the cap is refused")
		assert.Contains(t, over.Error(), "larger than")

		small, err := workflows.ParseOutcome(padded(workflows.MaxInlineResult))
		require.NoError(t, err, "a result at the inline cap is accepted")
		assert.Equal(t, workflows.OutcomeCompleted, small.Outcome)
		_, big := workflows.ParseOutcome(padded(workflows.MaxInlineResult + 1024))
		require.Error(t, big, "a result over the inline cap is refused: it goes by reference")
	})

	t.Run("PROTO-040 two outcomes in one answer are refused, whatever order they come in", func(t *testing.T) {
		t.Parallel()
		for _, body := range []string{
			`{"protocol":"1.0","outcome":"completed","outcome":"stopped","met":1}`,
			`{"protocol":"1.0","outcome":"stopped","outcome":"completed","met":1}`,
		} {
			_, err := workflows.ParseOutcome([]byte(body))
			assert.Error(t, err, body)
		}
	})
}
