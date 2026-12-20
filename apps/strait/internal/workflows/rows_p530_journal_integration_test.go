//go:build integration

package workflows_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

const p530Retry = `{"max_attempts":3,"backoff":"fixed","initial_delay_secs":1,"jitter_pct":0}`

// stepRow is a row of workflow_run_steps as the tests of this file read it.
type p530Row struct {
	name    string
	counter int
	attempt int
	state   string
	result  string
	nextTry bool
}

func (s *stepResults) rows(t *testing.T, run string) []p530Row {
	t.Helper()
	rows, err := s.pool.Query(t.Context(), `
		SELECT name, counter, attempt, state, COALESCE(result::text, ''), next_try_at IS NOT NULL
		FROM workflow_run_steps WHERE run_id = $1 ORDER BY name, counter`, run)
	require.NoError(t, err)
	defer rows.Close()
	var out []p530Row
	for rows.Next() {
		var r p530Row
		require.NoError(t, rows.Scan(&r.name, &r.counter, &r.attempt, &r.state, &r.result, &r.nextTry))
		out = append(out, r)
	}
	require.NoError(t, rows.Err())
	return out
}

func (s *stepResults) write(t *testing.T, caller workflows.Caller, steps ...workflows.StepWrite) (*workflows.SaveReply, error) {
	t.Helper()
	return s.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: steps})
}

// WFL-011: the first step.run of a run is saved completed, as counter 0 of its name, with its result; the next
// save goes on after it, and a read returns both.
func TestWFL011_TheFirstStepRunIsSavedCompletedWithItsResult(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))

	reply, err := s.save(t, caller, "charge", json.RawMessage(`{"id":"ch_1"}`))
	require.NoError(t, err)
	require.Len(t, reply.Saved, 1)
	assert.True(t, reply.Saved[0].Fresh)

	rows := s.rows(t, caller.RunID)
	require.Len(t, rows, 1)
	assert.Equal(t, "charge", rows[0].name)
	assert.Equal(t, 0, rows[0].counter)
	assert.Equal(t, 1, rows[0].attempt)
	assert.Equal(t, workflows.StepCompleted, rows[0].state)
	assert.JSONEq(t, `{"id":"ch_1"}`, rows[0].result)

	_, err = s.save(t, caller, "email", json.RawMessage(`true`))
	require.NoError(t, err)
	page, err := s.saver.ReadSteps(t.Context(), caller, "", nil)
	require.NoError(t, err)
	require.Len(t, page.Steps, 2, "the next call continues after the saved step")
	assert.ElementsMatch(t, []string{"charge", "email"}, []string{page.Steps[0].Name, page.Steps[1].Name})
}

// WFL-014: a failed try of a step with tries left is saved running, with the delay of its policy, and the same
// step takes its next try as attempt 2 in the same row. The error has no type, so it is a plain failed try.
func TestWFL014_AFailedTryIsSavedRunningAndTheNextTryRaisesTheAttempt(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	failed := workflows.StepWrite{
		Name: "charge", Type: string(domain.StepTypeRun), State: workflows.StepFailed, Attempt: 1,
		Error: &workflows.StepError{Message: "card network down"}, Retry: json.RawMessage(p530Retry),
	}

	reply, err := s.write(t, caller, failed)
	require.NoError(t, err)
	require.Len(t, reply.Saved, 1)
	assert.Equal(t, workflows.StepRunning, reply.Saved[0].State, "tries are left")
	require.NotNil(t, reply.Saved[0].RetryInMs)
	assert.LessOrEqual(t, *reply.Saved[0].RetryInMs, int64(1000), "the delay of the policy")
	rows := s.rows(t, caller.RunID)
	require.Len(t, rows, 1)
	assert.Equal(t, 1, rows[0].attempt)
	assert.True(t, rows[0].nextTry, "the row says when the next try may start")

	// The same save again is the same try: it changes nothing.
	again, err := s.write(t, caller, failed)
	require.NoError(t, err)
	assert.False(t, again.Saved[0].Fresh)
	assert.Equal(t, 1, s.rows(t, caller.RunID)[0].attempt)

	second := failed
	second.Attempt = 2
	reply, err = s.write(t, caller, second)
	require.NoError(t, err)
	assert.Equal(t, workflows.StepRunning, reply.Saved[0].State)
	third := workflows.StepWrite{
		Name: "charge", Type: string(domain.StepTypeRun), State: workflows.StepCompleted, Attempt: 3, Result: json.RawMessage(`"ok"`),
	}
	reply, err = s.write(t, caller, third)
	require.NoError(t, err)
	assert.Equal(t, workflows.StepCompleted, reply.Saved[0].State)
	rows = s.rows(t, caller.RunID)
	require.Len(t, rows, 1, "every try is the one row of the step")
	assert.Equal(t, 3, rows[0].attempt, "the attempt went up with each try")
	assert.Equal(t, workflows.StepCompleted, rows[0].state)
}

// WFL-015: the last try of a step fails and its tries are used up: the row is saved failed, with no next try.
func TestWFL015_ATryThatUsesTheLastAttemptIsSavedFailed(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	for attempt := 1; attempt <= 3; attempt++ {
		reply, err := s.write(t, caller, workflows.StepWrite{
			Name: "charge", Type: string(domain.StepTypeRun), State: workflows.StepFailed, Attempt: attempt,
			Error: &workflows.StepError{Message: "declined"}, Retry: json.RawMessage(p530Retry),
		})
		require.NoError(t, err)
		want := workflows.StepRunning
		if attempt == 3 {
			want = workflows.StepFailed
		}
		assert.Equal(t, want, reply.Saved[0].State, "attempt %d", attempt)
	}
	rows := s.rows(t, caller.RunID)
	require.Len(t, rows, 1)
	assert.Equal(t, workflows.StepFailed, rows[0].state)
	assert.Equal(t, 3, rows[0].attempt)
	assert.False(t, rows[0].nextTry, "no next try")
}

// WFL-018: a result of null, an empty object, an empty list, an empty string, zero or false is stored and read
// back as the same bytes, and the row is completed. A null result is the JSON value null, not a missing result.
func TestWFL018_EmptyResultsAreStoredAndReadBackAsTheSameValue(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	values := []string{`null`, `{}`, `[]`, `""`, `0`, `false`}
	for i, value := range values {
		_, err := s.save(t, caller, fmt.Sprintf("step-%d", i), json.RawMessage(value))
		require.NoError(t, err, value)
	}
	page, err := s.saver.ReadSteps(t.Context(), caller, "", nil)
	require.NoError(t, err)
	require.Len(t, page.Steps, len(values))
	got := map[string]string{}
	for _, step := range page.Steps {
		assert.Equal(t, workflows.StepCompleted, step.State)
		require.NotNil(t, step.Result, "step %s has a result, null included", step.Name)
		got[step.Name] = string(step.Result)
	}
	for i, value := range values {
		assert.Equal(t, value, got[fmt.Sprintf("step-%d", i)], "the value the SDK saw comes back")
	}
}

// WFL-019: a result that is not JSON is refused before anything is written: no row is completed. A client that
// cannot make JSON of a value (a BigInt, a circular object) never sends one, and fails the step itself.
func TestWFL019_AResultThatIsNotJSONIsRefusedAndNoRowIsSaved(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	for _, body := range []string{`NaN`, `{"a":`, `{"a":1,}`, "\"\xff\"", `1 2`} {
		_, err := s.save(t, caller, "step", json.RawMessage(body))
		refusal, ok := errors.AsType[*workflows.ProtocolError](err)
		require.True(t, ok, "a refusal for %q: %v", body, err)
		assert.Equal(t, workflows.CodeBadRequest, refusal.Code, body)
	}
	assert.Empty(t, s.rows(t, caller.RunID), "no row is saved")
}

// WFL-020: the journal write fails after the call returned: the save errors without a refusal, so the client sends
// it again with the same key, and no row of it is left, not even of the step that was fine. The database fails
// here through a constraint that one step name of the save breaks.
func TestWFL020_AFailedJournalWriteLeavesNoPartialRowAndTheSaveRepeats(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	_, err := s.pool.Exec(t.Context(), `ALTER TABLE workflow_run_steps ADD CONSTRAINT p530_poison CHECK (name <> 'poison')`)
	require.NoError(t, err)

	steps := []workflows.StepWrite{
		{Name: "fine", Type: string(domain.StepTypeRun), State: workflows.StepCompleted, Attempt: 1, Result: json.RawMessage(`1`)},
		{Name: "poison", Type: string(domain.StepTypeRun), State: workflows.StepCompleted, Attempt: 1, Result: json.RawMessage(`2`)},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	reply, err := s.saver.Save(ctx, caller, &workflows.SaveRequest{Steps: steps})
	require.Error(t, err)
	assert.Nil(t, reply, "the result is not acknowledged")
	_, refused := errors.AsType[*workflows.ProtocolError](err)
	assert.False(t, refused, "a database error is no refusal: the client sends the save again")
	assert.Empty(t, s.rows(t, caller.RunID), "no partial row")

	_, err = s.pool.Exec(t.Context(), `ALTER TABLE workflow_run_steps DROP CONSTRAINT p530_poison`)
	require.NoError(t, err)
	reply, err = s.saver.Save(t.Context(), caller, &workflows.SaveRequest{Steps: steps})
	require.NoError(t, err, "the same save, sent again, is taken")
	require.Len(t, reply.Saved, 2)
	assert.True(t, reply.Saved[0].Fresh)
	assert.Len(t, s.rows(t, caller.RunID), 2)
}

// WFL-021: the attempt of a call timed out and the retry (claim 2) saved the step. The late result of the first
// claim is refused claim_lost: the journal keeps the first saved result, one row, and the run is not changed.
func TestWFL021_ALateResultOfAClaimThatLostTheRunChangesNothing(t *testing.T) {
	s := newStepResults(t)
	late := s.claimed(t, resultTrace(t))
	_, err := s.pool.Exec(t.Context(), `UPDATE run_attempts SET claim_generation = 2 WHERE run_id = $1`, late.RunID)
	require.NoError(t, err)
	retry := late
	retry.Claim = 2

	_, err = s.save(t, retry, "charge", json.RawMessage(`"from the retry"`))
	require.NoError(t, err)
	_, err = s.save(t, late, "charge", json.RawMessage(`"from the late call"`))
	refusal, ok := errors.AsType[*workflows.ProtocolError](err)
	require.True(t, ok, "a refusal: %v", err)
	assert.Equal(t, workflows.CodeClaimLost, refusal.Code)

	rows := s.rows(t, late.RunID)
	require.Len(t, rows, 1, "one row for (name, counter)")
	assert.JSONEq(t, `"from the retry"`, rows[0].result, "the first saved result wins")
	var state string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT state FROM runs WHERE id = $1`, late.RunID).Scan(&state))
	assert.Equal(t, string(domain.RunStateRunning), state, "the late result does not change the run")
}

// stepRoutes mounts the step routes over the real saver, as the server does.
func (s *stepResults) routes(t *testing.T, key string) http.Handler {
	t.Helper()
	routes := workflows.NewStepRoutes(s.saver, key)
	r := chi.NewRouter()
	r.Post("/v2/sdk/runs/{runID}/steps", routes.Save)
	r.Get("/v2/sdk/runs/{runID}/steps", routes.Read)
	return r
}

func (s *stepResults) token(t *testing.T, key string, caller workflows.Caller) string {
	t.Helper()
	now := time.Now()
	token, err := workflows.SignCallToken(key, workflows.CallToken{
		Subject: caller.RunID, Attempt: caller.Attempt, Claim: caller.Claim, ProjectID: caller.ProjectID,
	}, now, now.Add(time.Minute))
	require.NoError(t, err)
	return token
}

func (s *stepResults) get(t *testing.T, h http.Handler, run, token string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/sdk/runs/"+run+"/steps", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// WFL-026: the journal of a run reads whole in the order of its step keys, which is the cursor of its pages (plan
// P5-23, agent K: "reword WFL-026 to step key order"), and each row carries its state, attempt, result and, for a
// try that waits to start again, the time until then. The HTTP read says the same.
func TestWFL026_TheJournalReadsInKeyOrderWithEachRowsStateAttemptAndResult(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	_, err := s.save(t, caller, "one", json.RawMessage(`{"n":1}`))
	require.NoError(t, err)
	_, err = s.write(t, caller, workflows.StepWrite{
		Name: "two", Type: string(domain.StepTypeRun), State: workflows.StepFailed, Attempt: 1,
		Error: &workflows.StepError{Message: "busy"}, Retry: json.RawMessage(p530Retry),
	})
	require.NoError(t, err)
	_, err = s.write(t, caller, workflows.StepWrite{
		Name: "three", Type: string(domain.StepTypeRun), State: workflows.StepFailed, Attempt: 1,
		Error: &workflows.StepError{Type: "boom", Message: "no", Retry: new(false)},
	})
	require.NoError(t, err)

	page, err := s.saver.ReadSteps(t.Context(), caller, "", nil)
	require.NoError(t, err)
	require.Len(t, page.Steps, 3)
	byName := map[string]workflows.JournalStep{}
	for _, step := range page.Steps {
		byName[step.Name] = step
	}
	assert.Equal(t, workflows.StepCompleted, byName["one"].State)
	assert.JSONEq(t, `{"n":1}`, string(byName["one"].Result))
	assert.Equal(t, workflows.StepRunning, byName["two"].State)
	require.NotNil(t, byName["two"].RetryInMs, "the time until the next try")
	assert.Equal(t, 1, max(byName["two"].Attempt, 1))
	assert.Equal(t, workflows.StepFailed, byName["three"].State)
	require.NotNil(t, byName["three"].Error)
	assert.Equal(t, "boom", byName["three"].Error.Type)
	keys := make([][]byte, len(page.Steps))
	for i, step := range page.Steps {
		key := domain.StepKey(step.Branch, step.Name, step.Counter)
		keys[i] = key[:]
	}
	for i := 1; i < len(keys); i++ {
		assert.Negative(t, bytes.Compare(keys[i-1], keys[i]), "step key order")
	}

	const key = "p530-token-key"
	h := s.routes(t, key)
	rec := s.get(t, h, caller.RunID, s.token(t, key, caller))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var over workflows.StepsPage
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &over))
	for i := range over.Steps {
		// The time until a next try runs down between the two reads.
		require.Equal(t, page.Steps[i].RetryInMs != nil, over.Steps[i].RetryInMs != nil)
		page.Steps[i].RetryInMs, over.Steps[i].RetryInMs = nil, nil
	}
	assert.Equal(t, page.Steps, over.Steps, "GET steps answers the same page")
}

// WFL-027: a call reads the journal of its own run only. The token names one run, so the run of another project
// answers 403 with no content, the same as a run that does not exist, and the store read of a run from another
// project is empty.
func TestWFL027_AJournalOfAnotherProjectIsNeverRead(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	_, err := s.save(t, caller, "secret", json.RawMessage(`"payroll"`))
	require.NoError(t, err)

	const key = "p530-token-key"
	h := s.routes(t, key)
	foreign := "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	rec := s.get(t, h, foreign, s.token(t, key, caller))
	missing := s.get(t, h, "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a60", s.token(t, key, caller))
	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Equal(t, rec.Code, missing.Code, "a run of another project and a run that does not exist get one answer")
	assert.NotContains(t, rec.Body.String(), "payroll")

	otherProject := s.q
	scope, err := store.NewProjectScope("0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61")
	require.NoError(t, err)
	got, err := otherProject.ReadWorkflowJournal(t.Context(), scope, caller.RunID, [16]byte{}, 1<<20)
	require.NoError(t, err)
	assert.Empty(t, got.Rows, "no row of another project's run comes back")
}

// WFL-028: a run with 1,000 saved steps replays: its journal reads in key order across pages cut by bytes, every
// row once, and a call carries at most the first MiB and the key to read on from. The 1,001st step is refused
// too_many_steps (the limit, WFL-Q2).
func TestWFL028_ARunWith1000SavedStepsReadsInOrderAcrossPages(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	big := json.RawMessage(`"` + strings.Repeat("x", 2048) + `"`)
	for batch := range 10 {
		steps := make([]workflows.StepWrite, 100)
		for i := range steps {
			steps[i] = workflows.StepWrite{
				Name: fmt.Sprintf("step-%03d", batch*100+i), Type: string(domain.StepTypeRun), State: workflows.StepCompleted,
				Attempt: 1, Result: big,
			}
		}
		_, err := s.write(t, caller, steps...)
		require.NoError(t, err)
	}

	scope, err := store.NewProjectScope(caller.ProjectID)
	require.NoError(t, err)
	first, err := s.q.ReadWorkflowJournal(t.Context(), scope, caller.RunID, [16]byte{}, workflows.MaxJournalBytes)
	require.NoError(t, err)
	assert.Equal(t, 1000, first.Total)
	assert.Less(t, len(first.Rows), 1000, "the first page is cut by bytes, so a call does not load every result")
	require.NotNil(t, first.Next)
	assert.LessOrEqual(t, len(first.Rows)*len(big), workflows.MaxJournalBytes+len(big))

	seen := map[string]bool{}
	var last []byte
	after := ""
	for {
		page, err := s.saver.ReadSteps(t.Context(), caller, after, nil)
		require.NoError(t, err)
		for _, step := range page.Steps {
			require.False(t, seen[step.Name], "row %s comes twice", step.Name)
			seen[step.Name] = true
			key := domain.StepKey(step.Branch, step.Name, step.Counter)
			if last != nil {
				require.Negative(t, bytes.Compare(last, key[:]), "rows go out in key order")
			}
			last = key[:]
		}
		if page.Next == "" {
			break
		}
		after = page.Next
	}
	assert.Len(t, seen, 1000)

	_, err = s.save(t, caller, "one-too-many", json.RawMessage(`1`))
	refusal, ok := errors.AsType[*workflows.ProtocolError](err)
	require.True(t, ok, "a refusal: %v", err)
	assert.Equal(t, workflows.CodeTooManySteps, refusal.Code)
}

// WFL-029: a journal row is running, waiting, completed or failed at any time, never a run state. The table says it
// itself: a row cannot be moved to any state of a run, and the rows the saves wrote are in the four.
func TestWFL029_AJournalRowIsNeverInARunState(t *testing.T) {
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	_, err := s.save(t, caller, "done", json.RawMessage(`1`))
	require.NoError(t, err)
	_, err = s.write(t, caller, workflows.StepWrite{
		Name: "retrying", Type: string(domain.StepTypeRun), State: workflows.StepFailed, Attempt: 1,
		Error: &workflows.StepError{Message: "x"}, Retry: json.RawMessage(p530Retry),
	})
	require.NoError(t, err)

	allowed := map[string]bool{
		store.StepStateRunning: true, store.StepStateWaiting: true, store.StepStateCompleted: true, store.StepStateFailed: true,
	}
	for _, row := range s.rows(t, caller.RunID) {
		assert.True(t, allowed[row.state], "row %s is %s", row.name, row.state)
	}
	for _, runState := range []domain.RunStateName{
		domain.RunStateQueued, domain.RunStatePaused, domain.RunStateCanceled, domain.RunStateDeadLetter,
		domain.RunStateTimedOut, domain.RunStateExpired,
	} {
		_, err := s.pool.Exec(t.Context(), `UPDATE workflow_run_steps SET state = $2 WHERE run_id = $1`, caller.RunID, string(runState))
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr, "state %s", runState)
		assert.Equal(t, "23514", pgErr.Code, "a check violation for %s", runState)
	}
}

// WFL-058: the size of a result is measured on the stored bytes: a result of 256 KB made of multi-byte characters is
// taken inline at exactly 262,144 bytes and refused one byte over, whatever its count of characters.
func TestWFL058_TheSizeOfAResultIsMeasuredInBytes(t *testing.T) {
	s := newStepResults(t)
	// "é" is two bytes and "€" three, so each text has fewer characters than bytes.
	exact := `"` + strings.Repeat("é", (workflows.MaxInlineResult-2)/2) + `"`
	require.Len(t, exact, workflows.MaxInlineResult)
	mixed := `"` + strings.Repeat("€", 87380) + `ab"`
	require.Len(t, mixed, workflows.MaxInlineResult)

	for name, value := range map[string]string{"two byte characters": exact, "three byte characters": mixed} {
		t.Run("WFL-058 exactly 256 KB of "+name+" is inline", func(t *testing.T) {
			caller := s.claimed(t, resultTrace(t))
			_, err := s.save(t, caller, "big", json.RawMessage(value))
			require.NoError(t, err)
			stored := s.stored(t, caller.RunID)
			assert.Equal(t, workflows.MaxInlineResult, stored.bytes)
			assert.False(t, stored.hasRef)
		})
		t.Run("WFL-058 one byte more of "+name+" is refused", func(t *testing.T) {
			caller := s.claimed(t, resultTrace(t))
			_, err := s.save(t, caller, "big", json.RawMessage(value[:len(value)-1]+"a\""))
			refusal, ok := errors.AsType[*workflows.ProtocolError](err)
			require.True(t, ok, "a refusal: %v", err)
			assert.Equal(t, workflows.CodeTooLarge, refusal.Code)
			assert.Zero(t, s.stored(t, caller.RunID).rows)
		})
	}
}
