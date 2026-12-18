//go:build integration

package workflows

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// holdRun makes the run running under the claim after its last one, with its attempt open, as the queue leaves it.
func (w *registerWorld) holdRun(t *testing.T, runID string) int64 {
	t.Helper()
	var claim int64
	require.NoError(t, w.pool.QueryRow(context.Background(), `
		UPDATE runs SET state = 'running', attempt = 1, ready_generation = ready_generation + 1, started_at = now(),
			max_attempts = 3
		WHERE id = $1 RETURNING ready_generation`, runID).Scan(&claim))
	_, err := w.pool.Exec(context.Background(), `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		VALUES ($1, $2, 1, $3, interval '1 hour', now())
		ON CONFLICT (run_id, attempt_number) DO UPDATE SET claim_generation = EXCLUDED.claim_generation,
			outcome = NULL, finished_at = NULL, heartbeat_at = now()`, runID, w.project, claim)
	require.NoError(t, err)
	return claim
}

func (w *registerWorld) saveStep(t *testing.T, runID string, claim int64, name string) {
	t.Helper()
	answers, err := w.queries.SaveWorkflowSteps(context.Background(), []store.WorkflowSave{{
		RunID: runID, ProjectID: w.project, Attempt: 1, Claim: claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowStepWrite{{Key: domain.StepKey("", name, 0), Name: name, Type: "run", State: "completed", Attempt: 1}},
	}})
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answers[0].Verdict)
}

func (w *registerWorld) runVersion(t *testing.T, runID string) (code string) {
	t.Helper()
	require.NoError(t, w.pool.QueryRow(context.Background(),
		`SELECT v.code_version FROM runs r JOIN workflow_versions v ON v.id = r.version_id WHERE r.id = $1`, runID).Scan(&code))
	return code
}

func (w *registerWorld) engine(t *testing.T) *Engine {
	t.Helper()
	engine, err := NewEngine(w.queries, EngineConfig{
		RunTokenKey: "a key of the p530 version tests, long enough", Client: &http.Client{Transport: http.DefaultTransport},
	})
	require.NoError(t, err)
	return engine
}

func (w *registerWorld) callOf(t *testing.T, runID string) *store.WorkflowCallRun {
	t.Helper()
	run, err := w.queries.GetWorkflowCallRun(context.Background(), runID)
	require.NoError(t, err)
	return run
}

// sleepAndWake saves a, opens a sleep of a day and ends the call waiting, then wakes the run on the timer and claims
// it again. It returns the claim of the next call.
func (w *registerWorld) sleepAndWake(t *testing.T, runID string) int64 {
	t.Helper()
	ctx := context.Background()
	claim := w.holdRun(t, runID)
	w.saveStep(t, runID, claim, "a")
	answer, err := w.queries.OpenWorkflowWaits(ctx, store.WorkflowWaitOpening{
		RunID: runID, ProjectID: w.project, Attempt: 1, Claim: claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowWaitStep{{
			Key: domain.StepKey("", "pause", 0), Name: "pause", Type: string(domain.StepTypeSleep),
			Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitSleep, Sleep: 24 * time.Hour}},
		}},
	}, func(json.RawMessage, json.RawMessage) bool { return true })
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	_, err = w.queries.EndWorkflowCall(ctx, w.scope, store.WorkflowCallEnd{RunID: runID, Attempt: 1, Claim: claim},
		func(store.WorkflowCallState) store.WorkflowCallMove {
			return store.WorkflowCallMove{To: domain.RunStateWaiting}
		})
	require.NoError(t, err)

	_, err = w.pool.Exec(ctx, `
		WITH x AS (UPDATE workflow_run_waits SET due_at = now() - interval '1 second' WHERE run_id = $1 AND state = 'open' RETURNING id)
		UPDATE timers SET fire_at = now() - interval '1 second' WHERE kind = 'workflow_wait' AND subject_id IN (SELECT id::text FROM x)`, runID)
	require.NoError(t, err)
	timers := NewWaitTimers(w.queries, nil, nil)
	for {
		taken, err := timers.FireTaken(ctx, func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
			return q.TakeDueTimers(ctx, timers.TimerKinds(), 100)
		})
		require.NoError(t, err)
		if len(taken) == 0 {
			break
		}
	}
	var state string
	require.NoError(t, w.pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, runID).Scan(&state))
	require.Equal(t, "queued", state, "the timer woke the run")
	return w.holdRun(t, runID)
}

// WFL-042: a run waits on a sleep while a new version is deployed. It stays pinned to its version, and the call that
// follows the wake carries that code version, with the journal the run saved, not the code version now current.
func TestWFL042_ADeployWhileARunWaitsDoesNotMoveItAndItsNextCallCarriesItsVersion(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	w.register(t, registration("build-41"))
	run, fresh := w.trigger(t, &TriggerRequest{Slug: "order"})
	require.True(t, fresh)
	require.Equal(t, "build-41", run.CodeVersion)

	claim := w.holdRun(t, run.ID)
	w.saveStep(t, run.ID, claim, "a")
	answer, err := w.queries.OpenWorkflowWaits(context.Background(), store.WorkflowWaitOpening{
		RunID: run.ID, ProjectID: w.project, Attempt: 1, Claim: claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowWaitStep{{
			Key: domain.StepKey("", "pause", 0), Name: "pause", Type: string(domain.StepTypeSleep),
			Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitSleep, Sleep: 24 * time.Hour}},
		}},
	}, func(json.RawMessage, json.RawMessage) bool { return true })
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	_, err = w.queries.EndWorkflowCall(context.Background(), w.scope, store.WorkflowCallEnd{RunID: run.ID, Attempt: 1, Claim: claim},
		func(store.WorkflowCallState) store.WorkflowCallMove {
			return store.WorkflowCallMove{To: domain.RunStateWaiting}
		})
	require.NoError(t, err)

	w.register(t, registration("build-42"))
	assert.Equal(t, "build-41", w.runVersion(t, run.ID), "a deploy does not move a waiting run")
	require.Equal(t, 2, w.count(t, `SELECT count(*) FROM workflow_versions WHERE project_id = $1`, w.project))

	// The timer wakes the run, and the call that follows is made for the version it holds.
	_, err = w.pool.Exec(context.Background(), `
		WITH x AS (UPDATE workflow_run_waits SET due_at = now() - interval '1 second' WHERE run_id = $1 AND state = 'open' RETURNING id)
		UPDATE timers SET fire_at = now() - interval '1 second' WHERE kind = 'workflow_wait' AND subject_id IN (SELECT id::text FROM x)`, run.ID)
	require.NoError(t, err)
	timers := NewWaitTimers(w.queries, nil, nil)
	for {
		taken, err := timers.FireTaken(context.Background(), func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
			return q.TakeDueTimers(ctx, timers.TimerKinds(), 100)
		})
		require.NoError(t, err)
		if len(taken) == 0 {
			break
		}
	}
	w.holdRun(t, run.ID)
	callRun := w.callOf(t, run.ID)
	assert.Equal(t, "build-41", callRun.CodeVersion)
	body, err := w.engine(t).Body(context.Background(), w.scope, callRun, time.Second, time.Minute)
	require.NoError(t, err)
	var call CallBody
	require.NoError(t, json.Unmarshal(body, &call))
	assert.Equal(t, "build-41", call.CodeVersion, "the call names the pinned version, not build-42")
	assert.Equal(t, "order", call.Workflow)
	assert.Len(t, call.Journal, 2, "the journal holds the saved step and the finished sleep")
	assert.Equal(t, "build-41", w.runVersion(t, run.ID))
}

// WFL-043: the pinned version of a waiting run is gone (the host serves only the newest deploy) and the endpoint
// answers version_gone. The run moves to the newest registered version without spending an attempt, and its next
// call replays on the new code: code that still covers the saved steps (a patch) goes on, and a mismatch no patch
// covers ends the run dead_letter with the reason code_changed.
func TestWFL043_AVersionGoneRunContinuesOnTheNewCodeAndAMismatchEndsCodeChanged(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		outcome *Outcome
		to      domain.RunStateName
		reason  domain.FailureReason
	}{
		{
			name:    "WFL-043 new code that meets the saved steps goes on",
			outcome: &Outcome{Protocol: ProtocolVersion, Outcome: OutcomeCompleted, Met: new(2), Output: json.RawMessage(`{"ok":true}`)},
			to:      domain.RunStateCompleted,
		},
		{
			name:    "WFL-043 a mismatch no patch covers ends the run code_changed",
			outcome: &Outcome{Protocol: ProtocolVersion, Outcome: OutcomeCodeChanged},
			to:      domain.RunStateDeadLetter, reason: domain.FailureReasonCodeChanged,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := newRegisterWorld(t)
			w.register(t, registration("build-41"))
			run, _ := w.trigger(t, &TriggerRequest{Slug: "order"})
			claim := w.sleepAndWake(t, run.ID)
			w.register(t, registration("build-42"))
			require.Equal(t, "build-41", w.runVersion(t, run.ID))

			// The call of the old version reaches an endpoint that serves only build-42.
			engine := w.engine(t)
			gone, err := engine.End(context.Background(), w.scope, w.callOf(t, run.ID), CallEnd{Refusal: &Refusal{
				Protocol: ProtocolVersion, Refusal: RefusalVersionGone, CodeVersion: "build-42",
			}})
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateQueued, gone.To)
			assert.Nil(t, gone.DueAt, "the new version answers, so the run is due at once")
			assert.Equal(t, "build-42", w.runVersion(t, run.ID), "the run moved to the version that answers")
			var attempt int
			require.NoError(t, w.pool.QueryRow(context.Background(), `SELECT attempt FROM runs WHERE id = $1`, run.ID).Scan(&attempt))
			assert.Equal(t, 1, attempt, "version_gone spends no attempt")
			require.Greater(t, w.holdRun(t, run.ID), claim)

			callRun := w.callOf(t, run.ID)
			assert.Equal(t, "build-42", callRun.CodeVersion, "the next call is for the new code")
			move, err := engine.End(context.Background(), w.scope, callRun, CallEnd{Outcome: tc.outcome})
			require.NoError(t, err)
			assert.Equal(t, tc.to, move.To)
			assert.Equal(t, tc.reason, move.Reason)
			var state, reason string
			require.NoError(t, w.pool.QueryRow(context.Background(),
				`SELECT state, COALESCE(failure_reason, '') FROM runs WHERE id = $1`, run.ID).Scan(&state, &reason))
			assert.Equal(t, string(tc.to), state)
			assert.Equal(t, string(tc.reason), reason)
		})
	}
}
