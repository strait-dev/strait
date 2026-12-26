package workflows

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestVersionGoneDelay(t *testing.T) {
	t.Parallel()
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute}
	for i, delay := range want {
		assert.Equal(t, delay, VersionGoneDelay(i+1), "answer %d", i+1)
	}
	assert.Equal(t, time.Second, VersionGoneDelay(0))
	assert.Equal(t, time.Minute, VersionGoneDelay(1000))
}

func goneDecider(policy domain.VersionGonePolicy, end CallEnd) decider {
	retry, _ := parseRetryPolicy(nil)
	return decider{end: end, policy: retry, now: time.Unix(1_700_000_000, 0), random: 0.5, gone: policy}
}

func TestVersionGone(t *testing.T) {
	t.Parallel()
	ends := map[string]CallEnd{
		"refusal over HTTP":   {Refusal: &Refusal{Protocol: ProtocolVersion, Refusal: RefusalVersionGone, CodeVersion: "v2"}},
		"outcome of a worker": {Outcome: &Outcome{Protocol: ProtocolVersion, Outcome: OutcomeVersionGone, CodeVersion: "v2"}},
	}
	// The last empty call of the run: a failed call here would end it in the dead letter queue.
	last := store.WorkflowCallState{Held: true, State: domain.RunStateRunning, Attempt: 3, MaxAttempts: 3}

	for name, end := range ends {
		t.Run("WFL-043 "+name+": the run moves to the version that answers and is not a failed call", func(t *testing.T) {
			t.Parallel()
			move := goneDecider(domain.VersionGoneMoveOn, end).decide(last)
			assert.Equal(t, domain.RunStateQueued, move.To)
			assert.False(t, move.NextAttempt, "version_gone spends no attempt (rule 7)")
			assert.Empty(t, move.Reason)
			require.NotNil(t, move.VersionGone)
			assert.Equal(t, "v2", move.VersionGone.CodeVersion)
			assert.False(t, move.VersionGone.Hold)
			now := time.Unix(1_700_000_000, 0)
			assert.Equal(t, now.Add(time.Second), move.VersionGone.DueAt(1))
			assert.Equal(t, now.Add(time.Minute), move.VersionGone.DueAt(10))
		})

		t.Run("hold, "+name+": the run is paused and nothing ends it", func(t *testing.T) {
			t.Parallel()
			move := goneDecider(domain.VersionGoneHold, end).decide(last)
			assert.Equal(t, domain.RunStatePaused, move.To)
			assert.False(t, move.NextAttempt)
			assert.Nil(t, move.DueAt)
			require.NotNil(t, move.VersionGone)
			assert.True(t, move.VersionGone.Hold)
		})
	}

	t.Run("a pause asked for while the call ran wins over the next call", func(t *testing.T) {
		t.Parallel()
		state := last
		state.PauseRequested = true
		move := goneDecider(domain.VersionGoneMoveOn, ends["refusal over HTTP"]).decide(state)
		assert.Equal(t, domain.RunStatePaused, move.To)
		assert.Nil(t, move.DueAt)
	})

	t.Run("WFL-253 the policy the store read under the lock wins over the one the call read", func(t *testing.T) {
		t.Parallel()
		state := last
		state.VersionGone = domain.VersionGoneMoveOn
		move := goneDecider(domain.VersionGoneHold, ends["refusal over HTTP"]).decide(state)
		assert.Equal(t, domain.RunStateQueued, move.To, "a change to move_on while the call ran holds nothing")
		require.NotNil(t, move.VersionGone)
		assert.False(t, move.VersionGone.Hold)

		state.VersionGone = domain.VersionGoneHold
		move = goneDecider(domain.VersionGoneMoveOn, ends["outcome of a worker"]).decide(state)
		assert.Equal(t, domain.RunStatePaused, move.To, "a change back to hold holds the run")
		require.NotNil(t, move.VersionGone)
		assert.True(t, move.VersionGone.Hold)
	})

	t.Run("a call that no longer holds the run moves nothing", func(t *testing.T) {
		t.Parallel()
		state := last
		state.Held = false
		assert.Empty(t, goneDecider(domain.VersionGoneHold, ends["refusal over HTTP"]).decide(state).To)
	})
}

// journalReader is a CallStore that only reads a journal.
type journalReader struct {
	CallStore

	rows []store.JournalRow
}

func (j journalReader) ReadWorkflowJournal(context.Context, store.ProjectScope, string, uuid.UUID, int) (store.JournalPage, error) {
	return store.JournalPage{Rows: j.rows, Total: len(j.rows)}, nil
}

func TestCallCarriesPinnedVersion(t *testing.T) {
	t.Parallel()
	t.Run("WFL-042 a waiting run stays on its version, and its call names that version", func(t *testing.T) {
		t.Parallel()
		engine := &Engine{db: journalReader{}, now: time.Now, random: func() float64 { return 0.5 }}
		run := &store.WorkflowCallRun{
			RunID: uuid.Must(uuid.NewV7()).String(), ProjectID: uuid.NewString(), Workflow: "orders", CodeVersion: "build-41",
			Claim: 2, Attempt: 1, Mode: domain.ExecutionModeHTTP,
		}
		scope, err := store.NewProjectScope(run.ProjectID)
		require.NoError(t, err)
		body, err := engine.Body(context.Background(), scope, run, time.Second, time.Minute)
		require.NoError(t, err)
		var call CallBody
		require.NoError(t, json.Unmarshal(body, &call))
		assert.Equal(t, "build-41", call.CodeVersion, "a deploy of build-42 does not move the run")
		assert.Equal(t, "orders", call.Workflow)
	})
}

// WFL-001: every call carries an idempotency key of 1 to 128 characters (call.json), the same in each call of the run.
// A run triggered without a key gets its public id, and the header of the call copies the body.
func TestCallIdempotencyKey_WFL001(t *testing.T) {
	t.Parallel()
	engine := &Engine{db: journalReader{}, now: time.Now, random: func() float64 { return 0.5 }}
	body := func(t *testing.T, key string) (CallBody, *store.WorkflowCallRun) {
		t.Helper()
		run := &store.WorkflowCallRun{
			RunID: uuid.Must(uuid.NewV7()).String(), ProjectID: uuid.NewString(), Workflow: "orders", CodeVersion: "v1",
			Claim: 1, Attempt: 1, Mode: domain.ExecutionModeHTTP, IdempotencyKey: key,
		}
		scope, err := store.NewProjectScope(run.ProjectID)
		require.NoError(t, err)
		encoded, err := engine.Body(context.Background(), scope, run, time.Second, time.Minute)
		require.NoError(t, err)
		var call CallBody
		require.NoError(t, json.Unmarshal(encoded, &call))
		return call, run
	}
	t.Run("WFL-001 a run without a key is called with its public id", func(t *testing.T) {
		t.Parallel()
		call, run := body(t, "")
		public, err := publicRunID(run.RunID)
		require.NoError(t, err)
		assert.Equal(t, public, call.IdempotencyKey)
		assert.Equal(t, public, run.IdempotencyKey, "the header copies the key of the body")
		again, _ := body(t, "")
		assert.NotEqual(t, call.IdempotencyKey, again.IdempotencyKey, "each run has its own")
	})
	t.Run("WFL-001 a run with a key is called with it", func(t *testing.T) {
		t.Parallel()
		call, _ := body(t, "order-7")
		assert.Equal(t, "order-7", call.IdempotencyKey)
	})
}
