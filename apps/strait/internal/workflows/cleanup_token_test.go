package workflows

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// cleanupCallStore is a call store whose run is the cleanup run of parentOfCleanup.
type cleanupCallStore struct {
	fakeCallStore
}

const parentOfCleanup = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a70"

func (f *cleanupCallStore) GetWorkflowCleanupParent(context.Context, store.TenantScope, string) (store.WorkflowCleanupParent, error) {
	return store.WorkflowCleanupParent{RunID: parentOfCleanup, IdempotencyKey: "ik"}, nil
}

// signedTokenOf runs one call of run and returns the token the call carried.
func signedTokenOf(t *testing.T, db CallStore, runID string, claim int64) *CallToken {
	t.Helper()
	var token string
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		token = r.Header.Get(HeaderRunToken)
		return answer(http.StatusOK, nil, `{"protocol":"1.0","outcome":"continue","met":0}`), nil
	})}
	engine, err := NewEngine(db, EngineConfig{RunTokenKey: "key", Client: client})
	require.NoError(t, err)
	_, err = engine.RunCall(t.Context(), runID, claim)
	require.NoError(t, err)
	parsed, err := ParseCallToken("key", token, time.Now)
	require.NoError(t, err)
	return parsed
}

// The token of a cleanup call says so, and the token of any other call does not: the flag is signed, so the client
// cannot drop it to save a step of the parent (specs/workflowcleanup, NoNewStep).
func TestCallTokenCarriesTheCleanupFlag(t *testing.T) {
	t.Parallel()
	const runID = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	run := store.WorkflowCallRun{
		RunID: runID, ProjectID: "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61", EnvironmentID: "env", Workflow: "checkout",
		CodeVersion: "v1", State: domain.RunStateRunning, Attempt: 1, MaxAttempts: 3, Claim: 4,
		Payload: json.RawMessage(`{}`), Mode: domain.ExecutionModeHTTP, EndpointID: "ep",
	}
	secrets := store.WorkflowSigningSecrets{URL: "https://example.com/api/strait", Current: straitcrypto.NewSecret([]byte("whsec_x"))}

	plain := signedTokenOf(t, &fakeCallStore{run: run, secrets: secrets}, runID, 4)
	assert.False(t, plain.Caller().Cleanup, "the call of a run that is no cleanup run")

	run.Cleanup = true
	cleanup := signedTokenOf(t, &cleanupCallStore{fakeCallStore{run: run, secrets: secrets}}, runID, 4)
	assert.True(t, cleanup.Caller().Cleanup, "the call of a cleanup run")
}

// A cleanup call saves its cleanups and nothing else, and only a cleanup call saves a cleanup over HTTP. A worker
// stream carries no flag, so its saves are left to the stream.
func TestCheckCleanupSave(t *testing.T) {
	t.Parallel()
	save := func(types ...string) *SaveRequest {
		req := &SaveRequest{}
		for i, typ := range types {
			req.Steps = append(req.Steps, StepWrite{Name: "s", Counter: i, Type: typ, State: StepCompleted})
		}
		return req
	}
	cleanupCall := Caller{RunID: "r", ProjectID: "p", Claim: 1, Cleanup: true}
	runCall := Caller{RunID: "r", ProjectID: "p", Claim: 1}
	stream := Caller{RunID: "r", ProjectID: "p", Claim: 1, WorkerID: "w", AssignmentID: "a"}

	assert.Nil(t, checkCleanupSave(cleanupCall, save("cleanup", "cleanup")))
	for _, typ := range []string{"run", "defer", "patched", "race", "sleep"} {
		refusal := checkCleanupSave(cleanupCall, save("cleanup", typ))
		require.NotNil(t, refusal, typ)
		assert.Equal(t, CodeBadRequest, refusal.Code, typ)
		assert.Equal(t, "steps[1].type", refusal.Field, typ)
	}
	assert.Nil(t, checkCleanupSave(runCall, save("run", "defer")))
	refusal := checkCleanupSave(runCall, save("cleanup"))
	require.NotNil(t, refusal, "a call of the run itself cannot save a cleanup")
	assert.Equal(t, CodeBadRequest, refusal.Code)
	assert.Nil(t, checkCleanupSave(stream, save("cleanup")))
	assert.Nil(t, checkCleanupSave(stream, save("run")))
}
