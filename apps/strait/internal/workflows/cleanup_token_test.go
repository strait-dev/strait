package workflows

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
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
func TestCallTokenCarriesTheCleanupFlag_WFL237(t *testing.T) {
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
func TestCheckCleanupSave_WFL237(t *testing.T) {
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
	require.NotNil(t, checkCleanupSave(stream, save("cleanup")), "a stream call of the run itself cannot save a cleanup")
	assert.Nil(t, checkCleanupSave(stream, save("run")))
	stream.Cleanup = true
	assert.Nil(t, checkCleanupSave(stream, save("cleanup")))
	require.NotNil(t, checkCleanupSave(stream, save("run")), "a stream call of a cleanup run saves only cleanups")
}

// cleanupKindStore is a save store that knows which runs are cleanup runs, and counts how often it was asked.
type cleanupKindStore struct {
	SaveStore

	cleanups map[string]bool
	reads    int
}

func (f *cleanupKindStore) IsWorkflowCleanupRun(_ context.Context, _ store.TenantScope, runID string) (bool, error) {
	f.reads++
	cleanup, ok := f.cleanups[runID]
	if !ok {
		return false, store.ErrRunNotFound
	}
	return cleanup, nil
}

// A save on a worker stream has no call token: it takes the cleanup flag of its run, read once for each run, so a
// cleanup run on a worker saves only its cleanups and a run of its own saves none (specs/workflowcleanup, NoNewStep).
func TestSaveStream_TakesTheCleanupFlagOfTheRun_WFL237(t *testing.T) {
	t.Parallel()
	const (
		cleanupRun = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a80"
		plainRun   = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a81"
		project    = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a82"
	)
	db := &cleanupKindStore{cleanups: map[string]bool{cleanupRun: true, plainRun: false}}
	saver := &Saver{db: db, cleanups: newRunFlagCache(8)}
	step := func(typ string) *SaveRequest {
		return &SaveRequest{Steps: []StepWrite{{Name: "s", Type: typ, State: StepCompleted}}}
	}
	caller := func(runID string) Caller {
		return Caller{RunID: runID, ProjectID: project, Claim: 1, WorkerID: "w", AssignmentID: "a"}
	}

	for range 2 {
		_, err := saver.saveStream(t.Context(), caller(cleanupRun), step("run"))
		var refusal *ProtocolError
		require.ErrorAs(t, err, &refusal)
		assert.Equal(t, "a cleanup call saves only steps of type cleanup", refusal.Message)
	}
	assert.Equal(t, 1, db.reads, "the flag of a run is read once")

	_, err := saver.saveStream(t.Context(), caller(plainRun), step("cleanup"))
	var refusal *ProtocolError
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, "only a cleanup call saves steps of type cleanup", refusal.Message)

	_, err = saver.saveStream(t.Context(), caller("0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a83"), step("run"))
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, CodeNotFound, refusal.Code)
}

// parentStepStore answers a read of the parent's journal with the caller and cursor it was asked for.
type parentStepStore struct {
	fakeStepStore

	callers []Caller
	afters  []string
}

func (f *parentStepStore) ReadParentSteps(_ context.Context, caller Caller, after string) (*StepsPage, error) {
	f.callers = append(f.callers, caller)
	f.afters = append(f.afters, after)
	if !caller.Cleanup {
		return nil, refuse(CodeForbidden, "of", "only a cleanup call reads the journal of its parent")
	}
	return &StepsPage{Steps: []JournalStep{{Name: "charge", Type: "run", State: StepCompleted}}}, nil
}

func cleanupTokenFor(t *testing.T, runID string, cleanup bool) string {
	t.Helper()
	now := time.Now()
	token, err := SignCallToken(httpKey, CallToken{
		Subject: runID, Attempt: 1, Claim: 3, ProjectID: httpProject, EnvironmentID: "env", Cleanup: cleanup,
	}, now, now.Add(time.Minute))
	require.NoError(t, err)
	return token
}

func getSteps(t *testing.T, h http.Handler, token, query string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/sdk/v1/runs/"+httpRun+"/steps?"+query, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// GET steps?of=parent pages through the parent's journal with the token of the cleanup call, and with no other
// token: a call of the run itself is refused, and so is a read of resolved waits in the parent.
func TestStepRoutes_ReadParentPages(t *testing.T) {
	t.Parallel()
	steps := &parentStepStore{}
	h := stepRouter(steps)

	rec := getSteps(t, h, cleanupTokenFor(t, httpRun, true), "of=parent&after=0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a80")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var page StepsPage
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &page))
	require.Len(t, page.Steps, 1)
	assert.Equal(t, "charge", page.Steps[0].Name)
	require.Len(t, steps.callers, 1)
	assert.True(t, steps.callers[0].Cleanup)
	assert.Equal(t, httpRun, steps.callers[0].RunID, "the parent is found from the run of the token")
	assert.Equal(t, "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a80", steps.afters[0])

	rec = getSteps(t, h, cleanupTokenFor(t, httpRun, false), "of=parent")
	assert.Equal(t, http.StatusForbidden, rec.Code, "the call of a run that is no cleanup run")

	rec = getSteps(t, h, cleanupTokenFor(t, httpRun, true), "of=parent&seen=1")
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	rec = getSteps(t, h, cleanupTokenFor(t, httpRun, true), "of=child")
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Len(t, steps.callers, 2, "a bad request reaches no store")

	// A store that cannot read a parent answers a server error, not the run's own journal.
	rec = getSteps(t, stepRouter(&fakeStepStore{}), cleanupTokenFor(t, httpRun, true), "of=parent")
	assert.Equal(t, http.StatusInternalServerError, rec.Code)
	body, err := io.ReadAll(rec.Body)
	require.NoError(t, err)
	assert.NotContains(t, string(body), "steps")
}
