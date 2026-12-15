package workflows

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
)

type fakeStepStore struct {
	saved []Caller
}

func (f *fakeStepStore) Save(_ context.Context, caller Caller, _ *SaveRequest) (*SaveReply, error) {
	f.saved = append(f.saved, caller)
	return &SaveReply{Saved: []SavedStep{{Fresh: true, State: StepCompleted}}}, nil
}

func (f *fakeStepStore) ReadSteps(context.Context, Caller, string, *int) (*StepsPage, error) {
	return &StepsPage{Steps: []JournalStep{}}, nil
}

const (
	httpRun     = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	httpOther   = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a60"
	httpProject = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61"
	httpKey     = "token-key"
)

func stepRouter(store StepStore) http.Handler {
	routes := NewStepRoutes(store, httpKey)
	r := chi.NewRouter()
	r.Post("/sdk/v1/runs/{runID}/steps", routes.Save)
	r.Get("/sdk/v1/runs/{runID}/steps", routes.Read)
	return r
}

func callTokenFor(t *testing.T, runID string) string {
	t.Helper()
	now := time.Now()
	token, err := SignCallToken(httpKey, CallToken{
		Subject: runID, Attempt: 1, Claim: 3,
		ProjectID: httpProject, EnvironmentID: "env",
	}, now, now.Add(time.Minute))
	require.NoError(t, err)
	return token
}

func postSave(t *testing.T, h http.Handler, runID, token, protocol string) *httptest.ResponseRecorder {
	t.Helper()
	body := `{"met":0,"steps":[{"name":"charge","type":"run","state":"completed","result":{"id":1}}]}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sdk/v1/runs/"+runID+"/steps", strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if protocol != "" {
		req.Header.Set(HeaderProtocol, protocol)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// A save reaches the store with the claim, project and environment of its token, and with nothing the body says
// about them.
func TestStepRoutes_CallerFromToken_WFL011(t *testing.T) {
	t.Parallel()
	store := &fakeStepStore{}
	rec := postSave(t, stepRouter(store), httpRun, callTokenFor(t, httpRun), "")

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, store.saved, 1)
	assert.Equal(t, Caller{RunID: httpRun, ProjectID: httpProject, EnvironmentID: "env", Attempt: 1, Claim: 3}, store.saved[0])
	assert.Equal(t, ProtocolVersion, rec.Header().Get(HeaderProtocol))
}

// The token of one run cannot save into another, a save without a call token is refused before the store, and a
// job run token, which names no tenant, is not a call token.
func TestStepRoutes_TokenOfAnotherRun_WFL027(t *testing.T) {
	t.Parallel()
	store := &fakeStepStore{}
	h := stepRouter(store)

	assert.Equal(t, http.StatusForbidden, postSave(t, h, httpOther, callTokenFor(t, httpRun), "").Code)
	assert.Equal(t, http.StatusUnauthorized, postSave(t, h, httpRun, "", "").Code)

	job, err := straitcrypto.SignRunToken(httpKey, straitcrypto.RunTokenClaims{Subject: httpRun, Attempt: 1, Claim: 3}, time.Now().Add(time.Minute))
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, postSave(t, h, httpRun, job, "").Code)
	assert.Empty(t, store.saved)
}

// Each request names its protocol version: the current one works, an older one is told to upgrade, and a newer one
// is told the server is older (DISP-150).
func TestStepRoutes_ProtocolVersion_DISP150(t *testing.T) {
	t.Parallel()
	h := stepRouter(&fakeStepStore{})
	token := callTokenFor(t, httpRun)
	cases := map[string]struct {
		status int
		code   string
	}{
		"1.0": {status: http.StatusOK},
		"0.9": {status: http.StatusBadRequest, code: CodeUpgradeRequired},
		"1.1": {status: http.StatusBadRequest, code: CodeServerOlder},
		"2.0": {status: http.StatusBadRequest, code: CodeServerOlder},
		"x":   {status: http.StatusBadRequest, code: CodeBadRequest},
	}
	for version, want := range cases {
		rec := postSave(t, h, httpRun, token, version)
		assert.Equal(t, want.status, rec.Code, version)
		if want.code != "" {
			assert.Contains(t, rec.Body.String(), `"`+want.code+`"`, version)
		}
	}
}
