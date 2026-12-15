package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	straitcrypto "strait/internal/crypto"
	"strait/internal/workflows"
)

type fakeStepSaver struct {
	saved []workflows.Caller
}

func (f *fakeStepSaver) Save(_ context.Context, caller workflows.Caller, _ *workflows.SaveRequest) (*workflows.SaveReply, error) {
	f.saved = append(f.saved, caller)
	return &workflows.SaveReply{Saved: []workflows.SavedStep{{Fresh: true, State: workflows.StepCompleted}}}, nil
}

func (f *fakeStepSaver) ReadSteps(context.Context, workflows.Caller, string, *int) (*workflows.StepsPage, error) {
	return &workflows.StepsPage{Steps: []workflows.JournalStep{}}, nil
}

const (
	testWorkflowRun     = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	testWorkflowOther   = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a60"
	testWorkflowProject = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a61"
)

func newWorkflowStepServer(t *testing.T, saver WorkflowStepSaver) *Server {
	t.Helper()
	srv := NewServer(ServerDeps{
		Config:        &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:         &APIStoreMock{},
		Queue:         &mockQueue{},
		WorkflowSteps: saver,
	})
	closeOnCleanup(t, srv)
	return srv
}

func callToken(t *testing.T, runID string) string {
	t.Helper()
	now := time.Now()
	token, err := workflows.SignCallToken(testJWTSigningKey, workflows.CallToken{
		RunTokenClaims: straitcrypto.RunTokenClaims{RegisteredClaims: jwt.RegisteredClaims{Subject: runID}, Attempt: 1, Claim: 3},
		ProjectID:      testWorkflowProject, EnvironmentID: "env",
	}, now, now.Add(time.Minute))
	require.NoError(t, err)
	return token
}

func saveSteps(srv *Server, runID, token, protocol string) *httptest.ResponseRecorder {
	body := `{"met":0,"steps":[{"name":"charge","type":"run","state":"completed","result":{"id":1}}]}`
	req := httptest.NewRequest(http.MethodPost, "/sdk/v1/runs/"+runID+"/steps", strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if protocol != "" {
		req.Header.Set(headerStraitProtocol, protocol)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

// A save reaches the saver with the claim, project and environment of its token, and with nothing the body says
// about them.
func TestWorkflowSaveSteps_CallerFromToken_WFL011(t *testing.T) {
	t.Parallel()
	saver := &fakeStepSaver{}
	srv := newWorkflowStepServer(t, saver)

	rec := saveSteps(srv, testWorkflowRun, callToken(t, testWorkflowRun), "")

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, saver.saved, 1)
	assert.Equal(t, workflows.Caller{RunID: testWorkflowRun, ProjectID: testWorkflowProject, EnvironmentID: "env", Attempt: 1, Claim: 3}, saver.saved[0])
	assert.Equal(t, workflows.ProtocolVersion, rec.Header().Get(headerStraitProtocol))
}

// The token of one run cannot save into another, and a save without a call token is refused before the saver.
func TestWorkflowSaveSteps_TokenOfAnotherRun_WFL027(t *testing.T) {
	t.Parallel()
	saver := &fakeStepSaver{}
	srv := newWorkflowStepServer(t, saver)

	rec := saveSteps(srv, testWorkflowOther, callToken(t, testWorkflowRun), "")
	assert.Equal(t, http.StatusForbidden, rec.Code)

	rec = saveSteps(srv, testWorkflowRun, "", "")
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	// A job run token is not a call token: it carries no tenant.
	job, err := straitcrypto.SignRunToken(testJWTSigningKey, straitcrypto.RunTokenClaims{
		RegisteredClaims: jwt.RegisteredClaims{Subject: testWorkflowRun}, Attempt: 1, Claim: 3,
	}, time.Now().Add(time.Minute))
	require.NoError(t, err)
	rec = saveSteps(srv, testWorkflowRun, job, "")
	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Empty(t, saver.saved)
}

// Each request names its protocol version: the current one works, an older one is told to upgrade, and a newer one
// is told the server is older.
func TestWorkflowSaveSteps_ProtocolVersion_DISP150(t *testing.T) {
	t.Parallel()
	srv := newWorkflowStepServer(t, &fakeStepSaver{})
	token := callToken(t, testWorkflowRun)
	cases := map[string]struct {
		status int
		code   string
	}{
		"1.0": {status: http.StatusOK},
		"0.9": {status: http.StatusBadRequest, code: workflows.CodeUpgradeRequired},
		"1.1": {status: http.StatusBadRequest, code: workflows.CodeServerOlder},
		"2.0": {status: http.StatusBadRequest, code: workflows.CodeServerOlder},
		"x":   {status: http.StatusBadRequest, code: workflows.CodeBadRequest},
	}
	for version, want := range cases {
		rec := saveSteps(srv, testWorkflowRun, token, version)
		assert.Equal(t, want.status, rec.Code, version)
		if want.code != "" {
			assert.Contains(t, rec.Body.String(), `"`+want.code+`"`, version)
		}
	}
}

// Without a saver the routes say the service is not there rather than pass the save to the job routes.
func TestWorkflowSaveSteps_NoSaver(t *testing.T) {
	t.Parallel()
	srv := newWorkflowStepServer(t, nil)
	rec := saveSteps(srv, testWorkflowRun, callToken(t, testWorkflowRun), "")
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
}
