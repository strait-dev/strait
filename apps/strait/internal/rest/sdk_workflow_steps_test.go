package rest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
)

type fakeStepRoutes struct {
	saved, read []string
}

func (f *fakeStepRoutes) Save(w http.ResponseWriter, r *http.Request) {
	f.saved = append(f.saved, chi.URLParam(r, pathParamRunID))
	w.WriteHeader(http.StatusOK)
}

func (f *fakeStepRoutes) Read(w http.ResponseWriter, r *http.Request) {
	f.read = append(f.read, chi.URLParam(r, pathParamRunID))
	w.WriteHeader(http.StatusOK)
}

func newWorkflowStepServer(t *testing.T) *Server {
	t.Helper()
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
	})
	closeOnCleanup(t, srv)
	return srv
}

const testWorkflowRun = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"

func stepRequest(t *testing.T, srv *Server, method string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, "/v2/sdk/runs/"+testWorkflowRun+"/steps", strings.NewReader(`{}`))
	// The SDK plane takes JSON only, as the workflow client sends it.
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

// The step routes reach the routes of the workflows module without the run token check of the job routes, which
// would read the run first; without those routes they say the service is not here.
func TestWorkflowStepRoutes_Mounted(t *testing.T) {
	t.Parallel()
	srv := newWorkflowStepServer(t)
	assert.Equal(t, http.StatusServiceUnavailable, stepRequest(t, srv, http.MethodPost).Code)
	assert.Equal(t, http.StatusServiceUnavailable, stepRequest(t, srv, http.MethodGet).Code)

	routes := &fakeStepRoutes{}
	srv.SetWorkflowStepRoutes(routes)
	require.Equal(t, http.StatusOK, stepRequest(t, srv, http.MethodPost).Code)
	require.Equal(t, http.StatusOK, stepRequest(t, srv, http.MethodGet).Code)
	assert.Equal(t, []string{testWorkflowRun}, routes.saved)
	assert.Equal(t, []string{testWorkflowRun}, routes.read)
}
