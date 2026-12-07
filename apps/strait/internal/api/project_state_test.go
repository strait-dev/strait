package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// projectStateStore answers every state lookup with one fixed result.
func projectStateStore(state store.ProjectState, err error) *APIStoreMock {
	return &APIStoreMock{
		GetProjectStateFunc: func(context.Context, store.ProjectScope) (store.ProjectState, error) {
			return state, err
		},
	}
}

func TestUnwritableProjectGate(t *testing.T) {
	t.Parallel()

	serve := func(t *testing.T, ms *APIStoreMock, method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(method, path, body, "proj-1"))
		return w
	}

	t.Run("PROJ-014 a suspended project refuses writes and new runs", func(t *testing.T) {
		t.Parallel()
		for _, write := range []struct{ method, path, body string }{
			{http.MethodPost, "/v1/jobs/", `{"name":"j"}`},
			{http.MethodPost, "/v1/jobs/job-1/trigger", `{}`},
			{http.MethodPost, "/v1/environments/", `{"name":"qa","slug":"qa"}`},
			{http.MethodPost, "/v1/secrets", `{"secret_key":"K","value":"v"}`},
			{http.MethodDelete, "/v1/environments/env-1", ""},
		} {
			ms := projectStateStore(store.ProjectState{Suspended: true}, nil)
			w := serve(t, ms, write.method, write.path, write.body)

			require.Equal(t, http.StatusForbidden, w.Code, "%s %s: %s", write.method, write.path, w.Body.String())
			assert.Contains(t, w.Body.String(), "project is suspended")
		}
	})

	t.Run("PROJ-014 a suspended project still reads, cancels, and revokes", func(t *testing.T) {
		t.Parallel()
		for _, allowed := range []struct{ method, path, body string }{
			{http.MethodGet, "/v1/jobs/", ""},
			{http.MethodGet, "/v1/environments/", ""},
			{http.MethodDelete, "/v1/runs/run-1", ""},
			{http.MethodDelete, "/v1/api-keys/key-1", ""},
			{http.MethodPost, "/v1/runs/bulk-cancel", `{"run_ids":["run-1"]}`},
		} {
			ms := projectStateStore(store.ProjectState{Suspended: true}, nil)
			w := serve(t, ms, allowed.method, allowed.path, allowed.body)

			assert.NotContains(t, w.Body.String(), "project is suspended", "%s %s", allowed.method, allowed.path)
			assert.Empty(t, ms.GetProjectStateCalls(), "%s %s must not depend on the project state", allowed.method, allowed.path)
		}
	})

	t.Run("a deleted project refuses writes as not found", func(t *testing.T) {
		t.Parallel()
		ms := projectStateStore(store.ProjectState{Deleted: true}, nil)

		w := serve(t, ms, http.MethodPost, "/v1/secrets", `{"secret_key":"K","value":"v"}`)

		assert.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
		assert.Empty(t, ms.CreateJobSecretCalls())
	})

	t.Run("SEC-043 a failed state lookup refuses the write without its detail", func(t *testing.T) {
		t.Parallel()
		ms := projectStateStore(store.ProjectState{}, errors.New("pgx: connection refused at /app/store.go:1"))

		w := serve(t, ms, http.MethodPost, "/v1/secrets", `{"secret_key":"K","value":"v"}`)

		require.Equal(t, http.StatusInternalServerError, w.Code)
		assert.NotContains(t, w.Body.String(), "pgx")
		assert.Empty(t, ms.CreateJobSecretCalls())
	})
}
