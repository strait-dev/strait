package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// projectStateStore answers every state lookup with one fixed result.
func projectStateStore(state store.ProjectState, err error) *APIStoreMock {
	return &APIStoreMock{
		GetProjectStateFunc: func(context.Context, store.ProjectScope) (store.ProjectState, error) {
			return state, err
		},
	}
}

func TestNewRunsRefused(t *testing.T) {
	t.Parallel()

	failedRun := &domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateFailed}
	newStore := func(job domain.Job, state store.ProjectState) *APIStoreMock {
		ms := projectStateStore(state, nil)
		ms.GetRunFunc = func(context.Context, string) (*domain.JobRun, error) { return failedRun, nil }
		ms.GetJobFunc = func(context.Context, string) (*domain.Job, error) { return &job, nil }
		return ms
	}
	serve := func(t *testing.T, ms *APIStoreMock, r *http.Request) (*httptest.ResponseRecorder, int) {
		t.Helper()
		enqueued := 0
		q := &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error { enqueued++; return nil }}
		w := httptest.NewRecorder()
		newTestServer(t, ms, q, nil).ServeHTTP(w, r)
		return w, enqueued
	}
	archived := domain.Job{
		ID: "job-1", ProjectID: "proj-1", Enabled: true,
		Paused: true, PauseReason: domain.PauseReasonEnvironmentArchived,
	}

	t.Run("PROJ-037 a run of an archived environment is not replayed", func(t *testing.T) {
		t.Parallel()
		w, enqueued := serve(t, newStore(archived, store.ProjectState{}),
			authedProjectRequest(http.MethodPost, "/v1/runs/run-1/replay", "", "proj-1"))

		assert.Equal(t, http.StatusConflict, w.Code, w.Body.String())
		assert.Zero(t, enqueued)

		w, enqueued = serve(t, newStore(archived, store.ProjectState{}),
			authedProjectRequest(http.MethodPost, "/v1/runs/bulk-replay", `{"run_ids":["run-1"]}`, "proj-1"))

		assert.Contains(t, w.Body.String(), "environment is archived")
		assert.Zero(t, enqueued)
	})

	t.Run("PROJ-014 a caller bound to no project starts nothing in a suspended one", func(t *testing.T) {
		t.Parallel()
		job := domain.Job{ID: "job-1", ProjectID: "proj-1", Enabled: true}
		for _, r := range []*http.Request{
			authedRequest(http.MethodPost, "/v1/runs/run-1/replay", ""),
			authedRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk", `{"items":[{"payload":{}}]}`),
		} {
			w, enqueued := serve(t, newStore(job, store.ProjectState{Suspended: true}), r)

			assert.Contains(t, w.Body.String(), "project is suspended", "%s: %d", r.URL.Path, w.Code)
			assert.Zero(t, enqueued, r.URL.Path)
		}
	})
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
			// A stub that answers no run and no error makes the cancel handler panic.
			ms.GetRunFunc = func(context.Context, string) (*domain.JobRun, error) { return nil, store.ErrRunNotFound }
			// A lookup is a failure of this subtest, so the first one names its caller.
			var lookup atomic.Pointer[string]
			answer := ms.GetProjectStateFunc
			ms.GetProjectStateFunc = func(ctx context.Context, scope store.ProjectScope) (store.ProjectState, error) {
				stack := string(debug.Stack())
				lookup.CompareAndSwap(nil, &stack)
				return answer(ctx, scope)
			}
			w := serve(t, ms, allowed.method, allowed.path, allowed.body)

			assert.NotContains(t, w.Body.String(), "project is suspended", "%s %s", allowed.method, allowed.path)
			assert.Less(t, w.Code, http.StatusInternalServerError, "%s %s: %s", allowed.method, allowed.path, w.Body.String())
			caller := ""
			if stack := lookup.Load(); stack != nil {
				caller = *stack
			}
			assert.Empty(t, ms.GetProjectStateCalls(), "%s %s must not depend on the project state; first lookup from:\n%s", allowed.method, allowed.path, caller)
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
