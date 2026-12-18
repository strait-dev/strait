//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// handleCreateLogDrain.

func TestHandleCreateLogDrain_Success_EVT183(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateLogDrainFunc: func(_ context.Context, drain *domain.LogDrain) error {
			drain.ID = "drain-1"
			drain.CreatedAt = time.Now()
			drain.UpdatedAt = time.Now()
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{
		"project_id": "proj-1",
		"name": "my-drain",
		"drain_type": "http",
		"endpoint_url": "https://example.com/logs",
		"auth_type": "bearer",
		"auth_config": {"token": "abc"},
		"level_filter": ["error","warn"]
	}`

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/log-drains", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)

	var resp domain.LogDrain
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Equal(t, "my-drain", resp.
		Name)
}

func TestHandleCreateLogDrain_InvalidBody_EVT184(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/log-drains", "not json"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleCreateLogDrain_MissingRequired(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	// Missing name, drain_type, endpoint_url, auth_type.
	body := `{"project_id": "proj-1"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/log-drains", body))
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
	require.Contains(
		t, w.Body.String(), "validation",
	)
}

// handleListLogDrains.

func TestHandleListLogDrains_Success(t *testing.T) {
	t.Parallel()
	now := time.Now()
	ms := &APIStoreMock{
		ListLogDrainsFunc: func(_ context.Context, projectID string) ([]domain.LogDrain, error) {
			return []domain.LogDrain{
				{ID: "drain-1", ProjectID: projectID, Name: "d1", DrainType: "http", Enabled: true, CreatedAt: now},
				{ID: "drain-2", ProjectID: projectID, Name: "d2", DrainType: "http", Enabled: false, CreatedAt: now},
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/log-drains", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp []domain.LogDrain
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Len(t,
		resp, 2)
}

// handleGetLogDrain.

func TestHandleGetLogDrain_Success(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetLogDrainFunc: func(_ context.Context, drainID, projectID string) (*domain.LogDrain, error) {
			return &domain.LogDrain{
				ID: drainID, ProjectID: projectID, Name: "my-drain",
				DrainType: "http", Enabled: true, CreatedAt: time.Now(),
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/log-drains/drain-1", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp domain.LogDrain
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Equal(t, "drain-1", resp.
		ID)
}

func TestHandleGetLogDrain_NotFound_EVT185(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetLogDrainFunc: func(_ context.Context, _, _ string) (*domain.LogDrain, error) {
			return nil, store.ErrLogDrainNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/log-drains/drain-999", "", "proj-1"))
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

// handleUpdateLogDrain.

func TestHandleUpdateLogDrain_Success(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		UpdateLogDrainFunc: func(_ context.Context, _, _ string, _ map[string]any) error {
			return nil
		},
		GetLogDrainFunc: func(_ context.Context, drainID, projectID string) (*domain.LogDrain, error) {
			return &domain.LogDrain{
				ID: drainID, ProjectID: projectID, Name: "updated-drain",
				DrainType: "http", Enabled: true, CreatedAt: time.Now(),
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"name": "updated-drain"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/log-drains/drain-1", body, "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp domain.LogDrain
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Equal(t, "updated-drain",
		resp.Name,
	)
}

func TestHandleUpdateLogDrain_EmptyPatch(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/log-drains/drain-1", `{}`, "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
	require.Contains(
		t, w.Body.String(), "no fields to update")
}

// handleDeleteLogDrain.

func TestHandleDeleteLogDrain_Success(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		DeleteLogDrainFunc: func(_ context.Context, _, _ string) error {
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodDelete, "/v1/log-drains/drain-1", "", "proj-1"))
	require.Equal(t, http.StatusNoContent,
		w.Code,
	)
}

func TestHandleDeleteLogDrain_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		DeleteLogDrainFunc: func(_ context.Context, _, _ string) error {
			return store.ErrLogDrainNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodDelete, "/v1/log-drains/drain-999", "", "proj-1"))
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

// Regression: auth_config secrets must never be returned in API responses.
// All four read paths (create, list, get, update) must redact values.

func TestHandleLogDrain_AuthConfigRedactedOnCreate(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateLogDrainFunc: func(_ context.Context, drain *domain.LogDrain) error {
			drain.ID = "drain-1"
			drain.CreatedAt = time.Now()
			drain.UpdatedAt = time.Now()
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	body := `{
		"project_id": "proj-1",
		"name": "my-drain",
		"drain_type": "http",
		"endpoint_url": "https://example.com/logs",
		"auth_type": "bearer",
		"auth_config": {"token": "super-secret-bearer-token"}
	}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/log-drains", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
	require.NotContains(t, w.Body.String(), "super-secret-bearer-token")

	var resp domain.LogDrain
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Equal(t, "***", resp.AuthConfig["token"])
}

func TestHandleLogDrain_AuthConfigRedactedOnGet(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetLogDrainFunc: func(_ context.Context, drainID, projectID string) (*domain.LogDrain, error) {
			return &domain.LogDrain{
				ID: drainID, ProjectID: projectID, Name: "my-drain",
				DrainType: "http", AuthType: "bearer",
				AuthConfig: map[string]string{"token": "stored-secret-from-db"},
				Enabled:    true, CreatedAt: time.Now(),
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/log-drains/drain-1", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.NotContains(t, w.Body.String(), "stored-secret-from-db")
}

func TestHandleLogDrain_AuthConfigRedactedOnList(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		ListLogDrainsFunc: func(_ context.Context, projectID string) ([]domain.LogDrain, error) {
			return []domain.LogDrain{{
				ID: "d1", ProjectID: projectID, Name: "d1",
				DrainType: "http", AuthType: "header",
				AuthConfig: map[string]string{"X-Api-Key": "list-leak-secret"},
				Enabled:    true,
			}}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/log-drains", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.NotContains(t, w.Body.String(), "list-leak-secret")
}

// handleBulkReplayRuns.

func TestHandleBulkReplayRuns_Success_RUNS183(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{
				ID: id, JobID: "job-1", ProjectID: "proj-1",
				Status: domain.RunStateFailed, Payload: json.RawMessage(`{}`),
				TriggeredBy: domain.TriggerManual, JobVersion: 1, JobVersionID: "jv-1",
			}, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID: id, ProjectID: "proj-1", Enabled: true, Version: 1, VersionID: "jv-1", TimeoutSecs: 30,
			}, nil
		},
	}
	mq := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			run.ID = "new-run-1"
			return nil
		},
	}
	srv := newTestServer(t, ms, mq, nil)

	body := `{"run_ids": ["run-1"]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/bulk-replay", body))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Equal(t, 1, int(mustBe[float64](t, resp["replayed"])))
}

func TestHandleBulkReplayRuns_NotReplayable(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{
				ID: id, JobID: "job-1", ProjectID: "proj-1",
				Status: domain.RunStateQueued,
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"run_ids": ["run-1"]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/bulk-replay", body))
	require.Equal(t, http.StatusOK,
		w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))

	results := mustBe[[]any](t, resp["results"])
	first := mustBe[map[string]any](t, results[0])
	require.Equal(t, "skipped", first["status"])
}

func TestHandleBulkReplayRuns_NilJobReturnsItemFailure_RUNS184(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{
				ID: id, JobID: "job-missing", ProjectID: "proj-1",
				Status: domain.RunStateFailed, Payload: json.RawMessage(`{}`),
			}, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			require.Equal(t, "job-missing", id)

			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{
		enqueueFn: func(_ context.Context, _ *domain.JobRun) error {
			require.Fail(t, "queue.Enqueue must not be called when replay job is nil")
			return nil
		},
	}, nil)

	body := `{"run_ids": ["run-1"]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/bulk-replay", body))
	require.Equal(t, http.StatusOK, w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Equal(t, 0, int(mustBe[float64](t, resp["replayed"])))

	results := mustBe[[]any](t, resp["results"])
	require.Len(t, results, 1)

	result := mustBe[map[string]any](t, results[0])
	require.Equal(t, "failed", result["status"])
	require.Equal(t, "job not found or disabled", result["error"])
}

func TestHandleBulkReplayRuns_EmptyRunIDs(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	body := `{"run_ids": []}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/bulk-replay", body))
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestLogDrainShape(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, drainType, authType, config string
		status                            int
	}{
		{"EVT-192 datadog with a key", "datadog", "token", `{"token":"dd-key"}`, http.StatusCreated},
		{"EVT-192 datadog with its own headers", "datadog", "header", `{"DD-API-KEY":"dd-key"}`, http.StatusCreated},
		{"EVT-193 splunk with a token", "splunk", "token", `{"token":"hec"}`, http.StatusCreated},
		{"EVT-192 datadog without a key", "datadog", "token", `{}`, http.StatusBadRequest},
		{"EVT-192 datadog with a blank key", "datadog", "token", `{"token":" "}`, http.StatusBadRequest},
		{"EVT-192 datadog with bearer", "datadog", "bearer", `{"token":"dd-key"}`, http.StatusBadRequest},
		{"EVT-193 splunk with no auth", "splunk", "none", `{}`, http.StatusBadRequest},
		{"EVT-193 splunk with headers and none named", "splunk", "header", `{}`, http.StatusBadRequest},
		{"EVT-184 http with a vendor's token", "http", "token", `{"token":"x"}`, http.StatusBadRequest},
		{"EVT-184 a type nobody writes", "syslog", "none", `{}`, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{CreateLogDrainFunc: func(context.Context, *domain.LogDrain) error { return nil }}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/log-drains", `{"project_id":"proj-1","name":"d","drain_type":"`+tc.drainType+
				`","endpoint_url":"https://example.com/logs","auth_type":"`+tc.authType+`","auth_config":`+tc.config+`}`))
			require.Equal(t, tc.status, w.Code, w.Body.String())
			if tc.status != http.StatusCreated {
				assert.Empty(t, ms.CreateLogDrainCalls())
				return
			}
			assert.Contains(t, w.Body.String(), `"state":"active"`)
			assert.NotContains(t, w.Body.String(), "dd-key")
		})
	}
}

func TestUpdateLogDrainShape(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body string
		status     int
		patch      map[string]any
	}{
		{
			"EVT-192 a type with its key", `{"drain_type":"datadog","auth_type":"token","auth_config":{"token":"k"}}`, http.StatusOK,
			map[string]any{"drain_type": "datadog", "auth_type": "token", "auth_config": []byte(`{"token":"k"}`)},
		},
		{
			"EVT-192 a type that reads the stored config", `{"drain_type":"splunk","auth_type":"token"}`, http.StatusOK,
			map[string]any{"drain_type": "splunk", "auth_type": "token"},
		},
		{"EVT-192 a type alone, with bearer stored", `{"drain_type":"datadog"}`, http.StatusBadRequest, nil},
		{"EVT-184 an unknown type", `{"drain_type":"syslog"}`, http.StatusBadRequest, nil},
		{"EVT-186 a protected header in a new config", `{"auth_type":"header","auth_config":{"Host":"x"}}`, http.StatusBadRequest, nil},
		{"EVT-197 a stopped drain turned on", `{"enabled":true}`, http.StatusOK, map[string]any{"enabled": true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var patched map[string]any
			ms := &APIStoreMock{
				GetLogDrainFunc: func(_ context.Context, drainID, projectID string) (*domain.LogDrain, error) {
					return &domain.LogDrain{
						ID: drainID, ProjectID: projectID, DrainType: "http", AuthType: "bearer",
						AuthConfig: map[string]string{"token": "stored"}, EndpointURL: "https://example.com",
					}, nil
				},
				UpdateLogDrainFunc: func(_ context.Context, _, _ string, patch map[string]any) error {
					patched = patch
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPatch, "/v1/log-drains/drain-1", tc.body, "proj-1"))
			require.Equal(t, tc.status, w.Code, w.Body.String())
			assert.Equal(t, tc.patch, patched)
		})
	}
}

// Regression contract: the stored credential of a drain is sent to another address only by a caller who may
// write secrets, or not at all because the update brings its own.
func TestMovingLogDrainKeepsItsCredential_EVT192(t *testing.T) {
	t.Parallel()
	const moved = `"endpoint_url":"https://other.example.com"`
	for _, tc := range []struct {
		name, body, scopes string
		stored             map[string]string
		status             int
	}{
		{"the address alone", `{` + moved + `}`, "jobs:write", map[string]string{"token": "stored"}, http.StatusForbidden},
		{"the auth turned off, which keeps the config", `{` + moved + `,"auth_type":"none"}`, "jobs:write", map[string]string{"token": "stored"}, http.StatusForbidden},
		{"with a new config", `{` + moved + `,"auth_config":{"token":"mine"}}`, "jobs:write", map[string]string{"token": "stored"}, http.StatusOK},
		{"with secrets:write", `{` + moved + `}`, "secrets:write", map[string]string{"token": "stored"}, http.StatusOK},
		{"the same address", `{"endpoint_url":"https://example.com"}`, "jobs:write", map[string]string{"token": "stored"}, http.StatusOK},
		{"a drain with no credential", `{` + moved + `}`, "jobs:write", nil, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			patched := false
			ms := &APIStoreMock{
				GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
					return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", Scopes: []string{"jobs:read", "jobs:write", tc.scopes}}, nil
				},
				TouchAPIKeyLastUsedFunc: func(context.Context, string) error { return nil },
				GetLogDrainFunc: func(_ context.Context, drainID, projectID string) (*domain.LogDrain, error) {
					return &domain.LogDrain{
						ID: drainID, ProjectID: projectID, DrainType: "http", AuthType: "bearer",
						AuthConfig: tc.stored, EndpointURL: "https://example.com",
					}, nil
				},
				UpdateLogDrainFunc: func(context.Context, string, string, map[string]any) error {
					patched = true
					return nil
				},
			}
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPatch, "/v1/log-drains/drain-1", strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Authorization", "Bearer strait_test_key")
			w := httptest.NewRecorder()
			newTestServer(t, ms, &mockQueue{}, nil).ServeHTTP(w, r)
			assert.Equal(t, tc.status, w.Code, w.Body.String())
			assert.Equal(t, tc.status == http.StatusOK, patched)
		})
	}
}

func TestLogDrainHealthIsShown_EVT197(t *testing.T) {
	t.Parallel()
	since := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	ms := &APIStoreMock{
		GetLogDrainFunc: func(_ context.Context, drainID, projectID string) (*domain.LogDrain, error) {
			drain := &domain.LogDrain{
				ID: drainID, ProjectID: projectID, DrainType: "splunk", AuthType: "token",
				AuthConfig: map[string]string{"token": "hec-secret"}, EndpointURL: "https://example.com", Enabled: true,
				LastError: "the endpoint answered 503", LastErrorAt: &since, FailingSince: &since,
			}
			drain.Settle(true)
			return drain, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/log-drains/drain-1", "", "proj-1"))
	require.Equal(t, http.StatusOK, w.Code)
	var got map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, "failing", got["state"])
	assert.Equal(t, "the endpoint answered 503", got["last_error"])
	assert.Equal(t, "2026-01-02T03:04:05Z", got["failing_since"])
	assert.Equal(t, "2026-01-09T03:04:05Z", got["stops_at"])
	assert.NotContains(t, got, "stopped_at")
	assert.NotContains(t, w.Body.String(), "hec-secret")
}
