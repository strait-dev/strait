package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func triggerWithBody(t *testing.T, body string) *domain.JobRun {
	t.Helper()
	var (
		mu       sync.Mutex
		enqueued *domain.JobRun
	)
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID: id, ProjectID: "proj-1", Name: "Test", Slug: "test",
				EndpointURL: "https://example.com/callback", Enabled: true, TimeoutSecs: 300, MaxAttempts: 3,
			}, nil
		},
	}
	ms.AreJobDependenciesSatisfiedFunc = func(_ context.Context, _ *domain.JobRun) (bool, error) { return true, nil }
	srv := newTestServer(t, ms, &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		mu.Lock()
		defer mu.Unlock()
		enqueued = run
		return nil
	}}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/job-123/trigger", body))
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())

	mu.Lock()
	defer mu.Unlock()
	require.NotNil(t, enqueued)
	return enqueued
}

func TestDBG001_TriggerWithDebugModeRecordsItOnTheRun(t *testing.T) {
	t.Parallel()

	t.Run("DBG-001 debug_mode true on the trigger request is stored on the run", func(t *testing.T) {
		t.Parallel()
		run := triggerWithBody(t, `{"payload":{"order_id":"ord_123"},"debug_mode":true}`)
		assert.True(t, run.DebugMode)
	})

	t.Run("DBG-001 a trigger without debug_mode starts the run with debug off", func(t *testing.T) {
		t.Parallel()
		run := triggerWithBody(t, `{"payload":{"order_id":"ord_123"}}`)
		assert.False(t, run.DebugMode)
	})
}

func TestDBG008_DebugModeChangeIsAudited(t *testing.T) {
	t.Parallel()

	for _, enabled := range []bool{true, false} {
		name := "DBG-008 turning debug mode off writes an audit entry"
		body := `{"debug_mode": false}`
		if enabled {
			name = "DBG-008 turning debug mode on writes an audit entry"
			body = `{"debug_mode": true}`
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var (
				mu     sync.Mutex
				events []*domain.AuditEvent
			)
			ms := &APIStoreMock{
				GetRunFunc:             runInOneProject,
				UpdateRunDebugModeFunc: func(context.Context, store.TenantScope, string, bool) error { return nil },
				AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, ev *domain.AuditEvent) error {
					mu.Lock()
					defer mu.Unlock()
					events = append(events, ev)
					return nil
				}),
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)

			req := authedProjectRequest(http.MethodPatch, "/v2/runs/run-77", body, "proj-1")
			req.Header.Set("X-Actor-Id", "user-42")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			mu.Lock()
			defer mu.Unlock()
			require.Len(t, events, 1)
			ev := events[0]
			assert.Equal(t, domain.AuditActionRunDebugModeSet, ev.Action)
			assert.Equal(t, "run", ev.ResourceType)
			assert.Equal(t, "run-77", ev.ResourceID, "the entry names the run")
			assert.Equal(t, "user-42", ev.ActorID, "the entry names the actor")
			assert.Equal(t, "user", ev.ActorType)

			var details map[string]any
			require.NoError(t, json.Unmarshal(ev.Details, &details))
			assert.Equal(t, enabled, details["enabled"])
		})
	}

	t.Run("DBG-008 a missing run writes no audit entry", func(t *testing.T) {
		t.Parallel()
		audited := false
		ms := &APIStoreMock{
			GetRunFunc:             runInOneProject,
			UpdateRunDebugModeFunc: func(context.Context, store.TenantScope, string, bool) error { return store.ErrRunNotFound },
			AppendAuditEventsFunc: perAuditEvent(func(context.Context, *domain.AuditEvent) error {
				audited = true
				return nil
			}),
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/runs/missing/debug", `{"debug_mode": true}`, "proj-1"))
		require.Equal(t, http.StatusNotFound, w.Code)
		assert.False(t, audited)
	})
}
