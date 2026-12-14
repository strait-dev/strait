//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

func newEventTriggersTestServer(t *testing.T, s APIStore, wfCallback PipelineCallback) *Server {
	t.Helper()
	return newEventTriggersTestServerWithPubSub(t, s, wfCallback, &mockPublisher{})
}

func newEventTriggersTestServerWithPubSub(t *testing.T, s APIStore, wfCallback PipelineCallback, ps pubsub.Publisher) *Server {
	t.Helper()
	if ms, ok := s.(*APIStoreMock); ok {
		installEventTriggerProjectLookupFallback(ms)
	}
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
	}
	srv := NewServer(ServerDeps{
		Config:           cfg,
		Store:            s,
		Queue:            &mockQueue{},
		PubSub:           ps,
		PipelineCallback: wfCallback,
	})
	closeOnCleanup(t, srv)
	return srv
}

func installEventTriggerProjectLookupFallback(ms *APIStoreMock) {
	if ms.ListWaitsOfKeyScopedFunc == nil && ms.GetEventTriggerByEventKeyFunc != nil {
		ms.ListWaitsOfKeyScopedFunc = waitsOfKey(func(ctx context.Context, eventKey, projectID string) (*domain.EventTrigger, error) {
			trigger, err := ms.GetEventTriggerByEventKeyFunc(ctx, eventKey)
			if err != nil || trigger == nil {
				return trigger, err
			}
			if trigger.ProjectID != projectID {
				return nil, nil
			}
			return trigger, nil
		})
	}
}

func TestHandleGetEventTrigger_SuccessInternalSecret(t *testing.T) {
	t.Parallel()

	now := time.Now()
	getTrigger := func(_ context.Context, key string) (*domain.EventTrigger, error) {
		return &domain.EventTrigger{
			ID:          "evt-1",
			EventKey:    key,
			ProjectID:   "proj-1",
			SourceType:  "pipeline_step",
			Status:      domain.EventTriggerStatusWaiting,
			RequestedAt: now,
		}, nil
	}
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: getTrigger,
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(ctx context.Context, key, _ string) (*domain.EventTrigger, error) {
			return getTrigger(ctx, key)
		}),
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/aml-check:app-123", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)

	var trigger domain.EventTrigger
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&trigger))
	require.Equal(t, "aml-check:app-123",
		trigger.
			EventKey,
	)
}

func TestHandleGetEventTrigger_NotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return nil, nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/nonexistent", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusNotFound,
		rr.
			Code)
}

func TestHandleListEventTriggers_Success(t *testing.T) {
	t.Parallel()

	now := time.Now()
	ms := &APIStoreMock{
		ListEventTriggersByProjectFunc: func(_ context.Context, projectID, _, _, _, _ string, _ int, _ *domain.PageCursor) ([]domain.EventTrigger, error) {
			if projectID == "proj-1" {
				return []domain.EventTrigger{
					{ID: "evt-1", EventKey: "aml:app-1", ProjectID: "proj-1", Status: domain.EventTriggerStatusWaiting, RequestedAt: now},
					{ID: "evt-2", EventKey: "aml:app-2", ProjectID: "proj-1", Status: domain.EventTriggerStatusReceived, RequestedAt: now},
				}, nil
			}
			return nil, nil
		},
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", Scopes: []string{domain.ScopeAll}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error {
			return nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events", nil)
	req.Header.Set("Authorization", "Bearer strait_testapikey123")

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
}

func TestHandleListEventTriggers_EnvironmentScopedCallerPassesEnvironmentFilter(t *testing.T) {
	t.Parallel()

	var gotProjectID, gotEnvironmentID string
	ms := &APIStoreMock{
		ListEventTriggersByProjectFunc: func(_ context.Context, projectID, environmentID, _, _, _ string, _ int, _ *domain.PageCursor) ([]domain.EventTrigger, error) {
			gotProjectID = projectID
			gotEnvironmentID = environmentID
			return []domain.EventTrigger{}, nil
		},
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", EnvironmentID: "env-prod", Scopes: []string{domain.ScopeJobsRead}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
	}

	srv := newEventTriggersTestServer(t, ms, nil)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events", nil)
	req.Header.Set("Authorization", "Bearer strait_testapikey123")

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.Equal(t, "proj-1", gotProjectID)
	require.Equal(t, "env-prod", gotEnvironmentID)
}

func TestHandleCancelEventTrigger(t *testing.T) {
	t.Parallel()

	var canceledTriggerStatus string
	var failedStepRunID string
	var onStepFailedCalled bool

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, eventKey string) (*domain.EventTrigger, error) {
			if eventKey == "cancel-me" {
				return &domain.EventTrigger{
					ID:                "evt-cancel",
					EventKey:          "cancel-me",
					ProjectID:         "proj-1",
					SourceType:        domain.EventSourcePipelineStep,
					PipelineRunID:     "wfr-1",
					PipelineStepRunID: "wsr-1",
					Status:            domain.EventTriggerStatusWaiting,
					RequestedAt:       time.Now(),
				}, nil
			}
			return nil, nil
		},
		UpdateEventTriggerStatusFromScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, from string, status string, _ json.RawMessage, _ *time.Time, _ string) error {
			require.Equal(t, domain.EventTriggerStatusWaiting,

				from,
			)

			canceledTriggerStatus = status
			return nil
		},
		UpdateStepRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, id string, _ domain.StepRunStatus, _ map[string]any) error {
			failedStepRunID = id
			return nil
		},
	}

	wfCallback := &mockPipelineTrigger{
		onStepFailedFn: func(_ context.Context, _ string, _ string) {
			onStepFailedCalled = true
		},
	}
	srv := newEventTriggersTestServer(t, ms, wfCallback)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/v1/events/cancel-me", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.Equal(t, domain.EventTriggerStatusCanceled,

		canceledTriggerStatus,
	)
	require.Equal(t, "wsr-1", failedStepRunID)
	require.True(
		t, onStepFailedCalled,
	)
}

func TestHandleCancelEventTrigger_NotWaiting(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-done",
				EventKey:  "already-received",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusReceived,
			}, nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, &mockPipelineTrigger{})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/v1/events/already-received", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusConflict,
		rr.
			Code)
}

// SSE stream tests.

func TestHandleEventTriggerStream_TerminalState(t *testing.T) {
	t.Parallel()

	now := time.Now()
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, key string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:          "evt-terminal",
				EventKey:    key,
				ProjectID:   "proj-1",
				Status:      domain.EventTriggerStatusReceived,
				RequestedAt: now,
				ReceivedAt:  &now,
			}, nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/done-key/stream", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.Equal(t, "text/event-stream",
		rr.
			Header().Get("Content-Type"))

	body := rr.Body.String()
	require.Contains(
		t, body, "event: status")
	require.Contains(
		t, body, "evt-terminal")
}

func TestMarshalTriggerStatusChangePayload(t *testing.T) {
	t.Parallel()

	receivedAt := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	timestamp := receivedAt.Add(time.Second)
	payload, err := marshalTriggerStatusChangePayload(&domain.EventTrigger{
		ID:            "trigger-1",
		EventKey:      "order.shipped",
		Status:        domain.EventTriggerStatusReceived,
		ProjectID:     "proj-1",
		EnvironmentID: "env-1",
		SourceType:    "pipeline",
		ReceivedAt:    &receivedAt,
		Error:         "none",
	}, timestamp)
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, json.Unmarshal(payload, &got))
	require.Equal(t, "trigger-1", got["id"])
	require.Equal(t, "order.shipped", got["event_key"])
	require.Equal(t, string(domain.EventTriggerStatusReceived), got["status"])
	require.Equal(t, "proj-1", got["project_id"])
	require.Equal(t, "env-1", got["environment_id"])
	require.Equal(t, "pipeline", got["source_type"])
	require.Equal(t, "none", got["error"])
	require.Equal(t, receivedAt.Format(time.RFC3339), got["received_at"])
	require.Equal(t, timestamp.Format(time.RFC3339), got["timestamp"])
}

func TestMarshalTriggerStatusChangePayloadEscapesFields(t *testing.T) {
	t.Parallel()

	timestamp := time.Date(2026, 6, 7, 12, 0, 0, 123456789, time.FixedZone("offset", -3*60*60))
	payload, err := marshalTriggerStatusChangePayload(&domain.EventTrigger{
		ID:            "trigger-\"1",
		EventKey:      "order.\\\n<&>",
		Status:        domain.EventTriggerStatusTimedOut,
		ProjectID:     "proj-<&>",
		EnvironmentID: "env\n1",
		SourceType:    "pipeline",
		Error:         "boom <&>",
	}, timestamp)
	require.NoError(t, err)
	require.JSONEq(t, `{"id":"trigger-\"1","event_key":"order.\\\n<&>","status":"timed_out","project_id":"proj-<&>","environment_id":"env\n1","source_type":"pipeline","received_at":null,"error":"boom <&>","timestamp":"2026-06-07T12:00:00.123456789-03:00"}`, string(payload))
}

func BenchmarkMarshalTriggerStatusChangePayload(b *testing.B) {
	receivedAt := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	timestamp := receivedAt.Add(time.Second)
	trigger := &domain.EventTrigger{
		ID:            "trigger-1",
		EventKey:      "order.shipped",
		Status:        domain.EventTriggerStatusReceived,
		ProjectID:     "proj-1",
		EnvironmentID: "env-1",
		SourceType:    "pipeline",
		ReceivedAt:    &receivedAt,
		Error:         "none",
	}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		payload, err := marshalTriggerStatusChangePayload(trigger, timestamp)
		if err != nil {
			b.Fatal(err)
		}
		if len(payload) == 0 {
			b.Fatal("marshalTriggerStatusChangePayload() returned empty payload")
		}
	}
}

func BenchmarkEventTriggerChannel(b *testing.B) {
	triggerID := "evt_0123456789abcdef"

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		channel := eventTriggerChannel(triggerID)
		if channel == "" {
			b.Fatal("eventTriggerChannel() returned empty channel")
		}
	}
}

func TestHandleEventTriggerStream_NotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return nil, nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/nonexistent/stream", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusNotFound,
		rr.
			Code)
}

func TestHandleEventTriggerStream_ProjectMismatch(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-other",
				EventKey:  "other-key",
				ProjectID: "proj-other",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-mine", Scopes: []string{domain.ScopeAll}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error {
			return nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/other-key/stream", nil)
	req.Header.Set("Authorization", "Bearer strait_testapikey123")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusNotFound,
		rr.
			Code)
}

// Stats endpoint tests.

func TestHandleGetEventTriggerStats_RequiresProject(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/stats", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusBadRequest,

		rr.Code)
}

func TestHandleGetEventTriggerStats_Success(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-stats", Scopes: []string{domain.ScopeAll}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error {
			return nil
		},
		GetEventTriggerStatsFunc: func(_ context.Context, _, _ string) (*store.EventTriggerStats, error) {
			return &store.EventTriggerStats{TotalCount: 5}, nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/stats", nil)
	req.Header.Set("Authorization", "Bearer strait_testapikey123")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(rr.Body.
		Bytes(), &resp))

	if _, ok := resp["total_count"]; !ok {
		require.Fail(t,

			"expected total_count in response")
	}
}

func TestHandleGetEventTriggerStats_EnvironmentScopedCallerPassesEnvironmentFilter(t *testing.T) {
	t.Parallel()

	var gotProjectID, gotEnvironmentID string
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-stats", EnvironmentID: "env-prod", Scopes: []string{domain.ScopeJobsRead}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
		GetEventTriggerStatsFunc: func(_ context.Context, projectID, environmentID string) (*store.EventTriggerStats, error) {
			gotProjectID = projectID
			gotEnvironmentID = environmentID
			return &store.EventTriggerStats{TotalCount: 2}, nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/stats", nil)
	req.Header.Set("Authorization", "Bearer strait_testapikey123")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.Equal(t, "proj-stats",
		gotProjectID,
	)
	require.Equal(t, "env-prod", gotEnvironmentID)
}

// Get trigger project mismatch.

func TestHandleGetEventTrigger_ProjectMismatchWithAPIKey(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-1",
				EventKey:  "my-key",
				ProjectID: "proj-other",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-mine", Scopes: []string{domain.ScopeAll}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error {
			return nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/my-key", nil)
	req.Header.Set("Authorization", "Bearer strait_testapikey123")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusNotFound,
		rr.
			Code)
}

// List triggers tests.

func TestHandleListEventTriggers_WithFilters(t *testing.T) {
	t.Parallel()

	var calledStatus, calledWfRunID, calledSourceType string
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-list", Scopes: []string{domain.ScopeAll}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error {
			return nil
		},
		ListEventTriggersByProjectFunc: func(_ context.Context, _, _, status, wfRunID, sourceType string, _ int, _ *domain.PageCursor) ([]domain.EventTrigger, error) {
			calledStatus = status
			calledWfRunID = wfRunID
			calledSourceType = sourceType
			return []domain.EventTrigger{}, nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/?status=waiting&pipeline_run_id=wfr-1&source_type=pipeline_step", nil)
	req.Header.Set("Authorization", "Bearer strait_testapikey123")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.Equal(t, "waiting", calledStatus)
	require.Equal(t, "wfr-1", calledWfRunID)
	require.Equal(t, "pipeline_step",
		calledSourceType,
	)
}

// Cancel with job_run source.

func TestHandleCancelEventTrigger_JobRunSource(t *testing.T) {
	t.Parallel()

	var canceledRunStatus domain.RunStateName
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:          "evt-jr",
				EventKey:    "cancel-job",
				ProjectID:   "proj-1",
				SourceType:  domain.EventSourceJobRun,
				JobRunID:    "run-1",
				Status:      domain.EventTriggerStatusWaiting,
				RequestedAt: time.Now(),
			}, nil
		},
		UpdateEventTriggerStatusFromScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, from string, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
			require.Equal(t, domain.EventTriggerStatusWaiting,

				from,
			)

			return nil
		},
		UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _ domain.RunStateName, to domain.RunStateName, _ map[string]any) error {
			canceledRunStatus = to
			return nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/v1/events/cancel-job", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.Equal(t, domain.RunStateCanceled,

		canceledRunStatus,
	)
}

// Send event with pipeline step resume.

// Idempotent re-send with matching payload.

// Store error.

// SSE stream: full long-poll lifecycle with mock pubsub.
func TestEventTriggerStreamStatusCloses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status string
		want   bool
	}{
		{name: "empty status", status: "", want: false},
		{name: "waiting", status: domain.EventTriggerStatusWaiting, want: false},
		{name: "received", status: domain.EventTriggerStatusReceived, want: true},
		{name: "timed out", status: domain.EventTriggerStatusTimedOut, want: true},
		{name: "canceled", status: domain.EventTriggerStatusCanceled, want: true},
		{name: "unknown non-empty", status: "unknown", want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.want, eventTriggerStreamStatusCloses(tt.status))
		})
	}
}

func TestHandleEventTriggerStream_ReceivesMessage(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-stream",
				EventKey:  "stream-key",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
	}

	ch := make(chan []byte, 1)
	ctx, cancel := context.WithCancel(context.Background())
	sub := pubsub.NewSubscription(ch, cancel)

	pub := &mockPublisher{
		subscribeFn: func(_ context.Context, _ string) (*pubsub.Subscription, error) {
			return sub, nil
		},
	}

	srv := newEventTriggersTestServerWithPubSub(t, ms, nil, pub)

	// Send a terminal message on the channel so the stream reads it and exits.
	ch <- []byte(`{"id":"evt-stream","project_id":"proj-1","status":"received"}`)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/stream-key/stream", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	// Cancel request after we get the message to avoid hanging.
	reqCtx, reqCancel := context.WithTimeout(req.Context(), 2*time.Second)
	defer reqCancel()
	req = req.WithContext(reqCtx)

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)

	_ = ctx
	require.Equal(t, http.StatusOK,
		rr.Code)

	// keep cancel reference alive

	body := rr.Body.String()
	require.Contains(
		t, body, `"status":"received"`)
	require.Contains(
		t, body, "event: status")
}

func TestHandleEventTriggerStream_IgnoresGenericRequestTimeout(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-no-generic-timeout",
				EventKey:  "no-generic-timeout",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
	}
	installEventTriggerProjectLookupFallback(ms)

	ch := make(chan []byte, 1)
	_, cancel := context.WithCancel(context.Background())
	sub := pubsub.NewSubscription(ch, cancel)
	pub := &mockPublisher{
		subscribeFn: func(_ context.Context, _ string) (*pubsub.Subscription, error) {
			concWG := tasks.New(t)
			defer concWG.Wait()
			concWG.Go(func() {
				time.Sleep(50 * time.Millisecond)
				ch <- []byte(`{"id":"evt-no-generic-timeout","project_id":"proj-1","status":"received"}`)
			})
			return sub, nil
		},
	}

	cfg := &config.Config{
		InternalSecret:       "test-secret-value",
		MaxBulkTriggerItems:  500,
		JWTSigningKey:        testJWTSigningKey,
		RequestTimeout:       10 * time.Millisecond,
		SSEMaxConnDuration:   time.Second,
		SSEKeepaliveInterval: time.Second,
	}
	srv := NewServer(ServerDeps{
		Config: cfg,
		Store:  ms,
		Queue:  &mockQueue{},
		PubSub: pub,
	})
	closeOnCleanup(t, srv)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/no-generic-timeout/stream", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.Contains(
		t, rr.Body.
			String(), `"status":"received"`,
	)
}

func TestHandleEventTriggerStream_DropsForeignEnvironmentMessage(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:            "evt-env-stream",
				EventKey:      "env-stream-key",
				ProjectID:     "proj-1",
				EnvironmentID: "env-prod",
				Status:        domain.EventTriggerStatusWaiting,
			}, nil
		},
	}

	ch := make(chan []byte, 1)
	ch <- []byte(`{"id":"evt-env-stream","project_id":"proj-1","environment_id":"env-staging","status":"received"}`)
	close(ch)
	_, cancel := context.WithCancel(context.Background())
	sub := pubsub.NewSubscription(ch, cancel)

	pub := &mockPublisher{
		subscribeFn: func(_ context.Context, _ string) (*pubsub.Subscription, error) {
			return sub, nil
		},
	}

	srv := newEventTriggersTestServerWithPubSub(t, ms, nil, pub)

	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("eventKey", "env-stream-key")
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/env-stream-key/stream", nil)
	ctx := context.WithValue(req.Context(), chi.RouteCtxKey, rctx)
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")
	req = req.WithContext(ctx)

	rr := httptest.NewRecorder()
	srv.handleEventTriggerStream(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)

	body := rr.Body.String()
	require.False(t, strings.Contains(body,
		`"environment_id":"env-staging"`,
	) ||
		strings.Contains(body,
			`"status":"received"`,
		))
	require.False(t, !strings.Contains(body,
		`"environment_id":"env-prod"`,
	) ||
		!strings.Contains(body,
			`"status":"waiting"`,
		))
}

func TestHandleEventTriggerStream_ForwardsMatchingEnvironmentMessage_TRIG089(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:            "evt-env-stream-ok",
				EventKey:      "env-stream-ok-key",
				ProjectID:     "proj-1",
				EnvironmentID: "env-prod",
				Status:        domain.EventTriggerStatusWaiting,
			}, nil
		},
	}

	ch := make(chan []byte, 1)
	ch <- []byte(`{"id":"evt-env-stream-ok","project_id":"proj-1","environment_id":"env-prod","status":"received"}`)
	_, cancel := context.WithCancel(context.Background())
	sub := pubsub.NewSubscription(ch, cancel)

	pub := &mockPublisher{
		subscribeFn: func(_ context.Context, _ string) (*pubsub.Subscription, error) {
			return sub, nil
		},
	}

	srv := newEventTriggersTestServerWithPubSub(t, ms, nil, pub)

	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("eventKey", "env-stream-ok-key")
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/env-stream-ok-key/stream", nil)
	ctx := context.WithValue(req.Context(), chi.RouteCtxKey, rctx)
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")
	req = req.WithContext(ctx)

	rr := httptest.NewRecorder()
	srv.handleEventTriggerStream(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)

	body := rr.Body.String()
	require.False(t, !strings.Contains(body,
		`"id":"evt-env-stream-ok"`,
	) || !strings.Contains(body,
		`"environment_id":"env-prod"`,
	) ||
		!strings.Contains(body, `"status":"received"`))
}

// SSE stream: context cancellation closes cleanly.
func TestHandleEventTriggerStream_ContextCancel(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-cancel-stream",
				EventKey:  "cancel-stream-key",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
	}

	ch := make(chan []byte)
	_, cancel := context.WithCancel(context.Background())
	sub := pubsub.NewSubscription(ch, cancel)

	pub := &mockPublisher{
		subscribeFn: func(_ context.Context, _ string) (*pubsub.Subscription, error) {
			return sub, nil
		},
	}

	srv := newEventTriggersTestServerWithPubSub(t, ms, nil, pub)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/cancel-stream-key/stream", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	// Very short timeout to trigger context.Done branch.
	reqCtx, reqCancel := context.WithTimeout(req.Context(), 100*time.Millisecond)
	defer reqCancel()
	req = req.WithContext(reqCtx)

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.Contains(
		t, rr.Body.
			String(), "event: status")

	// Should contain the initial state message at minimum.
}

// SSE stream: closed channel exits cleanly.
func TestHandleEventTriggerStream_ClosedChannel(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-closed",
				EventKey:  "closed-key",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
	}

	ch := make(chan []byte)
	close(ch) // Closed immediately: the !ok branch.
	_, cancel := context.WithCancel(context.Background())
	sub := pubsub.NewSubscription(ch, cancel)

	pub := &mockPublisher{
		subscribeFn: func(_ context.Context, _ string) (*pubsub.Subscription, error) {
			return sub, nil
		},
	}

	srv := newEventTriggersTestServerWithPubSub(t, ms, nil, pub)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/closed-key/stream", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
}

// SSE stream: nil pubsub returns 503.
func TestHandleEventTriggerStream_NilPubsub(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-nopub",
				EventKey:  "nopub-key",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
	}

	srv := newEventTriggersTestServerWithPubSub(t, ms, nil, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/nopub-key/stream", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusServiceUnavailable,

		rr.Code,
	)
}

// SSE stream: subscribe error returns 500.
func TestHandleEventTriggerStream_SubscribeError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-suberr",
				EventKey:  "suberr-key",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
	}

	pub := &mockPublisher{
		subscribeFn: func(_ context.Context, _ string) (*pubsub.Subscription, error) {
			return nil, errors.New("redis down")
		},
	}

	srv := newEventTriggersTestServerWithPubSub(t, ms, nil, pub)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/suberr-key/stream", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusInternalServerError,

		rr.
			Code)
}

// SSE stream: store error on get trigger.
func TestHandleEventTriggerStream_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return nil, errors.New("db down")
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/bad-key/stream", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusInternalServerError,

		rr.
			Code)
}

// Stats: store error returns 500.
func TestHandleGetEventTriggerStats_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-err", Scopes: []string{domain.ScopeAll}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
		GetEventTriggerStatsFunc: func(_ context.Context, _, _ string) (*store.EventTriggerStats, error) {
			return nil, errors.New("db down")
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/stats", nil)
	req.Header.Set("Authorization", "Bearer strait_testapikey123")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusInternalServerError,

		rr.
			Code)
}

// Cancel: not found returns 404.
func TestHandleCancelEventTrigger_NotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return nil, nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/v1/events/ghost-key", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusNotFound,
		rr.
			Code)
}

// Cancel: project forbidden.
func TestHandleCancelEventTrigger_ProjectForbidden(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-proj",
				EventKey:  "proj-key",
				ProjectID: "proj-other",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-mine", Scopes: []string{domain.ScopeAll}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/v1/events/proj-key", nil)
	req.Header.Set("Authorization", "Bearer strait_testapikey123")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusNotFound,
		rr.
			Code)

	// Returns 404 (not 403) to avoid leaking resource existence to other projects.
}

// Cancel: store error on status update returns 500.
func TestHandleCancelEventTrigger_UpdateStatusError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-upderr",
				EventKey:  "upderr-key",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
		UpdateEventTriggerStatusFromScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _ string, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
			return errors.New("update failed")
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/v1/events/upderr-key", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusInternalServerError,

		rr.
			Code)
}

func TestHandleCancelEventTrigger_UpdateStatusConflictReturns409(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-cancel-conflict",
				EventKey:  "cancel-race",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusWaiting,
			}, nil
		},
		UpdateEventTriggerStatusFromScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, from string, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
			require.Equal(t, domain.EventTriggerStatusWaiting,

				from,
			)

			return store.ErrEventTriggerConflict
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/v1/events/cancel-race", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusConflict,
		rr.
			Code)
}

// Get trigger: store error returns 500.
func TestHandleGetEventTrigger_StoreError(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return nil, errors.New("db down")
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/bad-key", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusInternalServerError,

		rr.
			Code)
}

// Get trigger: success verifies response body structure.
func TestHandleGetEventTrigger_ResponseBody(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:          "evt-ok",
				EventKey:    "ok-key",
				ProjectID:   "proj-1",
				SourceType:  domain.EventSourcePipelineStep,
				Status:      domain.EventTriggerStatusWaiting,
				RequestedAt: time.Now(),
			}, nil
		},
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/ok-key", nil)
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	req.Header.Set("X-Project-Id", "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(rr.Body.
		Bytes(), &resp))
	require.Equal(t, "ok-key", resp["event_key"])
	require.Equal(t, domain.EventSourcePipelineStep,

		resp["source_type"])
}

// publishTriggerStatusChange: nil pubsub is a no-op.
func TestPublishTriggerStatusChange_NilPubsub(t *testing.T) {
	t.Parallel()

	srv := newEventTriggersTestServerWithPubSub(t, &APIStoreMock{}, nil, nil)
	// Should not panic.
	srv.publishTriggerStatusChange(context.Background(), &domain.EventTrigger{
		ID:       "evt-1",
		EventKey: "key-1",
		Status:   domain.EventTriggerStatusReceived,
	})
}

// publishTriggerStatusChange: publish error logs but doesn't panic.
func TestPublishTriggerStatusChange_PublishError(t *testing.T) {
	t.Parallel()

	pub := &mockPublisher{
		publishFn: func(_ context.Context, _ string, _ []byte) error {
			return errors.New("redis down")
		},
	}

	srv := newEventTriggersTestServerWithPubSub(t, &APIStoreMock{}, nil, pub)
	// Should not panic.
	srv.publishTriggerStatusChange(context.Background(), &domain.EventTrigger{
		ID:       "evt-1",
		EventKey: "key-1",
		Status:   domain.EventTriggerStatusReceived,
	})
}

func TestValidateEventKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		key     string
		wantErr bool
	}{
		{"valid simple", "aml:user-123", false},
		{"valid with dots", "app.check.v2:order-456", false},
		{"valid 512 chars", string(make([]byte, 512)), true}, // all null bytes → control char
		{"empty", "", true},
		{"too long", string(make([]byte, 513)), true},
		{"null byte", "key\x00bad", true},
		{"newline", "key\nbad", true},
		{"tab", "key\tbad", true},
		{"carriage return", "key\rbad", true},
		{"valid unicode", "clé:événement-42", false},
		{"valid 512 exactly", func() string {
			b := make([]byte, 512)
			for i := range b {
				b[i] = 'a'
			}
			return string(b)
		}(), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := validateEventKey(tt.key)
			require.False(t, tt.wantErr &&
				result ==
					"")
			require.False(t, !tt.wantErr &&
				result !=
					"")
		})
	}
}

// SSE stream: raw API keys in query params are rejected to avoid credential
// leakage through browser history, logs, and referrers.
func TestHandleEventTriggerStream_RawQueryParamAuthRejected(t *testing.T) {
	t.Parallel()

	keyLookupCalled := false
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: func(_ context.Context, _ string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID:        "evt-qp",
				EventKey:  "qp-key",
				ProjectID: "proj-1",
				Status:    domain.EventTriggerStatusReceived, // terminal: immediate SSE response
			}, nil
		},
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			keyLookupCalled = true
			return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", Scopes: []string{domain.ScopeAll}}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
	}

	srv := newEventTriggersTestServer(t, ms, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/qp-key/stream?token=strait_testapikey123", nil)
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusUnauthorized,

		rr.Code)
	require.False(t, keyLookupCalled)
}

func TestHandlePurgeEventTriggers(t *testing.T) {
	t.Parallel()

	t.Run("invalid request body", func(t *testing.T) {
		t.Parallel()
		srv := newEventTriggersTestServer(t, &APIStoreMock{}, nil)
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/purge", strings.NewReader("{"))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", "proj-1")
		req.Header.Set("Content-Type", "application/json")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("older_than_days must be >= 1", func(t *testing.T) {
		t.Parallel()
		srv := newEventTriggersTestServer(t, &APIStoreMock{}, nil)
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/purge", strings.NewReader(`{"older_than_days":0}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", "proj-1")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("older_than_days overflow rejected", func(t *testing.T) {
		t.Parallel()
		srv := newEventTriggersTestServer(t, &APIStoreMock{}, nil)
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/purge", strings.NewReader(`{"older_than_days":36501}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", "proj-1")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest,

			w.Code)
	})

	t.Run("dry run success", func(t *testing.T) {
		t.Parallel()
		countCalled := false
		deleteCalled := false
		ms := &APIStoreMock{
			CountEventTriggersFinishedBeforeForProjectFunc: func(_ context.Context, scope store.TenantScope, _ time.Time) (int64, error) {
				countCalled = true
				require.Equal(t, "proj-1", scope.ProjectID())
				require.IsType(t, store.ProjectScope{}, scope)

				return 7, nil
			},
			DeleteEventTriggersFinishedBeforeForProjectFunc: func(_ context.Context, _ store.TenantScope, _ time.Time, _ int) (int64, error) {
				deleteCalled = true
				return 0, nil
			},
		}
		srv := newEventTriggersTestServer(t, ms, nil)
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/purge", strings.NewReader(`{"older_than_days":30,"dry_run":true}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", "proj-1")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK,
			w.Code)
		require.True(
			t, countCalled)
		require.False(t, deleteCalled)

		var resp map[string]any
		require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
		require.Equal(t, true, resp["dry_run"])
		require.InDelta(t, float64(7), resp["would_delete"], 1e-9)
	})

	t.Run("dry run count error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			CountEventTriggersFinishedBeforeForProjectFunc: func(_ context.Context, _ store.TenantScope, _ time.Time) (int64, error) {
				return 0, errors.New("count failed")
			},
		}
		srv := newEventTriggersTestServer(t, ms, nil)
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/purge", strings.NewReader(`{"older_than_days":30,"dry_run":true}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", "proj-1")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusInternalServerError,

			w.Code,
		)
	})

	t.Run("delete success", func(t *testing.T) {
		t.Parallel()
		deleteCalled := false
		ms := &APIStoreMock{
			DeleteEventTriggersFinishedBeforeForProjectFunc: func(_ context.Context, scope store.TenantScope, _ time.Time, limit int) (int64, error) {
				deleteCalled = true
				require.Equal(t, "proj-1", scope.ProjectID())
				require.IsType(t, store.ProjectScope{}, scope)
				require.Equal(t, 10000, limit)

				return 11, nil
			},
		}
		srv := newEventTriggersTestServer(t, ms, nil)
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/purge", strings.NewReader(`{"older_than_days":30}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", "proj-1")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK,
			w.Code)
		require.True(
			t, deleteCalled)

		var resp map[string]any
		require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
		require.InDelta(t, float64(11),
			resp["deleted"], 1e-9)
	})

	t.Run("delete error", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			DeleteEventTriggersFinishedBeforeForProjectFunc: func(_ context.Context, _ store.TenantScope, _ time.Time, _ int) (int64, error) {
				return 0, errors.New("delete failed")
			},
		}
		srv := newEventTriggersTestServer(t, ms, nil)
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/purge", strings.NewReader(`{"older_than_days":30}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", "proj-1")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusInternalServerError,

			w.Code,
		)
	})

	t.Run("environment scoped dry run passes environment to store", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
				return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", EnvironmentID: "env-prod", Scopes: []string{domain.ScopeJobsWrite}}, nil
			},
			TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
			CountEventTriggersFinishedBeforeForProjectFunc: func(_ context.Context, scope store.TenantScope, _ time.Time) (int64, error) {
				require.Equal(t, "proj-1", scope.ProjectID())
				bound, ok := scope.(store.Scope)
				require.True(t, ok)
				require.Equal(t, "env-prod", bound.EnvironmentID())

				return 3, nil
			},
		}
		srv := newEventTriggersTestServer(t, ms, nil)
		w := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/events/purge", strings.NewReader(`{"older_than_days":30,"dry_run":true}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer strait_testapikey123")
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK,
			w.Code)
	})
}
