//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

func newSDKWaitEventTestServer(t *testing.T, s APIStore) *Server {
	t.Helper()
	cfg := &config.Config{
		JWTSigningKey:       testJWTSigningKey,
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
	}
	srv := NewServer(ServerDeps{
		Config: cfg,
		Store:  s,
		Queue:  &mockQueue{},
		PubSub: &mockPublisher{},
	})
	closeOnCleanup(t, srv)
	return srv
}

func makeSDKRunToken(t *testing.T, runID string) string {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, &runTokenClaims{
		Attempt:   1,
		Claim:     testTokenClaim,
		Issuer:    "strait:run-token",
		Subject:   runID,
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		IssuedAt:  jwt.NewNumericDate(time.Now()),
	})
	signed, err := token.SignedString([]byte(testJWTSigningKey))
	require.NoError(t, err)

	return signed
}

func TestHandleSDKWaitForEvent_Success(t *testing.T) {
	t.Parallel()

	var createdTrigger *domain.EventTrigger
	var statusFrom, statusTo domain.RunStateName

	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateRunning}, nil
		},
		UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, from, to domain.RunStateName, _ map[string]any) error {
			statusFrom = from
			statusTo = to
			return nil
		},
		CreateEventTriggerFunc: func(_ context.Context, trigger *domain.EventTrigger) error {
			createdTrigger = trigger
			return nil
		},
	}

	srv := newSDKWaitEventTestServer(t, ms)

	body := `{"event_key":"aml:app-123","timeout_secs":7200}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sdk/runs/run-1/wait-for-event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+makeSDKRunToken(t, "run-1"))

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.False(t, statusFrom !=
		domain.RunStateRunning ||
		statusTo !=
			domain.
				RunStateWaiting,
	)
	require.NotNil(t, createdTrigger)
	require.Equal(t, "aml:app-123",
		createdTrigger.
			EventKey)
	require.Equal(t, "job_run", createdTrigger.
		SourceType)
	require.Equal(t, "run-1", createdTrigger.
		JobRunID,
	)
	require.Equal(t, 7200, createdTrigger.
		TimeoutSecs,
	)

	var resp map[string]any
	require.NoError(t, json.NewDecoder(rr.Body).Decode(&resp))
	require.Equal(t, "waiting", resp["status"])
	require.Equal(t, "aml:app-123",
		resp["event_key"])
}

func TestHandleSDKWaitForEvent_RunNotExecuting(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, _ string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: "run-1", ProjectID: "proj-1", Status: domain.RunStateCompleted}, nil
		},
	}

	srv := newSDKWaitEventTestServer(t, ms)

	body := `{"event_key":"some-key"}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sdk/runs/run-1/wait-for-event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+makeSDKRunToken(t, "run-1"))

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusConflict,
		rr.Code,
	)
}

func TestHandleSDKWaitForEvent_MissingEventKey(t *testing.T) {
	t.Parallel()

	srv := newSDKWaitEventTestServer(t, &APIStoreMock{})

	body := `{}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sdk/runs/run-1/wait-for-event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+makeSDKRunToken(t, "run-1"))

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusUnprocessableEntity,

		rr.Code)
}

func TestHandleSDKWaitForEvent_DefaultTimeout(t *testing.T) {
	t.Parallel()

	var createdTrigger *domain.EventTrigger

	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateRunning}, nil
		},
		UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			return nil
		},
		CreateEventTriggerFunc: func(_ context.Context, trigger *domain.EventTrigger) error {
			createdTrigger = trigger
			return nil
		},
	}

	srv := newSDKWaitEventTestServer(t, ms)

	body := `{"event_key":"some-key"}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sdk/runs/run-1/wait-for-event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+makeSDKRunToken(t, "run-1"))

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK,
		rr.Code)
	require.Equal(t, domain.DefaultEventTimeoutSecs,

		createdTrigger.
			TimeoutSecs,
	)
}

func TestHandleSDKWaitForEvent_RejectsTimeoutAboveMaximum(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetRunFunc: func(context.Context, string) (*domain.JobRun, error) {
			require.Fail(t,

				"timeout must be rejected before loading run")
			return nil, nil
		},
		CreateEventTriggerFunc: func(context.Context, *domain.EventTrigger) error {
			require.Fail(t,

				"timeout above maximum must not create an event trigger")
			return nil
		},
	}
	srv := newSDKWaitEventTestServer(t, ms)

	body := `{"event_key":"some-key","timeout_secs":2592001}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sdk/runs/run-1/wait-for-event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+makeSDKRunToken(t, "run-1"))

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusBadRequest,
		rr.
			Code)
}

func TestHandleSDKWaitForEvent_RunNotFound(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, _ string) (*domain.JobRun, error) {
			return nil, nil
		},
	}

	srv := newSDKWaitEventTestServer(t, ms)

	body := `{"event_key":"some-key"}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/sdk/runs/run-1/wait-for-event", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+makeSDKRunToken(t, "run-1"))

	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	require.Equal(t, http.StatusNotFound,
		rr.Code,
	)
}
