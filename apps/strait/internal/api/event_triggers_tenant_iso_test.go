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

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

func waitingTrigger(projectID, envID string) *domain.EventTrigger {
	return &domain.EventTrigger{
		ID:            "evt-1",
		EventKey:      "user.signup",
		ProjectID:     projectID,
		EnvironmentID: envID,
		SourceType:    domain.EventSourceJobRun,
		Status:        domain.EventTriggerStatusWaiting,
		RequestedAt:   time.Now(),
	}
}

func eventTriggerAPIKeyCtx(scopes ...string) context.Context {
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:test")
	ctx = context.WithValue(ctx, ctxScopesKey, scopes)
	return ctx
}

// failIfUnscopedLookupUsed guards the regression contract that a handler with a
// project context resolves event triggers via the project-scoped query, never
// the unscoped GetEventTriggerByEventKey (which can return another tenant's row
// when keys collide per migration 000284).
func failIfUnscopedLookupUsed(t *testing.T) func(context.Context, string) (*domain.EventTrigger, error) {
	t.Helper()
	return func(_ context.Context, _ string) (*domain.EventTrigger, error) {
		require.Fail(t,

			"project-scoped caller must not use the unscoped GetEventTriggerByEventKey")
		return nil, nil
	}
}

func TestTenantIso_EventTrigger_Get_EmptyProjectCtx_Rejected(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	_, err := srv.handleGetEventTrigger(context.Background(), &GetEventTriggerInput{EventKey: "user.signup"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusBadRequest))
}

func TestTenantIso_EventTrigger_Get_RejectsCrossProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: failIfUnscopedLookupUsed(t),
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(_ context.Context, _, _ string) (*domain.EventTrigger, error) {
			return nil, nil
		}),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	_, err := srv.handleGetEventTrigger(ctx, &GetEventTriggerInput{EventKey: "user.signup"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusNotFound))
}

func TestTenantIso_EventTrigger_Get_RejectsCrossEnv(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: failIfUnscopedLookupUsed(t),
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(_ context.Context, _, _ string) (*domain.EventTrigger, error) {
			return waitingTrigger("proj-aaa", "env-staging"), nil
		}),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")
	_, err := srv.handleGetEventTrigger(ctx, &GetEventTriggerInput{EventKey: "user.signup"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusNotFound))
}

func TestTenantIso_EventTrigger_Cancel_EmptyProjectCtx_Rejected(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	_, err := srv.handleCancelEventTrigger(context.Background(), &CancelEventTriggerInput{EventKey: "user.signup"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusBadRequest))
}

func TestTenantIso_EventTrigger_Cancel_RejectsCrossProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: failIfUnscopedLookupUsed(t),
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(_ context.Context, _, _ string) (*domain.EventTrigger, error) {
			return nil, nil
		}),
		UpdateEventTriggerStatusFromScopedFunc: func(_ context.Context, _ store.TenantScope, _, _, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
			require.Fail(t,

				"UpdateEventTriggerStatus must not be called for cross-project cancel")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	_, err := srv.handleCancelEventTrigger(ctx, &CancelEventTriggerInput{EventKey: "user.signup"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusNotFound))
}

func TestTenantIso_EventTrigger_Cancel_RejectsCrossEnv(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: failIfUnscopedLookupUsed(t),
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(_ context.Context, _, _ string) (*domain.EventTrigger, error) {
			return waitingTrigger("proj-aaa", "env-staging"), nil
		}),
		UpdateEventTriggerStatusFromScopedFunc: func(_ context.Context, _ store.TenantScope, _, _, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
			require.Fail(t,

				"UpdateEventTriggerStatus must not be called for cross-env cancel")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")
	_, err := srv.handleCancelEventTrigger(ctx, &CancelEventTriggerInput{EventKey: "user.signup"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusNotFound))
}

func TestTenantIso_EventTrigger_Cancel_PipelineStepRequiresPipelineWrite(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: failIfUnscopedLookupUsed(t),
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(_ context.Context, _, _ string) (*domain.EventTrigger, error) {
			trigger := waitingTrigger("proj-aaa", "")
			trigger.SourceType = domain.EventSourcePipelineStep
			trigger.PipelineRunID = "wfr-1"
			trigger.PipelineStepRunID = "wsr-1"
			return trigger, nil
		}),
		UpdateEventTriggerStatusFromScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _ string, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
			require.Fail(t,

				"UpdateEventTriggerStatusFrom must not be called when caller only has jobs:write")
			return nil
		},
		UpdateStepRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			require.Fail(t,

				"UpdateStepRunStatus must not be called when caller only has jobs:write")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	_, err := srv.handleCancelEventTrigger(eventTriggerAPIKeyCtx(domain.ScopeJobsWrite), &CancelEventTriggerInput{EventKey: "user.signup"})
	require.True(
		t, isHumaStatusError(err, http.
			StatusForbidden))
}

func TestTenantIso_EventTrigger_Cancel_PipelineWriteAllowsPipelineStep(t *testing.T) {
	t.Parallel()
	var statusUpdated bool
	var stepUpdated bool
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: failIfUnscopedLookupUsed(t),
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(_ context.Context, _, _ string) (*domain.EventTrigger, error) {
			trigger := waitingTrigger("proj-aaa", "")
			trigger.SourceType = domain.EventSourcePipelineStep
			trigger.PipelineRunID = "wfr-1"
			trigger.PipelineStepRunID = "wsr-1"
			return trigger, nil
		}),
		UpdateEventTriggerStatusFromScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, from string, status string, _ json.RawMessage, _ *time.Time, errMsg string) error {
			statusUpdated = true
			require.False(t, from != domain.
				EventTriggerStatusWaiting ||
				status !=
					domain.
						EventTriggerStatusCanceled ||
				errMsg == "",
			)

			return nil
		},
		UpdateStepRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, id string, status domain.StepRunStatus, _ map[string]any) error {
			stepUpdated = true
			require.False(t, id != "wsr-1" ||
				status !=
					domain.StepFailed)

			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	_, err := srv.handleCancelEventTrigger(eventTriggerAPIKeyCtx(domain.ScopePipelinesWrite), &CancelEventTriggerInput{EventKey: "user.signup"})
	require.NoError(t, err)
	require.False(t, !statusUpdated ||
		!stepUpdated,
	)
}

func TestTenantIso_EventTrigger_Stream_RejectsCrossProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyFunc: failIfUnscopedLookupUsed(t),
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(_ context.Context, _, _ string) (*domain.EventTrigger, error) {
			return nil, nil
		}),
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("eventKey", "user.signup")
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/user.signup/stream", nil)
	ctx := context.WithValue(req.Context(), chi.RouteCtxKey, rctx)
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-aaa")
	req = req.WithContext(ctx)
	rr := httptest.NewRecorder()
	srv.handleEventTriggerStream(rr, req)
	require.Equal(t, http.StatusNotFound,
		rr.Code,
	)
}

// TestEventTriggerHandlers_ProjectScopedResolution is the Phase 1 regression
// guard: when two projects own a trigger with the SAME event key (legal since
// migration 000284 made keys unique per project), every handler must resolve
// the caller's OWN project's trigger deterministically and must never consult
// the unscoped lookup that could return the colliding tenant's row.
func TestEventTriggerHandlers_ProjectScopedResolution(t *testing.T) {
	t.Parallel()

	const sharedKey = "order.created"
	projATrigger := func() *domain.EventTrigger {
		return &domain.EventTrigger{
			ID: "evt-a", EventKey: sharedKey, ProjectID: "proj-aaa",
			SourceType: domain.EventSourceJobRun, Status: domain.EventTriggerStatusWaiting,
			RequestedAt: time.Now(),
		}
	}

	// The scoped lookup returns only proj-aaa's row, exactly as the SQL
	// `WHERE event_key = $1 AND project_id = $2` would; proj-bbb's colliding
	// row is never visible to proj-aaa.
	newStore := func(t *testing.T) *APIStoreMock {
		t.Helper()

		return &APIStoreMock{
			GetEventTriggerByEventKeyFunc: failIfUnscopedLookupUsed(t),
			ListWaitsOfKeyScopedFunc: waitsOfKey(func(_ context.Context, key, projectID string) (*domain.EventTrigger, error) {
				require.Equal(t, sharedKey, key)

				if projectID != "proj-aaa" {
					return nil, nil
				}
				return projATrigger(), nil
			}),
		}
	}

	apiKeyCtx := func() context.Context {
		ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
		ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.ScopeJobsTrigger, domain.ScopeJobsRead, domain.ScopeJobsWrite})
		ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
		ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:test")
		return ctx
	}

	t.Run("get", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, newStore(t), &mockQueue{}, nil)
		out, err := srv.handleGetEventTrigger(apiKeyCtx(), &GetEventTriggerInput{EventKey: sharedKey})
		require.NoError(t, err)
		require.False(t, out.Body.ID !=
			"evt-a" ||
			out.Body.ProjectID !=
				"proj-aaa",
		)
	})

	t.Run("cancel", func(t *testing.T) {
		t.Parallel()
		ms := newStore(t)
		var canceledID string
		ms.UpdateEventTriggerStatusFromScopedFunc = func(_ context.Context, _ store.TenantScope, id, _, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
			canceledID = id
			return nil
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		_, err := srv.handleCancelEventTrigger(apiKeyCtx(), &CancelEventTriggerInput{EventKey: sharedKey})
		require.NoError(t, err)
		require.Equal(t, "evt-a", canceledID)
	})

	t.Run("stream", func(t *testing.T) {
		t.Parallel()

		ch := make(chan []byte, 1)
		_, cancel := context.WithCancel(context.Background())
		pub := &mockPublisher{
			subscribeFn: func(_ context.Context, _ string) (*pubsub.Subscription, error) {
				return pubsub.NewSubscription(ch, cancel), nil
			},
		}
		srv := newEventTriggersTestServerWithPubSub(t, newStore(t), nil, pub)

		// A terminal status on proj-aaa's own trigger lets the stream read one
		// message and exit instead of blocking on the live SSE loop.
		ch <- []byte(`{"id":"evt-a","project_id":"proj-aaa","environment_id":"","status":"received"}`)

		rctx := chi.NewRouteContext()
		rctx.URLParams.Add("eventKey", sharedKey)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/events/"+sharedKey+"/stream", nil)
		ctx := context.WithValue(req.Context(), chi.RouteCtxKey, rctx)
		ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-aaa")
		reqCtx, reqCancel := context.WithTimeout(ctx, 2*time.Second)
		defer reqCancel()
		req = req.WithContext(reqCtx)

		rr := httptest.NewRecorder()
		srv.handleEventTriggerStream(rr, req)
		require.Equal(t, http.StatusOK,
			rr.Code)

		// proj-aaa owns a waiting trigger with this colliding key, so the stream
		// must resolve it (HTTP 200 with evt-a in the body) and never 404 -- the
		// pre-fix unscoped lookup could resolve proj-bbb's row and trip the
		// tenant guard.

		if body := rr.Body.String(); !strings.Contains(body, `"id":"evt-a"`) {
			require.Failf(t, "test failure",

				"stream did not resolve proj-aaa's own trigger; body=%s", body)
		}
	})
}
