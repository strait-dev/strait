package rest

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestTenantIso_EventSources_ListSubs_EmptyProjectCtx_Rejected(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	_, err := eventTriggersAPI{srv}.list(context.Background(), &listEventTriggersInput{SourceID: "src-1"})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusBadRequest,
		))
}

func TestTenantIso_EventSources_DeleteSub_EmptyProjectCtx_Rejected(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	_, err := eventTriggersAPI{srv}.remove(context.Background(), &eventTriggerInput{ID: "sub-1"})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusBadRequest,
		))
}

func TestTenantIso_EventSources_DeleteSub_RejectsCrossProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetEventSubscriptionFunc: func(_ context.Context, scope store.TenantScope, _ string) (*domain.EventSubscription, error) {
			require.Equal(t, "proj-aaa", scope.ProjectID())
			return nil, store.ErrEventSubscriptionNotFound
		},
		DeleteEventSubscriptionFunc: func(_ context.Context, _ store.TenantScope, _ string) error {
			require.Fail(t,

				"DeleteEventSubscription must not be called for cross-project delete")
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	_, err := eventTriggersAPI{srv}.remove(ctx, &eventTriggerInput{ID: "sub-1"})
	require.True(
		t, isHumaStatusError(err,
			http.
				StatusNotFound,
		))
}

func TestEventDispatch_EnforcesJobRateLimitGuardrail(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetEventSourceByNameFunc: func(_ context.Context, projectID, name string) (*domain.EventSource, error) {
			return &domain.EventSource{ID: "src-1", ProjectID: projectID, Name: name, Enabled: true}, nil
		},
		ListEventSubscriptionsBySourceFunc: func(context.Context, store.TenantScope, string) ([]domain.EventSubscription, error) {
			return []domain.EventSubscription{{
				ID:         "sub-1",
				SourceID:   "src-1",
				TargetType: "job",
				TargetID:   "job-1",
				Enabled:    true,
			}}, nil
		},
		GetJobFunc: func(context.Context, string) (*domain.Job, error) {
			return &domain.Job{
				ID:                  "job-1",
				ProjectID:           "proj-1",
				Enabled:             true,
				RateLimitMax:        1,
				RateLimitWindowSecs: 60,
			}, nil
		},
		CountRunsForJobSinceFunc: func(context.Context, string, time.Duration) (int, error) {
			return 1, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{
		enqueueFn: func(context.Context, *domain.JobRun) error {
			require.Fail(t,

				"event dispatch must not enqueue when job rate limit is exceeded")
			return nil
		},
	}, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:jobs-trigger")
	ctx = context.WithValue(ctx, ctxScopesKey, []string{domain.PermissionJobsTrigger})

	out, err := srv.handleSendEvents(ctx, &SendEventsInput{Body: SendEventsRequest{
		Source:    "source-1",
		ProjectID: "proj-1",
		Payload:   []byte(`{"kind":"deploy"}`),
	}})
	require.NoError(t, err)
	require.NotNil(t, out.Body.Dispatched)
	require.Zero(t, *out.Body.Dispatched)
}
