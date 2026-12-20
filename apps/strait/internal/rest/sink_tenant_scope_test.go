package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func evtSinkCtx(projectID, environmentID string) context.Context {
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, projectID)
	if environmentID != "" {
		ctx = context.WithValue(ctx, ctxEnvironmentIDKey, environmentID)
	}
	return ctx
}

func evtDrainBody(projectID string) string {
	return `{"project_id":"` + projectID + `","name":"d","drain_type":"http","endpoint_url":"https://example.com/logs","auth_type":"none"}`
}

func TestEVT189_DrainCreateIsRefusedAcrossProjectAndEnvironment(t *testing.T) {
	t.Parallel()

	t.Run("EVT-189 a body that names another project is refused and nothing is written", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/log-drains", evtDrainBody("proj-victim"), "proj-attacker"))

		assert.Equal(t, http.StatusForbidden, w.Code)
		assert.Empty(t, ms.CreateLogDrainCalls())
	})

	t.Run("EVT-189 an environment-bound key is refused and nothing is written", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		_, err := srv.handleCreateLogDrain(evtSinkCtx("proj-1", "env-staging"), &CreateLogDrainInput{Body: CreateLogDrainRequest{
			ProjectID: "proj-1", Name: "d", DrainType: "http", EndpointURL: "https://example.com/logs", AuthType: "none",
		}})

		require.Error(t, err)
		assert.True(t, isHumaStatusError(err, http.StatusForbidden))
		assert.Empty(t, ms.CreateLogDrainCalls())
	})

	t.Run("EVT-189 an environment-bound key cannot change or remove a drain", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		ctx := evtSinkCtx("proj-1", "env-staging")
		name := "renamed"

		_, err := srv.handleUpdateLogDrain(ctx, &UpdateLogDrainInput{DrainID: "drain-1", Body: UpdateLogDrainRequest{Name: &name}})
		assert.True(t, isHumaStatusError(err, http.StatusForbidden))
		_, err = srv.handleDeleteLogDrain(ctx, &DeleteLogDrainInput{DrainID: "drain-1"})
		assert.True(t, isHumaStatusError(err, http.StatusForbidden))

		assert.Empty(t, ms.UpdateLogDrainCalls())
		assert.Empty(t, ms.DeleteLogDrainCalls())
	})

	t.Run("EVT-189 a project-wide key for the same project still creates", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			CreateLogDrainFunc: func(_ context.Context, drain *domain.LogDrain) error {
				drain.CreatedAt = time.Now()
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/log-drains", evtDrainBody("proj-1"), "proj-1"))

		require.Equal(t, http.StatusCreated, w.Code)
		calls := ms.CreateLogDrainCalls()
		require.Len(t, calls, 1)
		assert.Equal(t, "proj-1", calls[0].Drain.ProjectID)
	})
}

func TestEVT249_SinkReadsAndWritesUseTheCallersProject(t *testing.T) {
	t.Parallel()

	t.Run("EVT-249 drain get, update, delete and list pass the caller's project to the store", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetLogDrainFunc: func(_ context.Context, _, _ string) (*domain.LogDrain, error) {
				return nil, store.ErrLogDrainNotFound
			},
			UpdateLogDrainFunc: func(_ context.Context, _, _ string, _ map[string]any) error { return store.ErrLogDrainNotFound },
			DeleteLogDrainFunc: func(_ context.Context, _, _ string) error { return store.ErrLogDrainNotFound },
			ListLogDrainsFunc:  func(_ context.Context, _ string) ([]domain.LogDrain, error) { return nil, nil },
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		ctx := evtSinkCtx("proj-a", "")
		name := "x"

		_, err := srv.handleGetLogDrain(ctx, &GetLogDrainInput{DrainID: "drain-of-b"})
		assert.True(t, isHumaStatusError(err, http.StatusNotFound))
		_, err = srv.handleUpdateLogDrain(ctx, &UpdateLogDrainInput{DrainID: "drain-of-b", Body: UpdateLogDrainRequest{Name: &name}})
		assert.True(t, isHumaStatusError(err, http.StatusNotFound))
		_, err = srv.handleDeleteLogDrain(ctx, &DeleteLogDrainInput{DrainID: "drain-of-b"})
		assert.True(t, isHumaStatusError(err, http.StatusNotFound))
		_, err = srv.handleListLogDrains(ctx, &ListLogDrainsInput{})
		require.NoError(t, err)

		for _, c := range ms.GetLogDrainCalls() {
			assert.Equal(t, "proj-a", c.ProjectID)
		}
		for _, c := range ms.UpdateLogDrainCalls() {
			assert.Equal(t, "proj-a", c.ProjectID)
		}
		for _, c := range ms.DeleteLogDrainCalls() {
			assert.Equal(t, "proj-a", c.ProjectID)
		}
		for _, c := range ms.ListLogDrainsCalls() {
			assert.Equal(t, "proj-a", c.ProjectID)
		}
		assert.NotEmpty(t, ms.GetLogDrainCalls())
		assert.NotEmpty(t, ms.ListLogDrainsCalls())
	})

	t.Run("EVT-249 channel get, update, delete and list pass the caller's project to the store", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetNotificationChannelFunc: func(_ context.Context, _, _ string) (*domain.NotificationChannel, error) {
				return nil, store.ErrNotificationChannelNotFound
			},
			DeleteNotificationChannelFunc: func(_ context.Context, _, _ string) error { return store.ErrNotificationChannelNotFound },
			ListNotificationChannelsFunc:  func(_ context.Context, _ string) ([]domain.NotificationChannel, error) { return nil, nil },
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		ctx := evtSinkCtx("proj-a", "")
		name := "x"

		_, err := srv.handleGetNotificationChannel(ctx, &GetNotificationChannelInput{ChannelID: "channel-of-b"})
		assert.True(t, isHumaStatusError(err, http.StatusNotFound))
		_, err = srv.handleUpdateNotificationChannel(ctx, &UpdateNotificationChannelInput{ChannelID: "channel-of-b", Body: UpdateNotificationChannelRequest{Name: &name}})
		assert.True(t, isHumaStatusError(err, http.StatusNotFound))
		_, err = srv.handleDeleteNotificationChannel(ctx, &DeleteNotificationChannelInput{ChannelID: "channel-of-b"})
		assert.True(t, isHumaStatusError(err, http.StatusNotFound))
		_, err = srv.handleListNotificationChannels(ctx, &ListNotificationChannelsInput{})
		require.NoError(t, err)

		assert.Empty(t, ms.UpdateNotificationChannelCalls(), "a channel of another project is never updated")
		for _, c := range ms.GetNotificationChannelCalls() {
			assert.Equal(t, "proj-a", c.ProjectID)
		}
		for _, c := range ms.DeleteNotificationChannelCalls() {
			assert.Equal(t, "proj-a", c.ProjectID)
		}
		for _, c := range ms.ListNotificationChannelsCalls() {
			assert.Equal(t, "proj-a", c.ProjectID)
		}
	})

	t.Run("EVT-249 a subscription of another project is not deleted and looks absent", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetWebhookSubscriptionFunc: func(_ context.Context, id string) (*domain.WebhookSubscription, error) {
				return &domain.WebhookSubscription{ID: id, ProjectID: "proj-b", WebhookURL: "https://example.com/hook"}, nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		_, err := srv.handleDeleteWebhookSubscription(evtSinkCtx("proj-a", ""), &DeleteWebhookSubscriptionInput{ID: "sub-of-b"})

		assert.True(t, isHumaStatusError(err, http.StatusNotFound), "the same answer as an id that does not exist")
		assert.Empty(t, ms.DeleteWebhookSubscriptionCalls())
	})

	t.Run("EVT-249 the subscription list is requested for the caller's project only", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			ListWebhookSubscriptionsFunc: func(_ context.Context, _ string) ([]domain.WebhookSubscription, error) { return nil, nil },
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		_, err := srv.handleListWebhookSubscriptions(evtSinkCtx("proj-a", ""), &ListWebhookSubscriptionsInput{})
		require.NoError(t, err)
		calls := ms.ListWebhookSubscriptionsCalls()
		require.Len(t, calls, 1)
		assert.Equal(t, "proj-a", calls[0].ProjectID)
	})

	t.Run("EVT-249 a delivery of another project is not returned", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetWebhookDeliveryFunc: func(_ context.Context, _, id string) (*domain.WebhookDelivery, error) {
				return &domain.WebhookDelivery{ID: id, ProjectID: "proj-b", JobID: "job-b"}, nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		_, err := srv.handleGetWebhookDelivery(evtSinkCtx("proj-a", ""), &GetWebhookDeliveryInput{ID: "delivery-of-b"})

		assert.True(t, isHumaStatusError(err, http.StatusNotFound))
	})
}
