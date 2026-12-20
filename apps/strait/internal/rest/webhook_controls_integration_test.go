//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// controlsAPI is the API with one project that has a webhook subscription.
type controlsAPI struct {
	appRoleAPI

	project string
}

func newControlsAPI(t *testing.T) controlsAPI {
	t.Helper()
	a := controlsAPI{appRoleAPI: newAppRoleAPI(t), project: testutil.ID("webhook-controls")}
	require.NoError(t, a.admin.CreateProject(context.Background(), &domain.Project{ID: a.project, OrgID: "org-webhook-controls", Name: "controls"}))
	return a
}

func (a controlsAPI) key(t *testing.T, name, environmentID string, scopes ...string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"project_id": a.project, "name": name, "environment_id": environmentID, "expires_in_days": 1, "scopes": scopes,
	})
	require.NoError(t, err)
	rec := a.internal(http.MethodPost, "/v2/api-keys", a.project, string(body))
	return answered[CreateAPIKeyResponse](t, rec, http.StatusCreated).Key
}

// queue queues a delivery of a new subscription to url.
func (a controlsAPI) queue(t *testing.T, url string) (subscriptionID, deliveryID string) {
	t.Helper()
	ctx := context.Background()
	sub := &domain.WebhookSubscription{
		ProjectID: a.project, WebhookURL: url, EventTypes: []string{domain.WebhookEventRunCompleted}, Secret: "s", Active: true,
	}
	require.NoError(t, a.admin.CreateWebhookSubscription(ctx, sub))
	d := &domain.WebhookDelivery{
		SubscriptionID: sub.ID, WebhookURL: url, Status: domain.WebhookStatusPending, MaxAttempts: 3,
		NextRetryAt: new(time.Now().UTC()), Payload: json.RawMessage(`{}`),
	}
	require.NoError(t, a.admin.CreateWebhookDelivery(ctx, d))
	return sub.ID, d.ID
}

func (a controlsAPI) entries(t *testing.T, action string) int {
	t.Helper()
	return a.count(t, `SELECT count(*) FROM record_entries WHERE action = $1`, action)
}

const (
	reviewPath  = "/v2/settings/url-review"
	reviewsPath = "/v2/url-reviews"
	pausePath   = "/v2/instance/deliveries"
)

func approvalPath(id string) string { return "/v2/url-reviews/" + id + "/approve" }

func TestWebhookURLReviewRoutes(t *testing.T) {
	a := newControlsAPI(t)
	admin := a.key(t, "admin", "", domain.PermissionProjectsManage, domain.PermissionWebhooksRead)

	t.Run("EVT-149 only a key that manages the project changes the review", func(t *testing.T) {
		member := a.key(t, "member", "", domain.PermissionWebhooksRead, domain.PermissionWebhooksWrite)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPatch, reviewPath, member, `{"enabled":true}`).Code)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPost, approvalPath(testutil.ID("url-review")), member, "").Code)
		assert.Equal(t, http.StatusOK, a.bearer(http.MethodGet, reviewPath, member, "").Code)
		other := a.key(t, "other", "", domain.PermissionJobsRead)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodGet, reviewPath, other, "").Code)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodGet, reviewsPath, other, "").Code)
	})

	t.Run("EVT-149 a key of one environment does not reach the review", func(t *testing.T) {
		environment := &domain.Environment{ProjectID: a.project, Name: "Staging", Slug: "staging"}
		require.NoError(t, a.admin.CreateEnvironment(context.Background(), testutil.AccessProjectScope(a.project), environment))
		bound := a.key(t, "bound", environment.ID, domain.PermissionWebhooksRead)
		for _, rec := range []*httptest.ResponseRecorder{
			a.bearer(http.MethodGet, reviewPath, bound, ""),
			a.bearer(http.MethodGet, reviewsPath, bound, ""),
			a.bearer(http.MethodPatch, reviewPath, bound, `{"enabled":true}`),
			a.bearer(http.MethodPost, approvalPath(testutil.ID("url-review")), bound, ""),
		} {
			assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		}
	})

	t.Run("EVT-149 a project admin turns the review on, sees what waits and approves it", func(t *testing.T) {
		assert.False(t, answered[WebhookURLReviewResponse](t, a.bearer(http.MethodGet, reviewPath, admin, ""), http.StatusOK).Enabled)
		on := answered[WebhookURLReviewResponse](t, a.bearer(http.MethodPatch, reviewPath, admin, `{"enabled":true}`), http.StatusOK)
		assert.True(t, on.Enabled)
		assert.NotEmpty(t, on.EnabledBy)
		answered[WebhookURLReviewResponse](t, a.bearer(http.MethodPatch, reviewPath, admin, `{"enabled":true}`), http.StatusOK)
		assert.Equal(t, 1, a.entries(t, domain.AuditActionWebhookURLReviewUpdated), "asking again changes nothing and leaves no entry")

		_, deliveryID := a.queue(t, "https://new.example.com/hook/secret-path")
		review := answered[Page[WaitingWebhookURLResponse]](t, a.bearer(http.MethodGet, reviewsPath, admin, ""), http.StatusOK)
		require.Len(t, review.Data, 1)
		assert.Equal(t, deliveryID, review.Data[0].OldestDeliveryID)
		assert.Equal(t, "https://new.example.com", review.Data[0].WebhookURL)

		approved := a.bearer(http.MethodPost, approvalPath(review.Data[0].ID), admin, "")
		assert.Equal(t, review.Data[0].ID, answered[ApproveWebhookURLResponse](t, approved, http.StatusOK).ID)
		assert.NotContains(t, approved.Body.String(), "secret-path")
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM webhook_deliveries WHERE id = $1 AND waiting_for IS NULL AND next_retry_at IS NOT NULL`, deliveryID))
		assert.Equal(t, 1, a.entries(t, domain.AuditActionWebhookURLApproved))
	})

	t.Run("EVT-149 an approval of a URL nothing waits for is not found", func(t *testing.T) {
		rec := a.bearer(http.MethodPost, approvalPath(testutil.ID("url-review")), admin, "")
		assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		rec = a.bearer(http.MethodPost, approvalPath("not-an-id"), admin, "")
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Equal(t, 1, a.entries(t, domain.AuditActionWebhookURLApproved))
	})
}

func TestDeliveryPauseRoutes(t *testing.T) {
	a := newControlsAPI(t)

	t.Run("EVT-134 only an operator pauses deliveries", func(t *testing.T) {
		everything := a.key(t, "everything", "", "*")
		for _, route := range []struct{ method, path, body string }{
			{http.MethodGet, pausePath, ""},
			{http.MethodPost, pausePath + "/pause", `{"reason":"r"}`},
			{http.MethodPost, pausePath + "/resume", ""},
		} {
			rec := a.bearer(route.method, route.path, everything, route.body)
			assert.Equal(t, http.StatusNotFound, rec.Code, "%s: %s", route.path, rec.Body.String())
			assert.Equal(t, http.StatusBadRequest, a.internal(route.method, route.path, a.project, route.body).Code, "%s with a project", route.path)
		}
		assert.Zero(t, a.count(t, `SELECT count(*) FROM delivery_pause`))
	})

	t.Run("EVT-134 an operator pauses with a reason and lifts it, and both are recorded", func(t *testing.T) {
		assert.NotEqual(t, http.StatusOK, a.internal(http.MethodPost, pausePath+"/pause", "", `{"reason":" "}`).Code)
		paused := answered[DeliveryPauseResponse](t, a.internal(http.MethodPost, pausePath+"/pause", "", `{"reason":"incident"}`), http.StatusOK)
		assert.True(t, paused.Paused)
		assert.Equal(t, "incident", paused.Reason)
		answered[DeliveryPauseResponse](t, a.internal(http.MethodPost, pausePath+"/pause", "", `{"reason":"again"}`), http.StatusOK)
		assert.Equal(t, "incident", answered[DeliveryPauseResponse](t, a.internal(http.MethodGet, pausePath, "", ""), http.StatusOK).Reason)
		assert.Equal(t, 1, a.entries(t, domain.AuditActionDeliveriesPaused))

		assert.False(t, answered[DeliveryPauseResponse](t, a.internal(http.MethodPost, pausePath+"/resume", "", ""), http.StatusOK).Paused)
		answered[DeliveryPauseResponse](t, a.internal(http.MethodPost, pausePath+"/resume", "", ""), http.StatusOK)
		assert.Equal(t, 1, a.entries(t, domain.AuditActionDeliveriesResumed))
		assert.Zero(t, a.count(t, `SELECT count(*) FROM record_entries WHERE action LIKE 'deliveries.%' AND project_id = $1`, a.project))
	})
}

func TestWebhookSubscriptionLifecycleRoutes(t *testing.T) {
	a := newControlsAPI(t)
	a.srv.encryptor = roundTripEncryptor{}
	key := a.key(t, "webhooks", "", "*")

	t.Run("EVT-088 a delete cancels, and a replay of its deliveries is a conflict", func(t *testing.T) {
		subscriptionID, deliveryID := a.queue(t, "https://gone.example.com/hook")
		rec := a.bearer(http.MethodDelete, "/v2/webhook-subscriptions/"+subscriptionID, key, "")
		require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM webhook_deliveries WHERE id = $1 AND status = 'canceled'`, deliveryID))

		_, err := a.db.Pool.Exec(context.Background(), `UPDATE webhook_deliveries SET status = 'dead' WHERE id = $1`, deliveryID)
		require.NoError(t, err)
		rec = a.bearer(http.MethodPost, "/v2/webhook-deliveries/"+deliveryID+"/replay", key, "")
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	})

	t.Run("the subscription past the limit of the project is a conflict", func(t *testing.T) {
		_, err := a.db.Pool.Exec(context.Background(), `
			INSERT INTO webhook_subscriptions (project_id, webhook_url, event_types, secret)
			SELECT $1, 'https://example.com/' || g, ARRAY['run.completed'], 's' FROM generate_series(1, $2::int) g`,
			a.project, domain.MaxWebhookSubscriptionsPerProject)
		require.NoError(t, err)
		rec := a.bearer(http.MethodPost, "/v2/webhook-subscriptions", key,
			fmt.Sprintf(`{"project_id":%q,"webhook_url":"https://example.com/over","event_types":["run.completed"]}`, a.project))
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	})
}
