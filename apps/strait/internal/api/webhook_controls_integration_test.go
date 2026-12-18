//go:build integration

package api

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
	rec := a.internal(http.MethodPost, "/v1/api-keys", a.project, string(body))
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
	reviewPath   = "/v1/webhooks/url-review"
	approvalPath = "/v1/webhooks/url-review/approvals"
	pausePath    = pathDeliveryPause
)

func TestWebhookURLReviewRoutes(t *testing.T) {
	a := newControlsAPI(t)
	admin := a.key(t, "admin", "", domain.ScopeProjectsManage, domain.ScopeWebhooksRead)

	t.Run("EVT-149 only a key that manages the project changes the review", func(t *testing.T) {
		member := a.key(t, "member", "", domain.ScopeWebhooksRead, domain.ScopeWebhooksWrite)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPut, reviewPath, member, `{"enabled":true}`).Code)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodPost, approvalPath, member, `{"id":"00"}`).Code)
		assert.Equal(t, http.StatusOK, a.bearer(http.MethodGet, reviewPath, member, "").Code)
		other := a.key(t, "other", "", domain.ScopeJobsRead)
		assert.Equal(t, http.StatusForbidden, a.bearer(http.MethodGet, reviewPath, other, "").Code)
	})

	t.Run("EVT-149 a key of one environment does not reach the review", func(t *testing.T) {
		environment := &domain.Environment{ProjectID: a.project, Name: "Staging", Slug: "staging"}
		require.NoError(t, a.admin.CreateEnvironment(context.Background(), testutil.AccessProjectScope(a.project), environment))
		bound := a.key(t, "bound", environment.ID, domain.ScopeWebhooksRead)
		for _, rec := range []*httptest.ResponseRecorder{
			a.bearer(http.MethodGet, reviewPath, bound, ""),
			a.bearer(http.MethodPut, reviewPath, bound, `{"enabled":true}`),
			a.bearer(http.MethodPost, approvalPath, bound, `{"id":"00"}`),
		} {
			assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		}
	})

	t.Run("EVT-149 a project admin turns the review on, sees what waits and approves it", func(t *testing.T) {
		assert.False(t, answered[WebhookURLReviewResponse](t, a.bearer(http.MethodGet, reviewPath, admin, ""), http.StatusOK).Enabled)
		on := answered[WebhookURLReviewResponse](t, a.bearer(http.MethodPut, reviewPath, admin, `{"enabled":true}`), http.StatusOK)
		assert.True(t, on.Enabled)
		assert.NotEmpty(t, on.EnabledBy)
		answered[WebhookURLReviewResponse](t, a.bearer(http.MethodPut, reviewPath, admin, `{"enabled":true}`), http.StatusOK)
		assert.Equal(t, 1, a.entries(t, domain.AuditActionWebhookURLReviewUpdated), "asking again changes nothing and leaves no entry")

		_, deliveryID := a.queue(t, "https://new.example.com/hook/secret-path")
		review := answered[WebhookURLReviewResponse](t, a.bearer(http.MethodGet, reviewPath, admin, ""), http.StatusOK)
		require.Len(t, review.Waiting, 1)
		assert.Equal(t, deliveryID, review.Waiting[0].OldestDeliveryID)
		assert.Equal(t, "https://new.example.com", review.Waiting[0].WebhookURL)

		approved := a.bearer(http.MethodPost, approvalPath, admin, fmt.Sprintf(`{"id":%q}`, review.Waiting[0].ID))
		assert.Equal(t, review.Waiting[0].ID, answered[ApproveWebhookURLResponse](t, approved, http.StatusOK).ID)
		assert.NotContains(t, approved.Body.String(), "secret-path")
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM webhook_deliveries WHERE id = $1 AND waiting_for IS NULL AND next_retry_at IS NOT NULL`, deliveryID))
		assert.Equal(t, 1, a.entries(t, domain.AuditActionWebhookURLApproved))
	})

	t.Run("EVT-149 an approval of a URL nothing waits for is not found", func(t *testing.T) {
		for _, id := range []string{"not-hex", "00"} {
			rec := a.bearer(http.MethodPost, approvalPath, admin, fmt.Sprintf(`{"id":%q}`, id))
			assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
		}
		assert.Equal(t, 1, a.entries(t, domain.AuditActionWebhookURLApproved))
	})
}

func TestDeliveryPauseRoutes(t *testing.T) {
	a := newControlsAPI(t)

	t.Run("EVT-134 only an operator pauses deliveries", func(t *testing.T) {
		everything := a.key(t, "everything", "", "*")
		for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
			body := ""
			if method == http.MethodPut {
				body = `{"reason":"r"}`
			}
			rec := a.bearer(method, pausePath, everything, body)
			assert.Contains(t, []int{http.StatusUnauthorized, http.StatusForbidden}, rec.Code, "%s: %s", method, rec.Body.String())
			assert.Equal(t, http.StatusBadRequest, a.internal(method, pausePath, a.project, body).Code, "%s with a project", method)
		}
		assert.Zero(t, a.count(t, `SELECT count(*) FROM delivery_pause`))
	})

	t.Run("EVT-134 an operator pauses with a reason and lifts it, and both are recorded", func(t *testing.T) {
		assert.NotEqual(t, http.StatusOK, a.internal(http.MethodPut, pausePath, "", `{"reason":" "}`).Code)
		paused := answered[DeliveryPauseResponse](t, a.internal(http.MethodPut, pausePath, "", `{"reason":"incident"}`), http.StatusOK)
		assert.True(t, paused.Paused)
		assert.Equal(t, "incident", paused.Reason)
		answered[DeliveryPauseResponse](t, a.internal(http.MethodPut, pausePath, "", `{"reason":"again"}`), http.StatusOK)
		assert.Equal(t, "incident", answered[DeliveryPauseResponse](t, a.internal(http.MethodGet, pausePath, "", ""), http.StatusOK).Reason)
		assert.Equal(t, 1, a.entries(t, domain.AuditActionDeliveriesPaused))

		assert.False(t, answered[DeliveryPauseResponse](t, a.internal(http.MethodDelete, pausePath, "", ""), http.StatusOK).Paused)
		answered[DeliveryPauseResponse](t, a.internal(http.MethodDelete, pausePath, "", ""), http.StatusOK)
		assert.Equal(t, 1, a.entries(t, domain.AuditActionDeliveriesResumed))
		assert.Zero(t, a.count(t, `SELECT count(*) FROM record_entries WHERE action LIKE 'deliveries.%' AND project_id = $1`, a.project))
	})
}

func TestWebhookSubscriptionLifecycleRoutes(t *testing.T) {
	a := newControlsAPI(t)
	a.srv.encryptor = roundTripEncryptor{}
	key := a.key(t, "webhooks", "", "*")

	t.Run("EVT-088 a delete cancels, and a retry or replay of its deliveries is a conflict", func(t *testing.T) {
		subscriptionID, deliveryID := a.queue(t, "https://gone.example.com/hook")
		rec := a.bearer(http.MethodDelete, "/v1/webhooks/subscriptions/"+subscriptionID, key, "")
		require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM webhook_deliveries WHERE id = $1 AND status = 'canceled'`, deliveryID))

		_, err := a.db.Pool.Exec(context.Background(), `UPDATE webhook_deliveries SET status = 'dead' WHERE id = $1`, deliveryID)
		require.NoError(t, err)
		for _, action := range []string{"retry", "replay"} {
			rec := a.bearer(http.MethodPost, "/v1/webhooks/deliveries/"+deliveryID+"/"+action, key, "")
			assert.Equal(t, http.StatusConflict, rec.Code, "%s: %s", action, rec.Body.String())
		}
	})

	t.Run("the subscription past the limit of the project is a conflict", func(t *testing.T) {
		_, err := a.db.Pool.Exec(context.Background(), `
			INSERT INTO webhook_subscriptions (project_id, webhook_url, event_types, secret)
			SELECT $1, 'https://example.com/' || g, ARRAY['run.completed'], 's' FROM generate_series(1, $2::int) g`,
			a.project, domain.MaxWebhookSubscriptionsPerProject)
		require.NoError(t, err)
		rec := a.bearer(http.MethodPost, "/v1/webhooks/subscriptions", key,
			fmt.Sprintf(`{"project_id":%q,"webhook_url":"https://example.com/over","event_types":["run.completed"]}`, a.project))
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	})
}
