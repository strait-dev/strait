//go:build loadtest && integration

package loadtest

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/domain"
)

func TestWebhooks_ListDeliveries(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)

	tgt := newTargeter("GET", "/v1/webhooks/deliveries/?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-webhook-deliveries", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-webhook-deliveries", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-webhook-deliveries", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestWebhooks_ListDeliveriesLegacyRoute(t *testing.T) {
	projectID := newProject(t)
	seedJob(t, projectID)

	tgt := newTargeter("GET", "/v1/webhook-deliveries?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-webhook-deliveries-legacy", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-webhook-deliveries-legacy", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

func TestWebhookSubscriptions_Create(t *testing.T) {
	projectID := newProject(t)

	tgt := newTargeter("POST", "/v1/webhooks/subscriptions/", func() []byte {
		return fmt.Appendf(nil,
			`{"project_id":"%s","webhook_url":"https://example.com/wh-%s","event_types":["run.completed","run.failed"],"secret":"whsec-%s","active":true}`,
			projectID, newID(), newID(),
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "create-webhook-sub", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "create-webhook-sub", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "create-webhook-sub", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestWebhookSubscriptions_List(t *testing.T) {
	projectID := newProject(t)
	for range 15 {
		seedWebhookSubscription(t, projectID)
	}

	tgt := newTargeter("GET", "/v1/webhooks/subscriptions/?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-webhook-subs", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-webhook-subs", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-webhook-subs", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestWebhookSubscriptions_Delete(t *testing.T) {
	projectID := newProject(t)

	subIDs := make([]string, baselineRequests())
	for i := range subIDs {
		subIDs[i] = seedWebhookSubscription(t, projectID)
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(subIDs))
		tgt.Method = "DELETE"
		tgt.URL = baseURL + "/v1/webhooks/subscriptions/" + subIDs[pos]
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "delete-webhook-sub", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
}

func TestWebhooks_GetDelivery(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID := seedRun(t, jobID)

	deliveryIDs := make([]string, 200)
	ctx := context.Background()
	for i := range 200 {
		delivery := &domain.WebhookDelivery{
			RunID:       runID,
			JobID:       jobID,
			WebhookURL:  "https://example.com/webhooks/get-" + newID(),
			RetryPolicy: domain.WebhookRetryPolicyExponential,
			Status:      domain.WebhookStatusFailed,
			Attempts:    1,
			MaxAttempts: 3,
			LastError:   "failed delivery",
		}
		require.NoError(t,

			testStore.
				CreateWebhookDelivery(ctx, delivery))

		deliveryIDs[i] = delivery.ID
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(deliveryIDs))
		tgt.Method = "GET"
		tgt.URL = baseURL + "/v1/webhooks/deliveries/" + deliveryIDs[pos]
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "get-webhook-delivery", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "get-webhook-delivery", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "get-webhook-delivery", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestWebhooks_RetryDelivery(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID := seedRun(t, jobID)

	deliveryIDs := make([]string, baselineRequests())
	ctx := context.Background()
	now := time.Now().UTC()
	for i := range deliveryIDs {
		nextRetry := now.Add(time.Minute)
		delivery := &domain.WebhookDelivery{
			RunID:       runID,
			JobID:       jobID,
			WebhookURL:  "https://example.com/webhooks/retry-" + newID(),
			RetryPolicy: domain.WebhookRetryPolicyExponential,
			Status:      domain.WebhookStatusFailed,
			Attempts:    2,
			MaxAttempts: 5,
			LastError:   "retry candidate",
			NextRetryAt: &nextRetry,
		}
		require.NoError(t,

			testStore.
				CreateWebhookDelivery(ctx, delivery))

		deliveryIDs[i] = delivery.ID
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(deliveryIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v1/webhook-deliveries/" + deliveryIDs[pos] + "/retry"
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "retry-webhook-delivery", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "retry-webhook-delivery", tgt)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "retry-webhook-delivery", tgt)
		assertNoServerErrors(t, m)
	})
}
