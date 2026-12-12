package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

type fakeSLOWebhookStore struct {
	mu         sync.Mutex
	subs       []domain.WebhookSubscription
	deliveries []domain.WebhookDelivery
	// failFor names the subscription whose row the store refuses.
	failFor string
}

func (f *fakeSLOWebhookStore) ListWebhookSubscriptions(context.Context, string) ([]domain.WebhookSubscription, error) {
	return f.subs, nil
}

func (f *fakeSLOWebhookStore) CreateWebhookDelivery(_ context.Context, d *domain.WebhookDelivery) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deliveries = append(f.deliveries, *d)
	if f.failFor != "" && d.SubscriptionID == f.failFor {
		return errors.New("insert refused")
	}
	return nil
}

func TestSLOWebhookAdapter_CreatesClaimableSubscriptionDelivery(t *testing.T) {
	t.Parallel()

	payload := json.RawMessage(`{"event":"slo.budget_warning","slo_id":"slo-1"}`)
	store := &fakeSLOWebhookStore{
		subs: []domain.WebhookSubscription{
			{
				ID:         "sub-1",
				ProjectID:  "proj-1",
				WebhookURL: "https://example.com/slo",
				EventTypes: []string{domain.WebhookEventSLOBudgetWarning},
				Active:     true,
			},
		},
	}

	adapter := NewSLOWebhookAdapter(store)
	require.NoError(t,
		adapter.NotifySLOBudgetWarning(context.
			Background(), "proj-1",
			payload,
		))
	require.Len(t, store.
		deliveries, 1)

	d := store.deliveries[0]
	require.Equal(t, "sub-1",
		d.SubscriptionID,
	)
	require.Equal(t, "proj-1",
		d.ProjectID,
	)
	require.Equal(t, string(payload), string(d.Payload))
	require.Equal(t, domain.
		WebhookRetryPolicyExponential,

		d.
			RetryPolicy)
	require.False(t, d.
		NextRetryAt == nil ||
		d.NextRetryAt.
			After(time.Now().UTC().Add(
				time.
					Second)))
}

func TestSLOWebhookAdapter_SubscriptionMatch(t *testing.T) {
	t.Parallel()

	t.Run("DOM-102 an SLO warning goes to the active subscriptions that name it or take every type", func(t *testing.T) {
		t.Parallel()
		sub := func(id string, active bool, types ...string) domain.WebhookSubscription {
			return domain.WebhookSubscription{ID: id, ProjectID: "proj-1", EventTypes: types, Active: active}
		}
		store := &fakeSLOWebhookStore{subs: []domain.WebhookSubscription{
			sub("named", true, "run.failed", domain.WebhookEventSLOBudgetWarning),
			sub("every", true, "*"),
			sub("both", true, domain.WebhookEventSLOBudgetWarning, "*"),
			sub("other", true, "run.failed"),
			sub("none", true),
			sub("inactive", false, "*"),
		}}

		require.NoError(t, NewSLOWebhookAdapter(store).NotifySLOBudgetWarning(t.Context(), "proj-1", json.RawMessage(`{}`)))

		delivered := make([]string, 0, len(store.deliveries))
		for _, d := range store.deliveries {
			delivered = append(delivered, d.SubscriptionID)
		}
		require.ElementsMatch(t, []string{"named", "every", "both"}, delivered)
	})
}
