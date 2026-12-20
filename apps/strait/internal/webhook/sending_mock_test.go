package webhook

import (
	"context"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// subscriptionsAtSend are subscriptions as a send reads them, by id.
type subscriptionsAtSend = map[string]store.WebhookSubscriptionSending

func (m *mockDeliveryStore) GetWebhookSubscriptionSending(ctx context.Context, subscriptionID string) (*store.WebhookSubscriptionSending, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sending, ok := m.subscriptions[subscriptionID]
	if !ok {
		sending.Active, sending.WebhookURL = true, m.subURL
		if d, found := lo.Find(m.deliveries, func(d *domain.WebhookDelivery) bool { return d.SubscriptionID == subscriptionID }); found {
			sending.WebhookURL = d.WebhookURL
		}
	}
	sending.Secret = m.subSecret
	if m.getSecretsFn != nil {
		var err error
		sending.Secret, sending.PreviousSecret, sending.PreviousExpiresAt, err = m.getSecretsFn(ctx, subscriptionID)
		if err != nil {
			return nil, err
		}
	}
	return &sending, nil
}

// GetWebhookSubscriptionSending finds the subscription on, at the address of its first delivery.
func (s *claimStore) GetWebhookSubscriptionSending(_ context.Context, subscriptionID string) (*store.WebhookSubscriptionSending, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sending := &store.WebhookSubscriptionSending{Active: true, Secret: "signing-secret"}
	for _, id := range s.order {
		if row := s.rows[id]; row.SubscriptionID == subscriptionID {
			sending.WebhookURL = row.WebhookURL
			break
		}
	}
	return sending, nil
}
