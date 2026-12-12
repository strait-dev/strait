package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/fanout"
	"strait/internal/store"
)

// SLOWebhookNotifier sends webhook notifications for SLO budget warnings.
type SLOWebhookNotifier interface {
	NotifySLOBudgetWarning(ctx context.Context, projectID string, payload json.RawMessage) error
}

// SLOWebhookAdapter implements SLOWebhookNotifier by creating WebhookDelivery
// records for projects with matching webhook subscriptions.
type SLOWebhookAdapter struct {
	store  sloWebhookStore
	logger *slog.Logger
}

// sloWebhookStore defines the minimal store operations needed by the adapter.
type sloWebhookStore interface {
	ListWebhookSubscriptions(ctx context.Context, projectID string) ([]domain.WebhookSubscription, error)
	CreateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
}

// Verify interface compliance.
var _ SLOWebhookNotifier = (*SLOWebhookAdapter)(nil)

// Ensure *store.Queries satisfies sloWebhookStore.
var _ sloWebhookStore = (*store.Queries)(nil)

// NewSLOWebhookAdapter creates a new adapter.
func NewSLOWebhookAdapter(s sloWebhookStore) *SLOWebhookAdapter {
	return &SLOWebhookAdapter{
		store:  s,
		logger: slog.Default(),
	}
}

// NotifySLOBudgetWarning creates a WebhookDelivery for each active subscription
// that includes the slo.budget_warning event type.
func (a *SLOWebhookAdapter) NotifySLOBudgetWarning(ctx context.Context, projectID string, payload json.RawMessage) error {
	subs, err := a.store.ListWebhookSubscriptions(ctx, projectID)
	if err != nil {
		return fmt.Errorf("list webhook subscriptions: %w", err)
	}

	deliveries := lo.FilterMap(subs, func(sub domain.WebhookSubscription, _ int) (domain.WebhookDelivery, bool) {
		return domain.WebhookDelivery{
			SubscriptionID: sub.ID,
			ProjectID:      projectID,
			WebhookURL:     sub.WebhookURL,
			Payload:        payload,
		}, sub.Active && domain.SubscribedTo(sub.EventTypes, domain.WebhookEventSLOBudgetWarning)
	})
	for i, err := range fanout.Webhooks(ctx, a.store, deliveries) {
		if err != nil {
			a.logger.Warn("failed to create slo budget webhook delivery",
				"project_id", projectID,
				"subscription_id", deliveries[i].SubscriptionID,
				"error", err,
			)
			continue
		}

		a.logger.Info("enqueued slo budget warning webhook",
			"project_id", projectID,
			"subscription_id", deliveries[i].SubscriptionID,
			"delivery_id", deliveries[i].ID,
		)
	}

	return nil
}
