package usage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
)

// ThresholdDeliveryStore is the part of the notification store a threshold
// alert needs: the project's enabled channels and a way to queue a delivery.
type ThresholdDeliveryStore interface {
	ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error)
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
}

// thresholdDeliveryMaxAttempts is how many times the notification worker tries
// one queued alert before it marks the delivery failed.
const thresholdDeliveryMaxAttempts = 3

// NewThresholdDeliverySink returns a ThresholdSink that queues one budget
// threshold delivery per enabled channel of the project. The notification
// worker sends them and retries each failed send with backoff. When the
// channels cannot be read, or any delivery cannot be queued, it returns an
// error so the notifier reports the crossing again on its next check; a
// channel that already has the delivery may then receive it twice, so an alert
// is delivered at least once. A project with no enabled channel is not an
// error: the alert has nowhere to go and is only logged.
func NewThresholdDeliverySink(store ThresholdDeliveryStore, logger *slog.Logger) ThresholdSink {
	if logger == nil {
		logger = slog.Default()
	}
	return func(ctx context.Context, ev ThresholdEvent) error {
		channels, err := store.ListEnabledNotificationChannels(ctx, ev.ProjectID)
		if err != nil {
			return fmt.Errorf("list notification channels for budget alert: %w", err)
		}
		// A budget is the whole project's, which a channel pinned to one
		// environment does not hear of.
		channels = lo.Filter(channels, func(ch domain.NotificationChannel, _ int) bool { return ch.Receives("") })
		if len(channels) == 0 {
			logger.Info("budget threshold reached; project has no enabled notification channel",
				"project_id", ev.ProjectID, "threshold_pct", ev.Percent)
			return nil
		}

		payload, err := json.Marshal(map[string]any{
			"event":          domain.NotificationEventBudgetThreshold,
			"project_id":     ev.ProjectID,
			"metric":         ev.Metric,
			"period":         ev.Period,
			"threshold_pct":  ev.Percent,
			"spend_microusd": ev.Current,
			"limit_microusd": ev.Limit,
			"timestamp":      time.Now().UTC(),
		})
		if err != nil {
			return fmt.Errorf("encode budget alert: %w", err)
		}

		var errs []error
		for i := range channels {
			ch := &channels[i]
			d := &domain.NotificationDelivery{
				ChannelID:   ch.ID,
				ProjectID:   ev.ProjectID,
				EventType:   domain.NotificationEventBudgetThreshold,
				Payload:     payload,
				Status:      "pending",
				MaxAttempts: thresholdDeliveryMaxAttempts,
			}
			if err := store.CreateNotificationDelivery(ctx, d); err != nil {
				errs = append(errs, fmt.Errorf("queue budget alert for channel %s: %w", ch.ID, err))
			}
		}
		return errors.Join(errs...)
	}
}
