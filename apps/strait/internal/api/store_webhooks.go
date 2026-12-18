package api

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The store of what Strait sends out: webhooks, notification channels and log
// drains.

// WebhookDeliveryStore is what the webhook delivery handlers need.
type WebhookDeliveryStore interface {
	ListWebhookDeliveriesScoped(ctx context.Context, scope store.TenantScope, status string, limit int, cursor *domain.PageCursor) ([]domain.WebhookDelivery, error)
	GetWebhookDeliveryScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.WebhookDelivery, error)
	RetryWebhookDeliveryScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.WebhookDelivery, error)
	UpdateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
	CreateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
	ReplayWebhookDeliveryScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.WebhookDelivery, error)
}

// WebhookSubscriptionStore is what the webhook subscription handlers need.
type WebhookSubscriptionStore interface {
	CreateWebhookSubscription(ctx context.Context, sub *domain.WebhookSubscription) error
	ListWebhookSubscriptions(ctx context.Context, projectID string) ([]domain.WebhookSubscription, error)
	GetWebhookSubscription(ctx context.Context, id string) (*domain.WebhookSubscription, error)
	GetWebhookSubscriptionScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WebhookSubscription, error)
	DeleteWebhookSubscription(ctx context.Context, scope store.ProjectScope, id string) error
	RotateWebhookSecret(ctx context.Context, scope store.ProjectScope, id, newSecret string, graceExpiresAt time.Time) error
	GetWebhookSubscriptionSecrets(ctx context.Context, subscriptionID string) (string, string, *time.Time, error)
}

// DeliveryControlStore is what the delivery pause and the webhook URL review need.
type DeliveryControlStore interface {
	GetDeliveryPause(ctx context.Context) (*domain.DeliveryPause, error)
	PauseDeliveries(ctx context.Context, by, reason string) (bool, error)
	ResumeDeliveries(ctx context.Context) (bool, error)
	GetWebhookURLReview(ctx context.Context, scope store.ProjectScope) (*domain.WebhookURLReview, error)
	SetWebhookURLReview(ctx context.Context, scope store.ProjectScope, enabled bool, by string) (bool, error)
	ApproveWebhookURL(ctx context.Context, scope store.ProjectScope, id, by string) (*domain.ApprovedWebhookURL, error)
}

// NotificationChannelStore is what the notification channel handlers need.
type NotificationChannelStore interface {
	CreateNotificationChannel(ctx context.Context, ch *domain.NotificationChannel) error
	GetNotificationChannelScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.NotificationChannel, error)
	ListNotificationChannelsScoped(ctx context.Context, scope store.TenantScope) ([]domain.NotificationChannel, error)
	UpdateNotificationChannelScoped(ctx context.Context, scope store.TenantScope, ch *domain.NotificationChannel) error
	DeleteNotificationChannelScoped(ctx context.Context, scope store.TenantScope, id string) error
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
	ListNotificationDeliveriesScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.NotificationDelivery, error)
}

// LogDrainStore is what the log drain handlers need.
type LogDrainStore interface {
	CreateLogDrain(ctx context.Context, drain *domain.LogDrain) error
	GetLogDrainScoped(ctx context.Context, scope store.ProjectScope, drainID string) (*domain.LogDrain, error)
	ListLogDrainsScoped(ctx context.Context, scope store.ProjectScope) ([]domain.LogDrain, error)
	UpdateLogDrain(ctx context.Context, drainID, projectID string, patch map[string]any) error
	DeleteLogDrain(ctx context.Context, drainID, projectID string) error
}

var (
	_ WebhookDeliveryStore     = (*store.Queries)(nil)
	_ WebhookSubscriptionStore = (*store.Queries)(nil)
	_ DeliveryControlStore     = (*store.Queries)(nil)
	_ NotificationChannelStore = (*store.Queries)(nil)
	_ LogDrainStore            = (*store.Queries)(nil)
)

func (s *Server) webhookDeliveryStore() WebhookDeliveryStore { return s.store }

func (s *Server) webhookSubscriptionStore() WebhookSubscriptionStore { return s.store }

func (s *Server) deliveryControlStore() DeliveryControlStore { return s.store }

func (s *Server) notificationChannelStore() NotificationChannelStore { return s.store }

func (s *Server) logDrainStore() LogDrainStore { return s.store }
