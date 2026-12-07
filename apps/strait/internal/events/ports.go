package events

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// Store is the database the relay works on.
type Store interface {
	// InTx runs fn in a transaction, or in a savepoint when the Store is already
	// inside one.
	InTx(ctx context.Context, fn func(tx Store) error) error
	// ClearProjectContext lets the transaction see every project's rows.
	ClearProjectContext(ctx context.Context) error

	AcquireOutboxFence(ctx context.Context) (int64, error)
	HoldOutboxFence(ctx context.Context, fence int64) (bool, error)
	ListPendingOutboxEvents(ctx context.Context, limit int) ([]store.OutboxEvent, error)
	MarkOutboxEvents(ctx context.Context, outcomes []store.OutboxOutcome, exportDone bool) error
	ListUnexportedOutboxEvents(ctx context.Context, limit int) ([]store.OutboxEvent, error)
	MarkOutboxExported(ctx context.Context, ids []string) error
	RecordDeadExport(ctx context.Context, e store.OutboxEvent, reason string) error
	ReadOutboxBacklog(ctx context.Context) (store.OutboxBacklog, error)
	EnsureOutboxPartitions(ctx context.Context, from time.Time, days int) error
	PruneOutbox(ctx context.Context, doneBefore, failedBefore time.Time) (int, error)

	ListOutboxRunDetails(ctx context.Context, runIDs []string) (map[string]store.OutboxRunDetail, error)
	ListWebhookSubscriptions(ctx context.Context, projectID string) ([]domain.WebhookSubscription, error)
	RunWebhookDeliveryExists(ctx context.Context, runID, subscriptionID, eventType string, writtenAt time.Time) (bool, error)
	CreateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
	ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error)
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
	CreateAuditEvent(ctx context.Context, ev *domain.AuditEvent) error
}

// NewStore adapts the store queries. They must carry the audit signing key: the
// relay writes run audit entries.
func NewStore(q *store.Queries) Store {
	return queriesStore{Queries: q}
}

type queriesStore struct {
	*store.Queries
}

var _ Store = queriesStore{}

func (s queriesStore) InTx(ctx context.Context, fn func(Store) error) error {
	return s.WithTxQueries(ctx, func(tx *store.Queries) error {
		return fn(queriesStore{Queries: tx})
	})
}

// Listener is the relay's own database session: the leader lock and the wake-up
// notifications.
type Listener interface {
	TryLead(ctx context.Context) (bool, error)
	Listen(ctx context.Context) error
	Wait(ctx context.Context, timeout time.Duration) error
	Close(ctx context.Context) error
}

var _ Listener = (*store.OutboxListener)(nil)

// Realtime carries live updates to connected clients.
type Realtime interface {
	PublishBatch(ctx context.Context, messages []pubsub.PubSubMessage) error
}

// CacheInvalidator drops a cached value on every replica.
type CacheInvalidator interface {
	PublishInvalidate(ctx context.Context, namespace, key string, version int64) error
}

// SLOWaker asks for an early evaluation of a job's objectives. It must not block.
type SLOWaker interface {
	Wake(jobID string)
}

// Analytics stores run analytics rows.
type Analytics interface {
	// Insert writes the records now and reports whether they were accepted.
	Insert(ctx context.Context, records []any) error
	Healthy(ctx context.Context) bool
}
