// Package fanout queues one delivery row for each receiver of an event. It does
// not send: the notification and webhook workers send the rows, and own their
// retries and dead letters.
package fanout

import (
	"context"
	"time"

	"github.com/google/uuid"
	concpool "github.com/sourcegraph/conc/pool"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// maxAttempts is how often a delivery worker tries a row before it
	// dead-letters it.
	maxAttempts = 3
	// maxInFlight bounds the rows of one call written at the same time. The
	// writes share the process's connection pool with the run path.
	maxInFlight = 4
)

const notificationPending = "pending"

// NotificationStore writes notification delivery rows. *store.Queries is one.
type NotificationStore interface {
	CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error
}

// WebhookStore writes webhook delivery rows. *store.Queries is one.
type WebhookStore interface {
	CreateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
}

var (
	_ NotificationStore = (*store.Queries)(nil)
	_ WebhookStore      = (*store.Queries)(nil)
)

// Notifications queues each delivery. The caller names the channel, project,
// event type and payload; the rest of the row is filled in here, in place. It
// returns once every row was tried, and errs[i] is the failure of
// deliveries[i]. A failed row is not tried again and stops no other.
func Notifications(ctx context.Context, rows NotificationStore, deliveries []domain.NotificationDelivery) (errs []error) {
	return each(ctx, len(deliveries), func(i int) error {
		d := &deliveries[i]
		d.Status, d.MaxAttempts = notificationPending, maxAttempts
		return rows.CreateNotificationDelivery(ctx, d)
	})
}

// Webhooks queues each delivery, due at once on the exponential retry policy.
// The caller names the subscription, project, URL and payload. Otherwise it
// behaves as Notifications does.
func Webhooks(ctx context.Context, rows WebhookStore, deliveries []domain.WebhookDelivery) (errs []error) {
	return each(ctx, len(deliveries), func(i int) error {
		d := &deliveries[i]
		now := time.Now().UTC()
		d.ID = uuid.Must(uuid.NewV7()).String()
		d.RetryPolicy = domain.WebhookRetryPolicyExponential
		d.Status, d.MaxAttempts, d.NextRetryAt = domain.WebhookStatusPending, maxAttempts, &now
		return rows.CreateWebhookDelivery(ctx, d)
	})
}

// each calls write for rows 0 to n-1 and waits for all of them. A transaction on
// the context is one connection, which takes one statement at a time, so its
// rows are written one after another.
func each(ctx context.Context, n int, write func(i int) error) []error {
	errs := make([]error, n)
	limit := maxInFlight
	if _, inTx := store.TxFromContext(ctx); inTx {
		limit = 1
	}
	pool := concpool.New().WithMaxGoroutines(limit)
	for i := range n {
		pool.Go(func() { errs[i] = write(i) })
	}
	pool.Wait()
	return errs
}
