// Package fanout queues one delivery row for each receiver of an event. It does
// not send: the notification and webhook workers send the rows, and own their
// retries and dead letters.
package fanout

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"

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

// NotificationBatchStore writes all notification delivery rows in one
// statement. *store.Queries is one. Stores without it still work through
// NotificationStore.
type NotificationBatchStore interface {
	CreateNotificationDeliveries(ctx context.Context, deliveries []*domain.NotificationDelivery) error
}

// notificationBatchStoreValues accepts the batch rows by value, which shares
// the backing array so the store still fills each row in place.
type notificationBatchStoreValues interface {
	CreateNotificationDeliveries(ctx context.Context, deliveries []domain.NotificationDelivery) error
}

// WebhookStore writes webhook delivery rows. *store.Queries is one.
type WebhookStore interface {
	CreateWebhookDelivery(ctx context.Context, d *domain.WebhookDelivery) error
}

var (
	_ NotificationStore      = (*store.Queries)(nil)
	_ NotificationBatchStore = (*store.Queries)(nil)
	_ WebhookStore           = (*store.Queries)(nil)
)

// Notifications queues each delivery. The caller names the channel, project,
// event type and payload; the rest of the row is filled in here, in place. It
// returns once every row was tried, and errs[i] is the failure of
// deliveries[i]. A failed row is not tried again and stops no other.
func Notifications(ctx context.Context, rows NotificationStore, deliveries []domain.NotificationDelivery) (errs []error) {
	for i := range deliveries {
		deliveries[i].Status, deliveries[i].MaxAttempts = notificationPending, maxAttempts
	}
	writeSingle := func(i int) error {
		return rows.CreateNotificationDelivery(ctx, &deliveries[i])
	}
	if len(deliveries) > 0 {
		ok, panicked := writeNotificationsBatch(ctx, rows, deliveries)
		if ok {
			return make([]error, len(deliveries))
		}
		if panicked != nil {
			each(ctx, len(deliveries), writeSingle)
			panic(panicked)
		}
	}
	return each(ctx, len(deliveries), writeSingle)
}

// writeNotificationsBatch writes all rows in one statement when rows supports
// it. A failed or panicking batch is not retried here: Notifications falls back
// to writing the rows one at a time, which attributes failures to their rows,
// tries every row after a panic and keeps the rows that succeed.
func writeNotificationsBatch(ctx context.Context, rows NotificationStore, deliveries []domain.NotificationDelivery) (ok bool, panicked *tick.PanicError) {
	var write func() error
	switch batch := rows.(type) {
	case NotificationBatchStore:
		ptrs := make([]*domain.NotificationDelivery, len(deliveries))
		for i := range deliveries {
			ptrs[i] = &deliveries[i]
		}
		write = func() error { return batch.CreateNotificationDeliveries(ctx, ptrs) }
	case notificationBatchStoreValues:
		write = func() error { return batch.CreateNotificationDeliveries(ctx, deliveries) }
	default:
		return false, nil
	}
	var err error
	_, err = tick.Try(context.WithoutCancel(ctx), "fanout batch", func(context.Context) (tick.None, error) {
		return tick.None{}, write()
	})
	if p, isPanic := errors.AsType[*tick.PanicError](err); isPanic {
		return false, p
	}
	return err == nil, nil
}

// Webhooks queues each delivery, due at once on the exponential retry policy.
// The caller names the subscription, project, URL and payload. Otherwise it
// behaves as Notifications does.
func Webhooks(ctx context.Context, rows WebhookStore, deliveries []domain.WebhookDelivery) (errs []error) {
	return each(ctx, len(deliveries), func(i int) error {
		d := &deliveries[i]
		now := time.Now().UTC()
		d.ID = domain.NewIDString()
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
	// A row is tried whatever happens to ctx or to another row, so the fan-out does not end with ctx
	// and a row keeps its panic to itself until all were tried. write uses ctx itself.
	var panicked atomic.Pointer[tick.PanicError]
	_ = tick.ForEachIndex(context.WithoutCancel(ctx), tick.Limit(limit), "fanout row", n, func(ctx context.Context, i int) error {
		_, err := tick.Try(ctx, "fanout row", func(context.Context) (tick.None, error) {
			errs[i] = write(i)
			return tick.None{}, nil
		})
		if p, ok := errors.AsType[*tick.PanicError](err); ok {
			panicked.CompareAndSwap(nil, p)
		}
		return nil
	})
	if p := panicked.Load(); p != nil {
		panic(p)
	}
	return errs
}
