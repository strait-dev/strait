package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
)

// DeliveryLag is how long Strait is behind with what it sends to customers.
type DeliveryLag struct {
	// Webhook, Notification and LogDrain are how long the delivery that has been due
	// the longest has waited for Strait. A delivery that waits for its next attempt is
	// not due. They are zero while deliveries are paused.
	Webhook, Notification, LogDrain time.Duration
	// Paused is how long deliveries have been paused, and zero when they are not.
	Paused time.Duration
}

// ReadDeliveryLag reads the first entry of the queue of webhooks and of
// notifications, and the log drains that are behind, so it costs the same however
// many deliveries wait.
func (q *Queries) ReadDeliveryLag(ctx context.Context, system SystemScope) (DeliveryLag, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadDeliveryLag")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return DeliveryLag{}, fmt.Errorf("read delivery lag: %w", err)
	}
	// The time a drain has waited is what ClaimLogDrains calls waited.
	const query = `
		SELECT COALESCE(GREATEST(EXTRACT(EPOCH FROM now() - webhook.since), 0), 0)::float8,
		       COALESCE(GREATEST(EXTRACT(EPOCH FROM now() - notification.since), 0), 0)::float8,
		       COALESCE(GREATEST(EXTRACT(EPOCH FROM now() - drain.since), 0), 0)::float8,
		       COALESCE(GREATEST(EXTRACT(EPOCH FROM now() - (SELECT paused_at FROM delivery_pause)), 0), 0)::float8
		FROM (SELECT NOT deliveries_paused() AS sends) p
		LEFT JOIN LATERAL (
			SELECT next_retry_at AS since FROM webhook_deliveries
			WHERE p.sends AND status = 'pending' AND next_retry_at IS NOT NULL
			ORDER BY next_retry_at LIMIT 1) webhook ON true
		LEFT JOIN LATERAL (
			SELECT next_retry_at AS since FROM notification_deliveries
			WHERE p.sends AND status = 'pending' AND next_retry_at IS NOT NULL
			ORDER BY next_retry_at LIMIT 1) notification ON true
		LEFT JOIN LATERAL (
			SELECT min(GREATEST(c.last_attempt_at, c.next_attempt_at, c.lease_until, f.created_at)) AS since
			FROM log_drain_cursors c
			JOIN log_drains d ON d.id = c.drain_id AND d.project_id = c.project_id AND d.enabled
			CROSS JOIN LATERAL (
				SELECT f.created_at FROM log_drain_feed f
				WHERE f.project_id = c.project_id AND f.seq > c.last_seq AND f.created_at >= d.created_at
				ORDER BY f.seq LIMIT 1) f
			WHERE p.sends AND c.fed_seq > c.last_seq) drain ON true`
	var webhook, notification, drain, paused float64
	if err := q.db.QueryRow(ctx, query).Scan(&webhook, &notification, &drain, &paused); err != nil {
		return DeliveryLag{}, fmt.Errorf("read delivery lag: %w", err)
	}
	seconds := func(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
	return DeliveryLag{
		Webhook: seconds(webhook), Notification: seconds(notification), LogDrain: seconds(drain), Paused: seconds(paused),
	}, nil
}
