package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// DeliveriesPaused reports whether an operator has paused every delivery. It is the one place that
// says so: whatever sends to customers on its own asks it, or calls deliveries_paused() in the
// statement that claims its work, as the webhook claim does. A check in the claim leaves the work
// waiting without an attempt. A check after the claim has to hand the work back.
func (q *Queries) DeliveriesPaused(ctx context.Context) (bool, error) {
	var paused bool
	if err := q.db.QueryRow(ctx, `SELECT deliveries_paused()`).Scan(&paused); err != nil {
		return false, fmt.Errorf("read the delivery pause: %w", err)
	}
	return paused, nil
}

// GetDeliveryPause returns the pause in force, or nil when deliveries are sent.
func (q *Queries) GetDeliveryPause(ctx context.Context) (*domain.DeliveryPause, error) {
	var pause domain.DeliveryPause
	err := q.db.QueryRow(ctx, `SELECT paused_at, paused_by, reason FROM delivery_pause`).
		Scan(&pause.PausedAt, &pause.PausedBy, &pause.Reason)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // No pause is an answer, not a failure.
	}
	if err != nil {
		return nil, fmt.Errorf("get the delivery pause: %w", err)
	}
	return &pause, nil
}

// PauseDeliveries stops every delivery until ResumeDeliveries. It reports false, and changes nothing,
// when deliveries are paused already. A request that has left is not called back.
func (q *Queries) PauseDeliveries(ctx context.Context, by, reason string) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PauseDeliveries")
	defer span.End()

	tag, err := q.db.Exec(ctx, `
		INSERT INTO delivery_pause (paused_by, reason) VALUES ($1, $2)
		ON CONFLICT (only_row) DO NOTHING`, by, reason)
	if err != nil {
		return false, fmt.Errorf("pause deliveries: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// ResumeDeliveries lifts the pause. It reports false when there was none. The deliveries that waited
// are due at once, and the limit of requests to one host still holds.
func (q *Queries) ResumeDeliveries(ctx context.Context) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ResumeDeliveries")
	defer span.End()

	tag, err := q.db.Exec(ctx, `DELETE FROM delivery_pause`)
	if err != nil {
		return false, fmt.Errorf("resume deliveries: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}
