package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
)

// AddUsageMeter adds amount to the project's total for meter on the UTC day of at, in the
// caller's transaction. The total saturates at the largest int64 instead of failing the
// write or wrapping.
func (q *Queries) AddUsageMeter(ctx context.Context, scope ProjectScope, meter domain.UsageMeter, at time.Time, amount int64) error {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("add usage: %w", err)
	}
	_, err = q.db.Exec(ctx, `
		INSERT INTO usage_daily (project_id, day, meter, amount)
		VALUES ($1::uuid, $2, $3, $4)
		ON CONFLICT (project_id, day, meter)
		DO UPDATE SET amount = CASE
			WHEN usage_daily.amount > 9223372036854775807 - EXCLUDED.amount THEN 9223372036854775807
			ELSE usage_daily.amount + EXCLUDED.amount
		END, updated_at = NOW()`,
		projectID, domain.UsageDay(at), string(meter), amount)
	if err != nil {
		return fmt.Errorf("add usage: %w", err)
	}
	return nil
}

// AnnounceUsageLimitReached publishes that the project used up a limit, in the caller's
// transaction. window names the period, or is empty for a limit with none.
func (q *Queries) AnnounceUsageLimitReached(ctx context.Context, scope ProjectScope, key domain.UsageLimitKey, window string, limit int64) error {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("announce usage limit: %w", err)
	}
	payload, err := json.Marshal(map[string]any{
		"project_id": projectID,
		"limit_key":  key,
		"limit":      limit,
		"window":     window,
	})
	if err != nil {
		return fmt.Errorf("announce usage limit: %w", err)
	}
	_, err = q.db.Exec(ctx, `
		INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
		VALUES ($1::uuid, $2, 'usage_limit', $3, $4::jsonb)`,
		projectID, domain.TopicUsageLimitReached, string(key)+":"+window, string(payload))
	if err != nil {
		return fmt.Errorf("announce usage limit: %w", err)
	}
	return nil
}
