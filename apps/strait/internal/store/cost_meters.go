package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
)

// usageDailyShards is how many rows a project's total of a day and meter is spread over. It is
// the bound of the usage_daily_shard_check constraint.
const usageDailyShards = 16

// usageDailyShard is the shard a statement counts into: the one its connection owns, so that
// two writers wait for each other only when their connections share a shard, and a connection
// never waits for itself. A total is the sum of its shards.
const usageDailyShard = "mod(pg_backend_pid(), 16)::smallint"

// addToUsageDay adds an inserted amount to the shard's row, which saturates at the largest
// int64 instead of failing the write or wrapping.
const addToUsageDay = `
	ON CONFLICT (project_id, day, meter, shard)
	DO UPDATE SET amount = CASE
		WHEN usage_daily.amount > 9223372036854775807 - EXCLUDED.amount THEN 9223372036854775807
		ELSE usage_daily.amount + EXCLUDED.amount
	END, updated_at = NOW()`

// UsageRunWrite counts a new run on a project's meter in the statement that creates it: on a
// lease of the meter, or on the day's total.
type UsageRunWrite struct {
	projectID string
	leaseID   string
	meter     domain.UsageMeter
	day       time.Time
	amount    int64
	made      bool
}

var _ RunWrite = (*UsageRunWrite)(nil)

// NewDailyUsageRunWrite adds amount to the project's total for meter on the UTC day of at.
func NewDailyUsageRunWrite(ctx context.Context, scope ProjectScope, meter domain.UsageMeter, at time.Time, amount int64) (*UsageRunWrite, error) {
	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("add usage: %w", err)
	}
	return &UsageRunWrite{projectID: projectID, meter: meter, day: domain.UsageDay(at), amount: amount}, nil
}

// NewLeaseUsageRunWrite counts amount on the project's lease. It is not made when the lease
// is gone.
func NewLeaseUsageRunWrite(ctx context.Context, scope ProjectScope, leaseID string, amount int64) (*UsageRunWrite, error) {
	projectID, _, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("spend usage lease: %w", err)
	}
	return &UsageRunWrite{projectID: projectID, leaseID: leaseID, amount: amount}, nil
}

// RunWrite implements RunWrite.
func (w *UsageRunWrite) RunWrite(bind func(any) string) (expressions, written string) {
	if w.leaseID != "" {
		update := spendUsageLeaseSQL(bind(w.projectID), bind(w.leaseID), bind(w.amount), bind(usageLeaseShards), ", moved")
		return "usage_counted AS (" + update + "\n\tRETURNING 1\n)", "usage_counted"
	}
	return "usage_counted AS (\n\tINSERT INTO usage_daily (project_id, day, meter, shard, amount)\n\tSELECT " +
		bind(w.projectID) + "::uuid, " + bind(w.day) + "::date, " + bind(string(w.meter)) + "::text, " +
		usageDailyShard + ", " + bind(w.amount) + "::bigint FROM moved" + addToUsageDay + "\n\tRETURNING 1\n)", "usage_counted"
}

// Written implements RunWrite.
func (w *UsageRunWrite) Written(rows int64) { w.made = rows > 0 }

// Made reports whether the run was counted.
func (w *UsageRunWrite) Made() bool { return w.made }

// AddUsageMeter adds amount to the project's total for meter on the UTC day of at, in the
// caller's transaction, on the shard of the caller's connection. The row saturates at the
// largest int64 instead of failing the write or wrapping.
func (q *Queries) AddUsageMeter(ctx context.Context, scope ProjectScope, meter domain.UsageMeter, at time.Time, amount int64) error {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("add usage: %w", err)
	}
	_, err = q.db.Exec(ctx, `
		INSERT INTO usage_daily (project_id, day, meter, shard, amount)
		VALUES ($1::uuid, $2, $3, `+usageDailyShard+`, $4)`+addToUsageDay,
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
