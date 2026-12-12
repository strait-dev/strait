package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
)

type QueueStats struct {
	Queued    int `json:"queued"`
	Running   int `json:"running"`
	Scheduled int `json:"scheduled"`
}

// Ping runs the smallest query there is, to tell whether PostgreSQL answers.
func (q *Queries) Ping(ctx context.Context) error {
	var one int
	if err := q.db.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	return nil
}

// QueuedRunsUpTo counts queued runs and stops at limit, so its cost does not
// grow with the backlog.
func (q *Queries) QueuedRunsUpTo(ctx context.Context, limit int64) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.QueuedRunsUpTo")
	defer span.End()

	// The state is a literal so the partial index on unfinished runs applies.
	const query = `SELECT count(*) FROM (SELECT 1 FROM runs WHERE state = 'queued' AND index_state = 'active' LIMIT $1) q`
	var queued int64
	if err := q.db.QueryRow(ctx, query, limit).Scan(&queued); err != nil {
		return 0, fmt.Errorf("count queued runs: %w", err)
	}
	return queued, nil
}

// QueueStats counts the runs that are queued, running and scheduled.
func (q *Queries) QueueStats(ctx context.Context) (*QueueStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.QueueStats")
	defer span.End()

	return q.queueStats(ctx, "")
}

// GetQueueStatsScoped is QueueStats for the scope's runs only.
func (q *Queries) GetQueueStatsScoped(ctx context.Context, scope TenantScope) (*QueueStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetQueueStatsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}
	args := sqlArgs{projectID}
	return q.queueStats(ctx, " AND project_id = $1"+inEnvironment(&args, "environment_id", environmentID), args...)
}

// queueStats counts the unfinished runs that match the extra conditions. The
// states are literals so the partial index on unfinished runs applies.
func (q *Queries) queueStats(ctx context.Context, conditions string, args ...any) (*QueueStats, error) {
	const query = `
		SELECT
			COALESCE(SUM(CASE WHEN state = 'queued' THEN 1 ELSE 0 END), 0) AS queued,
			COALESCE(SUM(CASE WHEN state = 'running' THEN 1 ELSE 0 END), 0) AS running,
			COALESCE(SUM(CASE WHEN state = 'scheduled' THEN 1 ELSE 0 END), 0) AS scheduled
		FROM runs
		WHERE state IN ('queued', 'running', 'scheduled') AND index_state IN ('active', 'scheduled')`

	var stats QueueStats
	if err := q.db.QueryRow(ctx, query+conditions, args...).Scan(&stats.Queued, &stats.Running, &stats.Scheduled); err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}

	return &stats, nil
}
