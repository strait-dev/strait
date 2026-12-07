package store

import (
	"context"
	"fmt"

	"strait/internal/domain"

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
	const query = `SELECT count(*) FROM (SELECT 1 FROM runs WHERE state = 'queued' LIMIT $1) q`
	var queued int64
	if err := q.db.QueryRow(ctx, query, limit).Scan(&queued); err != nil {
		return 0, fmt.Errorf("count queued runs: %w", err)
	}
	return queued, nil
}

func (q *Queries) QueueStats(ctx context.Context) (*QueueStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.QueueStats")
	defer span.End()

	query := fmt.Sprintf(`
		SELECT
			COALESCE(SUM(CASE WHEN state = '%s' THEN 1 ELSE 0 END), 0) AS queued,
			COALESCE(SUM(CASE WHEN state = '%s' THEN 1 ELSE 0 END), 0) AS running,
			COALESCE(SUM(CASE WHEN state = '%s' THEN 1 ELSE 0 END), 0) AS scheduled
		FROM runs
		WHERE state IN ('%s', '%s', '%s')`,
		domain.RunStateQueued, domain.RunStateRunning, domain.RunStateScheduled,
		domain.RunStateQueued, domain.RunStateRunning, domain.RunStateScheduled)

	var stats QueueStats
	err := q.db.QueryRow(ctx, query).Scan(&stats.Queued, &stats.Running, &stats.Scheduled)
	if err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}

	return &stats, nil
}
