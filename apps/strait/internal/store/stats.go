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

func (q *Queries) QueueStats(ctx context.Context) (*QueueStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.QueueStats")
	defer span.End()

	query := fmt.Sprintf(`
		SELECT
			COALESCE(SUM(CASE WHEN status = '%s' THEN 1 ELSE 0 END), 0) AS queued,
			COALESCE(SUM(CASE WHEN status = '%s' THEN 1 ELSE 0 END), 0) AS running,
			COALESCE(SUM(CASE WHEN status = '%s' THEN 1 ELSE 0 END), 0) AS scheduled
		FROM job_run_read_state
		WHERE status IN ('%s', '%s', '%s')`,
		domain.RunStateQueued, domain.RunStateRunning, domain.RunStateScheduled,
		domain.RunStateQueued, domain.RunStateRunning, domain.RunStateScheduled)

	var stats QueueStats
	err := q.db.QueryRow(ctx, query).Scan(&stats.Queued, &stats.Running, &stats.Scheduled)
	if err != nil {
		return nil, fmt.Errorf("queue stats: %w", err)
	}

	return &stats, nil
}
