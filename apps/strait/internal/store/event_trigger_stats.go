package store

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel"
)

// EventTriggerStats holds aggregate statistics about event triggers.
type EventTriggerStats struct {
	TotalCount      int     `json:"total_count"`
	WaitingCount    int     `json:"waiting_count"`
	ReceivedCount   int     `json:"received_count"`
	TimedOutCount   int     `json:"timed_out_count"`
	CanceledCount   int     `json:"canceled_count"`
	AvgWaitDuration float64 `json:"avg_wait_duration_secs"` // average seconds from requested_at to received_at
}

// GetEventTriggerStatsScoped returns aggregate statistics for the event triggers of the project.
// A scope of one environment counts only the triggers in that environment.
func (q *Queries) GetEventTriggerStatsScoped(ctx context.Context, scope TenantScope) (*EventTriggerStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEventTriggerStatsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("get event trigger stats: %w", err)
	}

	var stats EventTriggerStats

	countQuery := `
		SELECT
			COUNT(*) AS total,
			COUNT(*) FILTER (WHERE status = 'waiting') AS waiting,
			COUNT(*) FILTER (WHERE status = 'received') AS received,
			COUNT(*) FILTER (WHERE status = 'timed_out') AS timed_out,
			COUNT(*) FILTER (WHERE status = 'canceled') AS canceled
			FROM event_triggers
			WHERE project_id = $1 AND ` + liveProject("$1") + `
			  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)`

	err = q.db.QueryRow(ctx, countQuery, projectID, environmentID).Scan(
		&stats.TotalCount,
		&stats.WaitingCount,
		&stats.ReceivedCount,
		&stats.TimedOutCount,
		&stats.CanceledCount,
	)
	if err != nil {
		return nil, fmt.Errorf("count event triggers: %w", err)
	}

	avgQuery := `
		SELECT COALESCE(AVG(EXTRACT(EPOCH FROM (received_at - requested_at))), 0)
		FROM event_triggers
		WHERE project_id = $1 AND ` + liveProject("$1") + `
		  AND ($2::text = '' OR environment_id = NULLIF($2::text, '')::uuid)
		  AND status = 'received'
		  AND received_at IS NOT NULL`

	err = q.db.QueryRow(ctx, avgQuery, projectID, environmentID).Scan(&stats.AvgWaitDuration)
	if err != nil {
		return nil, fmt.Errorf("avg wait duration: %w", err)
	}

	return &stats, nil
}
