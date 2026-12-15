package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
)

// ApprovalStats contains aggregate statistics for the approvals of pipeline steps.
type ApprovalStats struct {
	TotalRequested      int     `json:"total_requested"`
	TotalApproved       int     `json:"total_approved"`
	TotalTimedOut       int     `json:"total_timed_out"`
	TotalPending        int     `json:"total_pending"`
	AvgApprovalTimeSecs float64 `json:"avg_approval_time_secs"`
}

// GetApprovalStatsScoped counts the approvals of the project's pipeline runs requested in the
// window. A soft-deleted project counts none.
func (q *Queries) GetApprovalStatsScoped(ctx context.Context, scope ProjectScope, from, to time.Time) (*ApprovalStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetApprovalStatsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get approval stats: %w", err)
	}

	query := `
		SELECT
			COUNT(*) AS total_requested,
			COUNT(*) FILTER (WHERE a.state = 'approved') AS total_approved,
			COUNT(*) FILTER (WHERE a.state = 'expired') AS total_timed_out,
			COUNT(*) FILTER (WHERE a.state = 'pending') AS total_pending,
			COALESCE(AVG(EXTRACT(EPOCH FROM (a.decided_at - a.requested_at)))
				FILTER (WHERE a.state = 'approved'), 0) AS avg_approval_time_secs
		FROM approvals a
		WHERE a.project_id = $1 AND ` + liveProject("$1") + `
		  AND a.pipeline_step_run_id IS NOT NULL
		  AND a.requested_at >= $2
		  AND a.requested_at < $3`

	var stats ApprovalStats
	err = q.db.QueryRow(ctx, query, projectID, from, to).Scan(
		&stats.TotalRequested,
		&stats.TotalApproved,
		&stats.TotalTimedOut,
		&stats.TotalPending,
		&stats.AvgApprovalTimeSecs,
	)
	if err != nil {
		return nil, fmt.Errorf("get approval stats: %w", err)
	}

	return &stats, nil
}
