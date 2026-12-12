package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
)

// costHistoryLimit is the number of recent completed runs used to compute the
// rolling average in GetJobCostEstimate.
const costHistoryLimit = 30

// flatRateCostMicrousd is the fallback per-run cost when no ClickHouse history
// exists for a job. Mirrors usage.WorkerCostPerRunMicrousd (20 micro-USD =
// $0.00002/run).
const flatRateCostMicrousd int64 = 20

// GetJobCostEstimate returns the rolling average compute cost for the given
// job derived from the last 30 completed runs stored in ClickHouse
// run_analytics. When ClickHouse is unavailable or no history exists for the
// job, the function falls back to the flat rate
// (flatRateCostMicrousd, currently 20 micro-USD).
func (q *Queries) GetJobCostEstimate(ctx context.Context, jobID string) (*domain.JobCostEstimate, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobCostEstimate")
	defer span.End()

	return q.getJobCostEstimate(ctx, span, jobID, "")
}

// GetJobCostEstimateScoped is GetJobCostEstimate over the runs of the project.
func (q *Queries) GetJobCostEstimateScoped(ctx context.Context, scope ProjectScope, jobID string) (*domain.JobCostEstimate, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobCostEstimateScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get job cost estimate: %w", err)
	}
	return q.getJobCostEstimate(ctx, span, jobID, projectID)
}

// getJobCostEstimate averages the history of a job. A projectID holds the history to that project.
func (q *Queries) getJobCostEstimate(ctx context.Context, span trace.Span, jobID, projectID string) (*domain.JobCostEstimate, error) {
	if q.chDB != nil {
		est, err := q.getJobCostEstimateFromClickHouse(ctx, jobID, projectID)
		if err != nil {
			// ClickHouse is optional; fall through to the flat-rate fallback,
			// but record the failure on the span so an outage degrading every
			// estimate to the flat rate is visible in traces rather than silent.
			span.RecordError(err)
			span.AddEvent("clickhouse cost estimate unavailable; using flat-rate fallback")
		} else if est != nil {
			return est, nil
		}
	}

	// Flat-rate fallback: no ClickHouse or no history for this job.
	return &domain.JobCostEstimate{
		JobID:           jobID,
		AvgCostMicrousd: flatRateCostMicrousd,
		SampleCount:     0,
		UpdatedAt:       time.Now(),
	}, nil
}

// getJobCostEstimateFromClickHouse queries run_analytics for the rolling average
// compute_cost_microusd over the last costHistoryLimit completed runs of the
// job. Returns nil (no error) when the job has no history yet.
func (q *Queries) getJobCostEstimateFromClickHouse(ctx context.Context, jobID, projectID string) (*domain.JobCostEstimate, error) {
	// The LIMIT is embedded so the average is over the most-recent
	// 30 rows rather than a window across all history. An empty projectID
	// reads every project's history of the job.
	const chQuery = `
		SELECT avg(compute_cost_microusd), count()
		FROM (
			SELECT compute_cost_microusd
			FROM run_analytics
			WHERE job_id = ?
			  AND (? = '' OR project_id = ?)
			  AND status = 'completed'
			ORDER BY finished_at DESC
			LIMIT ?
		)`

	row := q.chDB.QueryRowContext(ctx, chQuery, jobID, projectID, projectID, costHistoryLimit)

	var avgCost float64
	var sampleCount int
	if err := row.Scan(&avgCost, &sampleCount); err != nil {
		return nil, fmt.Errorf("clickhouse job cost estimate scan: %w", err)
	}
	if sampleCount == 0 {
		return nil, nil //nolint:nilnil // No samples is no estimate; the caller tests for nil.
	}

	return &domain.JobCostEstimate{
		JobID:           jobID,
		AvgCostMicrousd: int64(avgCost),
		SampleCount:     sampleCount,
		UpdatedAt:       time.Now(),
	}, nil
}
