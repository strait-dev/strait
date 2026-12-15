package store

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// CostAnalytics holds aggregated cost data for a project over a time range.
type CostAnalytics struct {
	TotalSpendMicrousd int64       `json:"total_spend_microusd"`
	RunCount           int         `json:"run_count"`
	ByJob              []CostByJob `json:"by_job"`

	ReportedCostMicrousd int64 `json:"reported_cost_microusd" doc:"What runs reported they spent themselves. It is never charged for and is not part of total_spend_microusd."`
}

// CostByJob breaks down cost by job.
type CostByJob struct {
	JobID        string `json:"job_id"`
	JobSlug      string `json:"job_slug"`
	CostMicrousd int64  `json:"cost_microusd"`
	RunCount     int    `json:"run_count"`
}

// CostTrendPoint is a single data point in a cost time-series.
type CostTrendPoint struct {
	Period        string `json:"period"`
	SpendMicrousd int64  `json:"spend_microusd"`
	RunCount      int    `json:"run_count"`

	ReportedCostMicrousd int64 `json:"reported_cost_microusd" doc:"What runs reported they spent themselves in the period. It is never charged for and is not part of spend_microusd."`
}

// TopCostItem represents a top-cost entity (job, etc).
type TopCostItem struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	ItemType     string `json:"item_type"`
	CostMicrousd int64  `json:"cost_microusd"`
	RunCount     int    `json:"run_count"`
}

// isShortPeriod returns true when the time range is 24 hours or less,
// indicating we should query live tables instead of materialized ones.
func isShortPeriod(from, to time.Time) bool {
	return to.Sub(from) <= 24*time.Hour
}

// GetCostAnalytics returns aggregated cost data for a project over a time range.
// GetCostAnalyticsScoped reports the cost of the project's runs. A soft-deleted project reports none.
func (q *Queries) GetCostAnalyticsScoped(ctx context.Context, scope ProjectScope, from, to time.Time) (*CostAnalytics, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCostAnalyticsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get cost analytics: %w", err)
	}
	result := &CostAnalytics{
		ByJob: make([]CostByJob, 0),
	}
	live, err := q.getProjectIsLive(ctx, projectID)
	if err != nil {
		return nil, fmt.Errorf("get cost analytics: %w", err)
	}
	if !live {
		return result, nil
	}

	if isShortPeriod(from, to) {
		return q.getCostAnalyticsLive(ctx, projectID, from, to, result)
	}
	return q.getCostAnalyticsMaterialized(ctx, projectID, from, to, result)
}

func (q *Queries) getCostAnalyticsLive(ctx context.Context, projectID string, from, to time.Time, result *CostAnalytics) (*CostAnalytics, error) {
	totalsQuery := `
		SELECT COALESCE(SUM(compute_cost_microusd), 0),
		       COALESCE(SUM(run_count), 0),
		       COALESCE(SUM(reported_cost_microusd), 0)
		FROM cost_stats_hourly
		WHERE project_id = $1 AND hour >= $2 AND hour < $3`
	if err := q.db.QueryRow(ctx, totalsQuery, projectID, from, to).Scan(
		&result.TotalSpendMicrousd, &result.RunCount, &result.ReportedCostMicrousd,
	); err != nil {
		return nil, fmt.Errorf("cost analytics launch totals: %w", err)
	}
	if result.RunCount == 0 {
		// run-kinds: job, workflow, agent, external. It finds runs by index_state.
		runCountQuery := `
			SELECT COUNT(*)::bigint
			FROM runs
			WHERE project_id = $1 AND index_state IN ` + RunCalledIndexStates + `
			  AND created_at >= $2 AND created_at < $3`
		var runCount int64
		if err := q.db.QueryRow(ctx, runCountQuery, projectID, from, to).Scan(&runCount); err != nil {
			return nil, fmt.Errorf("cost analytics launch run count: %w", err)
		}
		result.RunCount = int(runCount)
	}

	// By job breakdown.
	jobQuery := `
		SELECT jr.definition_id,
		       COALESCE(j.slug, jr.definition_id::text),
		       0::bigint,
		       COUNT(DISTINCT jr.id)
		FROM runs jr
		LEFT JOIN jobs j ON j.id = jr.definition_id
		WHERE jr.project_id = $1 AND jr.kind <> 'pipeline' AND jr.created_at >= $2 AND jr.created_at < $3
		GROUP BY jr.definition_id, j.slug
		ORDER BY COUNT(DISTINCT jr.id) DESC`
	jobRows, err := q.db.Query(ctx, jobQuery, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("cost analytics by job: %w", err)
	}
	defer jobRows.Close()
	for jobRows.Next() {
		var j CostByJob
		if err := jobRows.Scan(&j.JobID, &j.JobSlug, &j.CostMicrousd, &j.RunCount); err != nil {
			return nil, fmt.Errorf("cost analytics by job scan: %w", err)
		}
		result.ByJob = append(result.ByJob, j)
	}
	if err := jobRows.Err(); err != nil {
		return nil, fmt.Errorf("cost analytics by job rows: %w", err)
	}

	return result, nil
}

func (q *Queries) getCostAnalyticsMaterialized(ctx context.Context, projectID string, from, to time.Time, result *CostAnalytics) (*CostAnalytics, error) {
	totalsQuery := `
		SELECT COALESCE(SUM(compute_cost_microusd), 0),
		       COALESCE(SUM(run_count), 0),
		       COALESCE(SUM(reported_cost_microusd), 0)
		FROM cost_stats_hourly
		WHERE project_id = $1 AND hour >= $2 AND hour < $3`
	if err := q.db.QueryRow(ctx, totalsQuery, projectID, from, to).Scan(
		&result.TotalSpendMicrousd, &result.RunCount, &result.ReportedCostMicrousd,
	); err != nil {
		return nil, fmt.Errorf("materialized cost analytics totals: %w", err)
	}

	jobQuery := `
		SELECT jr.definition_id,
		       COALESCE(j.slug, jr.definition_id::text),
		       0::bigint,
		       COUNT(DISTINCT jr.id)
		FROM runs jr
		LEFT JOIN jobs j ON j.id = jr.definition_id
		WHERE jr.project_id = $1 AND jr.kind <> 'pipeline' AND jr.created_at >= $2 AND jr.created_at < $3
		GROUP BY jr.definition_id, j.slug
		ORDER BY COUNT(DISTINCT jr.id) DESC`
	jobRows, err := q.db.Query(ctx, jobQuery, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("materialized cost analytics by job: %w", err)
	}
	defer jobRows.Close()
	for jobRows.Next() {
		var j CostByJob
		if err := jobRows.Scan(&j.JobID, &j.JobSlug, &j.CostMicrousd, &j.RunCount); err != nil {
			return nil, fmt.Errorf("materialized cost analytics by job scan: %w", err)
		}
		result.ByJob = append(result.ByJob, j)
	}
	if err := jobRows.Err(); err != nil {
		return nil, fmt.Errorf("materialized cost analytics by job rows: %w", err)
	}

	return result, nil
}

// ReportedCostPoint is what a project's runs reported they spent in one hour or day.
type ReportedCostPoint struct {
	Period   time.Time
	MicroUSD int64
}

// GetReportedCostByPeriod returns the reported cost between from and to by UTC hour, or by
// UTC day. Periods with none are left out. It serves analytics backends that hold no
// reported cost of their own.
func (q *Queries) GetReportedCostByPeriod(ctx context.Context, scope ProjectScope, from, to time.Time, daily bool) ([]ReportedCostPoint, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetReportedCostByPeriod")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get reported cost: %w", err)
	}
	unit := "hour"
	if daily {
		unit = "day"
	}
	rows, err := q.db.Query(ctx, `
		SELECT date_trunc($4, hour, 'UTC') AS period, SUM(reported_cost_microusd)::bigint
		FROM cost_stats_hourly
		WHERE project_id = $1 AND hour >= $2 AND hour < $3 AND reported_cost_microusd > 0
		GROUP BY period
		ORDER BY period`, projectID, from, to, unit)
	if err != nil {
		return nil, fmt.Errorf("get reported cost: %w", err)
	}
	defer rows.Close()

	var points []ReportedCostPoint
	for rows.Next() {
		var point ReportedCostPoint
		if err := rows.Scan(&point.Period, &point.MicroUSD); err != nil {
			return nil, fmt.Errorf("get reported cost: %w", err)
		}
		points = append(points, point)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get reported cost: %w", err)
	}
	return points, nil
}

// GetCostTrends returns a time-series of cost data points.
// Short periods (<=24h) group by hour from live data; longer periods aggregate
// cost_stats_hourly by day.
// GetCostTrendsScoped reports the cost of the project's runs by period. A soft-deleted project
// reports none.
func (q *Queries) GetCostTrendsScoped(ctx context.Context, scope ProjectScope, from, to time.Time) ([]CostTrendPoint, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCostTrendsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get cost trends: %w", err)
	}
	live, err := q.getProjectIsLive(ctx, projectID)
	if err != nil {
		return nil, fmt.Errorf("get cost trends: %w", err)
	}
	if !live {
		return []CostTrendPoint{}, nil
	}

	if isShortPeriod(from, to) {
		return q.getCostTrendsLive(ctx, projectID, from, to)
	}
	return q.getCostTrendsMaterialized(ctx, projectID, from, to)
}

func (q *Queries) getCostTrendsLive(ctx context.Context, projectID string, from, to time.Time) ([]CostTrendPoint, error) {
	// A run can report in an hour in which none was created, so neither side leads.
	query := `
		WITH created AS (
			SELECT date_trunc('hour', jr.created_at) AS period, COUNT(DISTINCT jr.id) AS run_count
			FROM runs jr
			WHERE jr.project_id = $1 AND jr.kind <> 'pipeline' AND jr.created_at >= $2 AND jr.created_at < $3
			GROUP BY date_trunc('hour', jr.created_at)
		), reported AS (
			SELECT hour AS period, reported_cost_microusd AS amount
			FROM cost_stats_hourly
			WHERE project_id = $1 AND hour >= $2 AND hour < $3 AND reported_cost_microusd > 0
		)
		SELECT period, 0::BIGINT, COALESCE(created.run_count, 0), COALESCE(reported.amount, 0)
		FROM created FULL OUTER JOIN reported USING (period)
		ORDER BY period`

	rows, err := q.db.Query(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("cost trends live: %w", err)
	}
	defer rows.Close()

	points := make([]CostTrendPoint, 0)
	for rows.Next() {
		var p CostTrendPoint
		var period time.Time
		if err := rows.Scan(&period, &p.SpendMicrousd, &p.RunCount, &p.ReportedCostMicrousd); err != nil {
			return nil, fmt.Errorf("cost trends live scan: %w", err)
		}
		p.Period = period.Format(time.RFC3339)
		points = append(points, p)
	}
	return points, rows.Err()
}

func (q *Queries) getCostTrendsMaterialized(ctx context.Context, projectID string, from, to time.Time) ([]CostTrendPoint, error) {
	query := `
		SELECT date_trunc('day', hour) AS period,
		       COALESCE(SUM(compute_cost_microusd), 0),
		       COALESCE(SUM(run_count), 0),
		       COALESCE(SUM(reported_cost_microusd), 0)
		FROM cost_stats_hourly
		WHERE project_id = $1 AND hour >= $2 AND hour < $3
		GROUP BY date_trunc('day', hour)
		ORDER BY period`

	rows, err := q.db.Query(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("cost trends materialized: %w", err)
	}
	defer rows.Close()

	points := make([]CostTrendPoint, 0)
	for rows.Next() {
		var p CostTrendPoint
		var period time.Time
		if err := rows.Scan(&period, &p.SpendMicrousd, &p.RunCount, &p.ReportedCostMicrousd); err != nil {
			return nil, fmt.Errorf("cost trends materialized scan: %w", err)
		}
		p.Period = period.Format(time.RFC3339)
		points = append(points, p)
	}
	return points, rows.Err()
}

// GetTopCostsScoped ranks the project's jobs by what their runs were charged in
// [from, to). Cost a run reported about itself is not part of it, and a
// soft-deleted project reports none.
func (q *Queries) GetTopCostsScoped(ctx context.Context, scope ProjectScope, from, to time.Time, limit int) ([]TopCostItem, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetTopCostsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get top costs: %w", err)
	}
	items := make([]TopCostItem, 0)
	live, err := q.getProjectIsLive(ctx, projectID)
	if err != nil {
		return nil, fmt.Errorf("get top costs: %w", err)
	}
	if !live {
		return items, nil
	}

	query := `
		SELECT e.job_id,
		       COALESCE(j.slug, e.job_id::text),
		       SUM(e.compute_cost_microusd)::bigint AS cost,
		       COUNT(DISTINCT e.run_id) AS run_count
		FROM billing_cost_events e
		LEFT JOIN jobs j ON j.id = e.job_id AND j.project_id = e.project_id
		WHERE e.project_id = $1 AND e.created_at >= $2 AND e.created_at < $3
		  AND e.dispatch_mode <> $4 AND e.job_id IS NOT NULL
		GROUP BY e.job_id, j.slug
		ORDER BY cost DESC, run_count DESC, e.job_id
		LIMIT $5`
	rows, err := q.db.Query(ctx, query, projectID, from, to, domain.CostExecutionModeReported, limit)
	if err != nil {
		return nil, fmt.Errorf("get top costs: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		item := TopCostItem{ItemType: "job"}
		if err := rows.Scan(&item.ID, &item.Name, &item.CostMicrousd, &item.RunCount); err != nil {
			return nil, fmt.Errorf("get top costs scan: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get top costs rows: %w", err)
	}
	return items, nil
}

// AggregateCostStatsHourly materializes cost data for a given hour into cost_stats_hourly.
// The LATERAL subquery correlates on c.project_id = jr.project_id, so each
// project gets its own compute cost sum. The GROUP BY jr.project_id, cu.compute_cost
// deduplicates correctly because cu.compute_cost is deterministic per project per hour.
func (q *Queries) AggregateCostStatsHourly(ctx context.Context, hour time.Time) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AggregateCostStatsHourly")
	defer span.End()

	hour = hour.Truncate(time.Hour)
	nextHour := hour.Add(time.Hour)

	query := `
		INSERT INTO cost_stats_hourly (project_id, hour, usage_cost_microusd, compute_cost_microusd, run_count, reported_cost_microusd)
		SELECT
			b.project_id,
			$1 AS hour,
			0 AS usage_cost_microusd,
			COALESCE(SUM(b.compute_cost_microusd) FILTER (WHERE b.dispatch_mode <> $3), 0) AS compute_cost_microusd,
			COUNT(*) FILTER (WHERE b.dispatch_mode <> $3) AS run_count,
			COALESCE(SUM(b.compute_cost_microusd) FILTER (WHERE b.dispatch_mode = $3), 0) AS reported_cost_microusd
		FROM billing_cost_events b
		WHERE b.created_at >= $1 AND b.created_at < $2
		GROUP BY b.project_id
		ON CONFLICT (project_id, hour) DO UPDATE SET
			usage_cost_microusd = EXCLUDED.usage_cost_microusd,
			compute_cost_microusd = EXCLUDED.compute_cost_microusd,
			run_count = EXCLUDED.run_count,
			reported_cost_microusd = EXCLUDED.reported_cost_microusd`

	_, err := q.db.Exec(ctx, query, hour, nextHour, domain.CostExecutionModeReported)
	if err != nil {
		return fmt.Errorf("aggregate cost stats hourly: %w", err)
	}
	return nil
}

// CostOutlier represents a run whose cost significantly exceeds the average for its job.
type CostOutlier struct {
	RunID           string  `json:"run_id"`
	JobID           string  `json:"job_id"`
	CostMicrousd    int64   `json:"cost_microusd"`
	AvgCostMicrousd float64 `json:"avg_cost_microusd"`
	StddevMicrousd  float64 `json:"stddev_cost_microusd"`
	DeviationsAbove float64 `json:"deviations_above_avg"`
}

// maxCostOutliers bounds one outlier report.
const maxCostOutliers = 100

// GetCostOutliersScoped finds the project's runs charged more than threshold
// standard deviations above the average of their job's runs in [from, to). A job
// whose runs all cost the same has no outlier. Cost a run reported about itself
// is not part of it, and a soft-deleted project reports none.
func (q *Queries) GetCostOutliersScoped(ctx context.Context, scope ProjectScope, from, to time.Time, threshold float64) ([]CostOutlier, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetCostOutliersScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get cost outliers: %w", err)
	}
	outliers := make([]CostOutlier, 0)
	live, err := q.getProjectIsLive(ctx, projectID)
	if err != nil {
		return nil, fmt.Errorf("get cost outliers: %w", err)
	}
	if !live {
		return outliers, nil
	}

	query := `
		WITH run_costs AS (
			SELECT run_id, job_id, SUM(compute_cost_microusd)::bigint AS cost
			FROM billing_cost_events
			WHERE project_id = $1 AND created_at >= $2 AND created_at < $3
			  AND dispatch_mode <> $4 AND run_id IS NOT NULL AND job_id IS NOT NULL
			GROUP BY run_id, job_id
		), job_costs AS (
			SELECT job_id, AVG(cost)::float8 AS avg_cost, STDDEV_POP(cost)::float8 AS stddev_cost
			FROM run_costs
			GROUP BY job_id
			HAVING STDDEV_POP(cost) > 0
		)
		SELECT r.run_id, r.job_id, r.cost, s.avg_cost, s.stddev_cost,
		       (r.cost - s.avg_cost) / s.stddev_cost AS deviations
		FROM run_costs r
		JOIN job_costs s ON s.job_id = r.job_id
		WHERE r.cost > s.avg_cost + $5::float8 * s.stddev_cost
		ORDER BY deviations DESC, r.run_id
		LIMIT $6`
	rows, err := q.db.Query(ctx, query, projectID, from, to, domain.CostExecutionModeReported, threshold, maxCostOutliers)
	if err != nil {
		return nil, fmt.Errorf("get cost outliers: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var o CostOutlier
		if err := rows.Scan(&o.RunID, &o.JobID, &o.CostMicrousd, &o.AvgCostMicrousd, &o.StddevMicrousd, &o.DeviationsAbove); err != nil {
			return nil, fmt.Errorf("get cost outliers scan: %w", err)
		}
		outliers = append(outliers, o)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get cost outliers rows: %w", err)
	}
	return outliers, nil
}
