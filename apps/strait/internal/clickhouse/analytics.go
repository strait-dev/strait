package clickhouse

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"strait/internal/httputil"
	"strait/internal/store"
)

const (
	truncHour  = "toStartOfHour"
	truncDay   = "toStartOfDay"
	bucketHour = "hour"

	// runFailed picks the runs that count as failed. A run that used up its attempts ends as a dead letter, and it is as
	// failed as one that was not retried.
	runFailed = "IN ('failed', 'dead_letter')"
)

// LiveCounter counts what is true now and is never exported: the jobs of a project and its waiting runs. Postgres holds
// them.
type LiveCounter interface {
	CountJobs(ctx context.Context, projectID string) (total, active int, err error)
	QueueDepth(ctx context.Context, projectID string) (int, error)
}

// AnalyticsStore answers analytics reads from ClickHouse. It has no other source: a read that ClickHouse does not answer
// returns ErrUnavailable or ErrQueryTimeout.
type AnalyticsStore struct {
	client  *Client
	live    LiveCounter
	timeout time.Duration
}

// NewAnalyticsStore makes the store. The client need not have connected: each read asks the server.
func NewAnalyticsStore(client *Client, live LiveCounter) *AnalyticsStore {
	return &AnalyticsStore{client: client, live: live, timeout: readTimeout}
}

// GetPerformanceAnalytics returns run performance data from ClickHouse with
// live health data from Postgres.
func (s *AnalyticsStore) GetPerformanceAnalytics(ctx context.Context, projectID string, periodHours int) (*store.PerformanceAnalytics, error) {
	ctx, cancel := s.limited(ctx)
	defer cancel()

	since := time.Now().Add(-time.Duration(periodHours) * time.Hour)
	result := &store.PerformanceAnalytics{
		Throughput: store.ThroughputStats{PeriodHours: periodHours},
	}

	jobs, err := s.slowestJobs(ctx, projectID, since)
	if err != nil {
		return nil, err
	}
	result.SlowestJobs = jobs
	if err := s.scanThroughput(ctx, projectID, since, &result.Throughput); err != nil {
		return nil, err
	}
	if err := s.scanHealth(ctx, projectID, since, &result.HealthSummary); err != nil {
		return nil, err
	}

	if s.live != nil {
		total, active, err := s.live.CountJobs(ctx, projectID)
		if err != nil {
			return nil, fmt.Errorf("clickhouse analytics count jobs: %w", err)
		}
		result.HealthSummary.TotalJobs = total
		result.HealthSummary.ActiveJobs = active

		depth, err := s.live.QueueDepth(ctx, projectID)
		if err != nil {
			return nil, fmt.Errorf("clickhouse analytics queue depth: %w", err)
		}
		result.HealthSummary.QueueDepth = depth
	}

	return result, nil
}

// GetCostAnalytics returns aggregated cost data from ClickHouse.
func (s *AnalyticsStore) GetCostAnalytics(ctx context.Context, projectID string, from, to time.Time) (*store.CostAnalytics, error) {
	ctx, cancel := s.limited(ctx)
	defer cancel()
	result := &store.CostAnalytics{}

	usageQuery := `
		SELECT coalesce(sum(compute_cost_microusd), 0),
			coalesce(sum(cost_microusd), 0),
			count()
		FROM run_analytics
		WHERE project_id = ? AND created_at >= ? AND created_at < ?`
	usageRow, err := s.queryRow(ctx, usageQuery, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse cost analytics launch totals: %w", err)
	}
	if err := usageRow.Scan(
		&result.TotalSpendMicrousd,
		&result.ReportedCostMicrousd,
		&result.RunCount,
	); err != nil {
		return nil, fmt.Errorf("clickhouse cost analytics launch totals: %w", err)
	}

	byJob, err := s.costByJob(ctx, projectID, from, to)
	if err != nil {
		return nil, err
	}
	result.ByJob = byJob

	return result, nil
}

// isShortPeriod returns true when the time range is 24 hours or less.
func isShortPeriod(from, to time.Time) bool {
	return to.Sub(from) <= 24*time.Hour
}

// GetCostTrends returns the cost by hour of a window of a day or less, and by UTC day of a longer one. Reported cost
// counts in the period its run was created in, once the run has ended.
func (s *AnalyticsStore) GetCostTrends(ctx context.Context, projectID string, from, to time.Time) ([]store.CostTrendPoint, error) {
	query := `
		SELECT toStartOfHour(created_at, 'UTC') AS period,
			sum(compute_cost_microusd),
			sum(cost_microusd),
			count()
		FROM run_analytics
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY period
		ORDER BY period`
	args := []any{projectID, from, to}
	if !isShortPeriod(from, to) {
		query = `
		SELECT toDateTime(date, 'UTC') AS period,
			sum(compute),
			sum(reported),
			sum(runs)
		FROM (
			SELECT day AS date, compute_cost_microusd AS compute, toInt64(0) AS reported, run_count AS runs
			FROM cost_daily
			WHERE project_id = ? AND day >= ? AND day < ?
			UNION ALL
			SELECT day AS date, toInt64(0) AS compute, total_cost_microusd AS reported, toUInt64(0) AS runs
			FROM run_stats_daily
			WHERE project_id = ? AND day >= ? AND day < ?
			UNION ALL
			SELECT toDate(created_at, 'UTC') AS date, compute_cost_microusd AS compute, cost_microusd AS reported, toUInt64(1) AS runs
			FROM run_analytics
			WHERE project_id = ? AND created_at >= ? AND created_at < ? AND NOT (created_at >= ? AND created_at < ?)
		)
		GROUP BY date
		ORDER BY date`
		args = slices.Concat(dailyArgs(projectID, from, to), dailyArgs(projectID, from, to), edgeArgs(projectID, from, to))
	}

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse cost trends: %w", err)
	}
	defer rows.Close()

	points := make([]store.CostTrendPoint, 0)
	for rows.Next() {
		var p store.CostTrendPoint
		var period time.Time
		if err := rows.Scan(&period, &p.SpendMicrousd, &p.ReportedCostMicrousd, &p.RunCount); err != nil {
			return nil, fmt.Errorf("clickhouse cost trends scan: %w", err)
		}
		p.Period = period.Format(time.RFC3339)
		points = append(points, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse cost trends rows: %w", err)
	}
	return points, nil
}

// GetTopCosts returns top-cost entities by recorded compute cost.
func (s *AnalyticsStore) GetTopCosts(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopCostItem, error) {
	query := `
		SELECT ra.job_id,
			coalesce(jm.slug, ra.job_id),
			coalesce(sum(ra.compute_cost_microusd), 0) AS cost,
			count() AS run_count
		FROM run_analytics ra
		LEFT JOIN job_metadata AS jm FINAL ON jm.job_id = ra.job_id AND jm.project_id = ra.project_id
		WHERE ra.project_id = ? AND ra.created_at >= ? AND ra.created_at < ?
		GROUP BY ra.job_id, jm.slug
		ORDER BY cost DESC, run_count DESC
		LIMIT ?`

	rows, err := s.query(ctx, query, projectID, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("clickhouse top costs: %w", err)
	}
	defer rows.Close()

	items := make([]store.TopCostItem, 0, limit)
	for rows.Next() {
		var item store.TopCostItem
		if err := rows.Scan(&item.ID, &item.Name, &item.CostMicrousd, &item.RunCount); err != nil {
			return nil, fmt.Errorf("clickhouse top costs scan: %w", err)
		}
		item.ItemType = "job"
		items = append(items, item)
	}
	return items, rows.Err()
}

// GetCostOutliers finds runs whose total cost exceeds the per-job average by
// more than threshold standard deviations from ClickHouse data.
func (s *AnalyticsStore) GetCostOutliers(ctx context.Context, projectID string, from, to time.Time, threshold float64) ([]store.CostOutlier, error) {
	query := `
		WITH run_costs AS (
			SELECT
				run_id,
				job_id,
				sum(compute_cost_microusd) AS cost_microusd
			FROM run_analytics
			WHERE project_id = ?
				AND created_at >= ?
				AND created_at < ?
			GROUP BY run_id, job_id
		),
		job_stats AS (
			SELECT
				job_id,
				avg(cost_microusd) AS avg_cost,
				stddevPop(cost_microusd) AS stddev_cost
			FROM run_costs
			GROUP BY job_id
			HAVING stddevPop(cost_microusd) > 0
		)
		SELECT
			rc.run_id,
			rc.job_id,
			rc.cost_microusd,
			js.avg_cost,
			js.stddev_cost,
			(rc.cost_microusd - js.avg_cost) / js.stddev_cost AS deviations_above
		FROM run_costs rc
		JOIN job_stats js ON js.job_id = rc.job_id
		WHERE rc.cost_microusd > js.avg_cost + (? * js.stddev_cost)
		ORDER BY deviations_above DESC
		LIMIT 100`

	rows, err := s.query(ctx, query, projectID, from, to, threshold)
	if err != nil {
		return nil, fmt.Errorf("clickhouse cost outliers: %w", err)
	}
	defer rows.Close()

	outliers := make([]store.CostOutlier, 0)
	for rows.Next() {
		var o store.CostOutlier
		if err := rows.Scan(&o.RunID, &o.JobID, &o.CostMicrousd, &o.AvgCostMicrousd, &o.StddevMicrousd, &o.DeviationsAbove); err != nil {
			return nil, fmt.Errorf("clickhouse cost outliers scan: %w", err)
		}
		outliers = append(outliers, o)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse cost outliers rows: %w", err)
	}

	return outliers, nil
}

// GetApprovalStats returns aggregate approval statistics from ClickHouse.
func (s *AnalyticsStore) GetApprovalStats(ctx context.Context, projectID string, from, to time.Time) (*store.ApprovalStats, error) {
	// The table has a row for each state an approval reached, and the relay can
	// write one again, so approvals are counted by id. An average of no rows is
	// not a number, which no response can carry.
	query := `
		SELECT
			uniqExact(approval_id) AS total_requested,
			uniqExactIf(approval_id, status = 'approved') AS total_approved,
			uniqExactIf(approval_id, status IN ('expired', 'timed_out')) AS total_timed_out,
			uniqExact(approval_id) - uniqExactIf(approval_id, status != 'pending') AS total_pending,
			ifNotFinite(
				avgIf(
					dateDiff('second', requested_at, approved_at),
					status = 'approved' AND approved_at IS NOT NULL
				), 0
			) AS avg_approval_time_secs
		FROM pipeline_approval_events
		WHERE project_id = ?
			AND requested_at >= ?
			AND requested_at < ?`

	var stats store.ApprovalStats
	approvalRow, err := s.queryRow(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse approval stats: %w", err)
	}
	if err := approvalRow.Scan(
		&stats.TotalRequested,
		&stats.TotalApproved,
		&stats.TotalTimedOut,
		&stats.TotalPending,
		&stats.AvgApprovalTimeSecs,
	); err != nil {
		return nil, fmt.Errorf("clickhouse approval stats: %w", err)
	}

	return &stats, nil
}

// PgHealthAdapter is the LiveCounter over Postgres.
type PgHealthAdapter struct {
	pool store.DBTX
}

// NewPgHealthAdapter creates a LiveCounter that reads db under the read scope of the request, so a pool with
// no free connection refuses the request at once instead of holding it for the time limit of the read.
func NewPgHealthAdapter(db store.DBTX) *PgHealthAdapter {
	return &PgHealthAdapter{pool: store.RouteByContext(db)}
}

func (a *PgHealthAdapter) CountJobs(ctx context.Context, projectID string) (total, active int, err error) {
	err = a.pool.QueryRow(ctx,
		`SELECT
			(SELECT COUNT(*) FROM jobs WHERE project_id = $1),
			(SELECT COUNT(*) FROM jobs WHERE project_id = $1 AND enabled = true)`,
		projectID,
	).Scan(&total, &active)
	if err != nil {
		return 0, 0, fmt.Errorf("count jobs: %w", err)
	}
	return total, active, nil
}

func (a *PgHealthAdapter) QueueDepth(ctx context.Context, projectID string) (int, error) {
	var depth int
	err := a.pool.QueryRow(ctx,
		`SELECT `+store.CountQueuedRunsSQL("$1"),
		projectID,
	).Scan(&depth)
	if err != nil {
		return 0, fmt.Errorf("queue depth: %w", err)
	}
	return depth, nil
}

// GetRunTimeline returns run status counts by hour, or by UTC day.
//
// The daily table counts a dead letter in its total and not as failed, so the read by day takes the dead letters of the
// whole days from the rows. That is right for days stored by an older release too, which a new query of the view is not.
func (s *AnalyticsStore) GetRunTimeline(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.RunTimelineBucket, error) {
	query := `
		SELECT toDateTime(date, 'UTC') AS period,
			sum(completed),
			sum(failed),
			sum(timed_out),
			sum(total)
		FROM (
			SELECT day AS date, completed, failed, timed_out, total
			FROM run_stats_daily
			WHERE project_id = ? AND day >= ? AND day < ?
			UNION ALL
			SELECT toDate(created_at, 'UTC') AS date, toUInt64(status = 'completed') AS completed, toUInt64(status ` + runFailed + `) AS failed,
				toUInt64(status = 'timed_out') AS timed_out, toUInt64(1) AS total
			FROM run_analytics
			WHERE project_id = ? AND created_at >= ? AND created_at < ? AND NOT (created_at >= ? AND created_at < ?)
			UNION ALL
			SELECT toDate(created_at, 'UTC') AS date, toUInt64(0) AS completed, toUInt64(1) AS failed,
				toUInt64(0) AS timed_out, toUInt64(0) AS total
			FROM run_analytics
			WHERE project_id = ? AND created_at >= ? AND created_at < ? AND status = 'dead_letter'
		)
		GROUP BY date
		ORDER BY date`
	first, end := wholeDays(from, to)
	args := slices.Concat(dailyArgs(projectID, from, to), edgeArgs(projectID, from, to), []any{projectID, first, end})
	if bucket == bucketHour {
		query = `
		SELECT toStartOfHour(created_at, 'UTC') AS period,
			countIf(status = 'completed') AS completed,
			countIf(status ` + runFailed + `) AS failed,
			countIf(status = 'timed_out') AS timed_out,
			count() AS total
		FROM run_analytics
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY period
		ORDER BY period`
		args = []any{projectID, from, to}
	}

	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse run timeline: %w", err)
	}
	defer rows.Close()

	result := make([]store.RunTimelineBucket, 0)
	for rows.Next() {
		var b store.RunTimelineBucket
		var period time.Time
		if err := rows.Scan(&period, &b.Completed, &b.Failed, &b.TimedOut, &b.Total); err != nil {
			return nil, fmt.Errorf("clickhouse run timeline scan: %w", err)
		}
		b.Period = period.Format(time.RFC3339)
		result = append(result, b)
	}
	return result, rows.Err()
}

// Run Analytics.

// GetRunDurationDistribution returns runs bucketed by duration range.
func (s *AnalyticsStore) GetRunDurationDistribution(ctx context.Context, projectID string, from, to time.Time) ([]store.RunDurationBucket, error) {
	query := `
		SELECT
			multiIf(
				duration_ms < 1000, '<1s',
				duration_ms < 5000, '1-5s',
				duration_ms < 30000, '5-30s',
				duration_ms < 60000, '30-60s',
				'>60s'
			) AS range,
			count() AS count
		FROM run_analytics
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY range
		ORDER BY min(duration_ms)`

	rows, err := s.query(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse duration distribution: %w", err)
	}
	defer rows.Close()

	buckets := make([]store.RunDurationBucket, 0)
	var total int
	for rows.Next() {
		var b store.RunDurationBucket
		if err := rows.Scan(&b.Range, &b.Count); err != nil {
			return nil, fmt.Errorf("clickhouse duration distribution scan: %w", err)
		}
		total += b.Count
		buckets = append(buckets, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse duration distribution rows: %w", err)
	}

	for i := range buckets {
		if total > 0 {
			buckets[i].Pct = float64(buckets[i].Count) / float64(total) * 100
		}
	}
	return buckets, nil
}

// GetRunFailureReasons returns top failure messages from run events. A state
// change is left out: its message only names the state the run moved to.
func (s *AnalyticsStore) GetRunFailureReasons(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.RunFailureReason, error) {
	query := `
		SELECT message_class,
			count() AS count,
			max(created_at) AS last_seen,
			any(run_id) AS example_run_id
		FROM run_events
		WHERE project_id = ? AND level = 'error' AND event_type != 'state_changed'
			AND created_at >= ? AND created_at < ?
		GROUP BY message_class
		ORDER BY count DESC
		LIMIT ?`

	rows, err := s.query(ctx, query, projectID, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("clickhouse failure reasons: %w", err)
	}
	defer rows.Close()

	totals := failureTotals{byReason: make(map[string]*failureTotal)}
	for rows.Next() {
		var rawMessage string
		var count int
		var lastSeen time.Time
		var exampleRunID string
		if err := rows.Scan(&rawMessage, &count, &lastSeen, &exampleRunID); err != nil {
			return nil, fmt.Errorf("clickhouse failure reasons scan: %w", err)
		}
		totals.add(safeRunFailureReason(rawMessage), count, lastSeen, exampleRunID)
	}
	return totals.sorted(), rows.Err()
}

type failureTotal struct {
	reason   store.RunFailureReason
	lastSeen time.Time
}

// failureTotals merges the message classes that read as the same reason.
type failureTotals struct {
	byReason map[string]*failureTotal
	order    []string
}

// add counts one message class. The newest one seen names the example run.
func (t *failureTotals) add(reason string, count int, lastSeen time.Time, exampleRunID string) {
	agg, ok := t.byReason[reason]
	if !ok {
		agg = &failureTotal{
			reason: store.RunFailureReason{
				Message:      reason,
				ExampleRunID: exampleRunID,
			},
			lastSeen: lastSeen,
		}
		t.byReason[reason] = agg
		t.order = append(t.order, reason)
	}
	agg.reason.Count += count
	if lastSeen.After(agg.lastSeen) || agg.reason.LastSeen == "" {
		agg.lastSeen = lastSeen
		agg.reason.LastSeen = lastSeen.Format(time.RFC3339)
		agg.reason.ExampleRunID = exampleRunID
	}
}

// sorted returns the reasons by count, ties in the order first seen.
func (t *failureTotals) sorted() []store.RunFailureReason {
	result := make([]store.RunFailureReason, 0, len(t.order))
	for _, reason := range t.order {
		result = append(result, t.byReason[reason].reason) //nolint:nilaway // order holds only keys of byReason
	}
	sort.SliceStable(result, func(i, j int) bool {
		return result[i].Count > result[j].Count
	})
	return result
}

// GetRunSummary returns aggregate run statistics.
//
// The percentiles use a t-digest, not quantile(): quantile() keeps a sample of 8,192 values, which puts the p95 of a
// long-tailed run set about 3% from the true value, past the 2% the dashboard promises (INS-093).
func (s *AnalyticsStore) GetRunSummary(ctx context.Context, projectID string, from, to time.Time) (*store.RunSummary, error) {
	query := `
		SELECT
			count() AS total,
			countIf(status = 'completed') AS completed,
			countIf(status ` + runFailed + `) AS failed,
			countIf(status = 'timed_out') AS timed_out,
			CASE WHEN count() > 0
				THEN countIf(status = 'completed') / count()
				ELSE 0
			END AS success_rate,
			ifNotFinite(avg(duration_ms), 0) AS avg_duration_ms,
			ifNotFinite(quantileTDigest(0.95)(duration_ms), 0) AS p95_duration_ms,
			ifNotFinite(quantileTDigest(0.99)(duration_ms), 0) AS p99_duration_ms
		FROM run_analytics
		WHERE project_id = ? AND created_at >= ? AND created_at < ?`

	var summary store.RunSummary
	summaryRow, err := s.queryRow(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse run summary: %w", err)
	}
	if err := summaryRow.Scan(
		&summary.Total, &summary.Completed, &summary.Failed, &summary.TimedOut,
		&summary.SuccessRate, &summary.AvgDurationMs, &summary.P95DurationMs, &summary.P99DurationMs,
	); err != nil {
		return nil, fmt.Errorf("clickhouse run summary: %w", err)
	}
	return &summary, nil
}

//nolint:cyclop,gocyclo // one case per failure class
func safeRunFailureReason(message string) string {
	normalized := strings.ToLower(strings.TrimSpace(message))
	if normalized == "" {
		return "unknown_error"
	}
	switch {
	case strings.Contains(normalized, "timeout") || strings.Contains(normalized, "deadline exceeded"):
		return "timeout"
	case strings.Contains(normalized, "context canceled") || strings.Contains(normalized, "context cancelled"):
		return "canceled"
	case strings.Contains(normalized, "rate limit") || strings.Contains(normalized, "too many requests") || strings.Contains(normalized, "status 429"):
		return "rate_limited"
	case strings.Contains(normalized, "dns") ||
		strings.Contains(normalized, "no such host") ||
		strings.Contains(normalized, "connection refused") ||
		strings.Contains(normalized, "connection reset") ||
		strings.Contains(normalized, "network"):
		return "network_error"
	case strings.Contains(normalized, "status 4") || strings.Contains(normalized, "http 4"):
		return "http_client_error"
	case strings.Contains(normalized, "status 5") || strings.Contains(normalized, "http 5"):
		return "http_server_error"
	case strings.Contains(normalized, "panic"):
		return "panic"
	case strings.Contains(normalized, "invalid") || strings.Contains(normalized, "validation"):
		return "validation_error"
	default:
		return "application_error"
	}
}

// GetRunsByTrigger returns run stats grouped by trigger type.
func (s *AnalyticsStore) GetRunsByTrigger(ctx context.Context, projectID string, from, to time.Time) ([]store.RunsByTrigger, error) {
	query := `
		SELECT triggered_by,
			count() AS total,
			countIf(status = 'completed') AS completed,
			countIf(status ` + runFailed + `) AS failed,
			ifNotFinite(avg(duration_ms), 0) AS avg_duration_ms
		FROM run_analytics
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY triggered_by
		ORDER BY total DESC`

	rows, err := s.query(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse runs by trigger: %w", err)
	}
	defer rows.Close()

	result := make([]store.RunsByTrigger, 0)
	for rows.Next() {
		var r store.RunsByTrigger
		if err := rows.Scan(&r.TriggerType, &r.Total, &r.Completed, &r.Failed, &r.AvgDurationMs); err != nil {
			return nil, fmt.Errorf("clickhouse runs by trigger scan: %w", err)
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

// GetJobHistory returns a timeline of run stats for a specific job.
func (s *AnalyticsStore) GetJobHistory(ctx context.Context, projectID, jobID string, from, to time.Time, bucket string) ([]store.JobHistoryBucket, error) {
	truncFn := truncDay
	if bucket == bucketHour {
		truncFn = truncHour
	}

	query := fmt.Sprintf(`
		SELECT %s(created_at, 'UTC') AS period,
			countIf(status = 'completed') AS completed,
			countIf(status `+runFailed+`) AS failed,
			ifNotFinite(avg(duration_ms), 0) AS avg_duration_ms,
			ifNotFinite(quantile(0.95)(duration_ms), 0) AS p95_duration_ms
		FROM run_analytics
		WHERE project_id = ? AND job_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY period
		ORDER BY period`, truncFn)

	rows, err := s.query(ctx, query, projectID, jobID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse job history: %w", err)
	}
	defer rows.Close()

	result := make([]store.JobHistoryBucket, 0)
	for rows.Next() {
		var b store.JobHistoryBucket
		var period time.Time
		if err := rows.Scan(&period, &b.Completed, &b.Failed, &b.AvgDurationMs, &b.P95DurationMs); err != nil {
			return nil, fmt.Errorf("clickhouse job history scan: %w", err)
		}
		b.Period = period.Format(time.RFC3339)
		result = append(result, b)
	}
	return result, rows.Err()
}

// Job Analytics.

// GetJobComparison compares metrics across specified jobs.
func (s *AnalyticsStore) GetJobComparison(ctx context.Context, projectID string, jobIDs []string, from, to time.Time) ([]store.JobComparison, error) {
	query := `
		SELECT ra.job_id,
			COALESCE(jm.slug, ra.job_id) AS slug,
			count() AS total,
			CASE WHEN count() > 0
				THEN countIf(ra.status = 'completed') / count()
				ELSE 0
			END AS success_rate,
			ifNotFinite(avg(ra.duration_ms), 0) AS avg_duration_ms,
			coalesce(sum(ra.compute_cost_microusd), 0) AS cost
		FROM run_analytics ra
		LEFT JOIN job_metadata AS jm FINAL ON jm.job_id = ra.job_id AND jm.project_id = ra.project_id
		WHERE ra.project_id = ? AND ra.job_id IN ? AND ra.created_at >= ? AND ra.created_at < ?
		GROUP BY ra.job_id, jm.slug
		ORDER BY total DESC`

	rows, err := s.query(ctx, query, projectID, jobIDs, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse job comparison: %w", err)
	}
	defer rows.Close()

	result := make([]store.JobComparison, 0)
	for rows.Next() {
		var j store.JobComparison
		if err := rows.Scan(&j.JobID, &j.Slug, &j.Total, &j.SuccessRate, &j.AvgDurationMs, &j.Cost); err != nil {
			return nil, fmt.Errorf("clickhouse job comparison scan: %w", err)
		}
		result = append(result, j)
	}
	return result, rows.Err()
}

// GetJobReliability ranks jobs by failure rate.
func (s *AnalyticsStore) GetJobReliability(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.JobReliability, error) { //nolint:dupl // two reports over different groups; each keeps its columns in view
	query := `
		SELECT ra.job_id,
			COALESCE(jm.slug, ra.job_id) AS slug,
			count() AS total,
			CASE WHEN count() > 0
				THEN countIf(ra.status = 'completed') / count()
				ELSE 0
			END AS success_rate,
			countIf(ra.status ` + runFailed + `) AS failed,
			0 AS consecutive_failures
		FROM run_analytics ra
		LEFT JOIN job_metadata AS jm FINAL ON jm.job_id = ra.job_id AND jm.project_id = ra.project_id
		WHERE ra.project_id = ? AND ra.created_at >= ? AND ra.created_at < ?
		GROUP BY ra.job_id, jm.slug
		HAVING count() >= 5
		ORDER BY success_rate ASC
		LIMIT ?`

	rows, err := s.query(ctx, query, projectID, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("clickhouse job reliability: %w", err)
	}
	defer rows.Close()

	result := make([]store.JobReliability, 0)
	for rows.Next() {
		var j store.JobReliability
		if err := rows.Scan(&j.JobID, &j.Slug, &j.Total, &j.SuccessRate, &j.Failed, &j.ConsecutiveFailures); err != nil {
			return nil, fmt.Errorf("clickhouse job reliability scan: %w", err)
		}
		result = append(result, j)
	}
	return result, rows.Err()
}

// GetRunsByVersion groups run stats by job version.
func (s *AnalyticsStore) GetRunsByVersion(ctx context.Context, projectID, jobID string, from, to time.Time) ([]store.RunsByVersion, error) {
	query := `
		SELECT job_version_id,
			count() AS total,
			countIf(status = 'completed') AS completed,
			countIf(status ` + runFailed + `) AS failed,
			ifNotFinite(avg(duration_ms), 0) AS avg_duration_ms
		FROM run_analytics
		WHERE project_id = ? AND job_id = ? AND created_at >= ? AND created_at < ?
			AND job_version_id != ''
		GROUP BY job_version_id
		ORDER BY total DESC`

	rows, err := s.query(ctx, query, projectID, jobID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse runs by version: %w", err)
	}
	defer rows.Close()

	result := make([]store.RunsByVersion, 0)
	for rows.Next() {
		var r store.RunsByVersion
		if err := rows.Scan(&r.VersionID, &r.Total, &r.Completed, &r.Failed, &r.AvgDurationMs); err != nil {
			return nil, fmt.Errorf("clickhouse runs by version scan: %w", err)
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

// GetJobCostRanking ranks jobs by total cost.
func (s *AnalyticsStore) GetJobCostRanking(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.JobCostRanking, error) {
	query := `
		SELECT ra.job_id,
			COALESCE(jm.slug, ra.job_id) AS slug,
			coalesce(sum(ra.compute_cost_microusd), 0) AS total_cost,
			count() AS run_count,
			CASE WHEN count() > 0
				THEN coalesce(sum(ra.compute_cost_microusd), 0) / count()
				ELSE 0
			END AS avg_cost_per_run
		FROM run_analytics ra
		LEFT JOIN job_metadata AS jm FINAL ON jm.job_id = ra.job_id AND jm.project_id = ra.project_id
		WHERE ra.project_id = ? AND ra.created_at >= ? AND ra.created_at < ?
		GROUP BY ra.job_id, jm.slug
		ORDER BY total_cost DESC, run_count DESC
		LIMIT ?`

	rows, err := s.query(ctx, query, projectID, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("clickhouse job cost ranking: %w", err)
	}
	defer rows.Close()

	result := make([]store.JobCostRanking, 0)
	for rows.Next() {
		var j store.JobCostRanking
		if err := rows.Scan(&j.JobID, &j.Slug, &j.TotalCost, &j.RunCount, &j.AvgCostPerRun); err != nil {
			return nil, fmt.Errorf("clickhouse job cost ranking scan: %w", err)
		}
		result = append(result, j)
	}
	return result, rows.Err()
}

// GetTopFailingJobs returns jobs sorted by failure count.
func (s *AnalyticsStore) GetTopFailingJobs(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopFailingJob, error) { //nolint:dupl // two reports over different groups; each keeps its columns in view
	query := `
		SELECT ra.job_id,
			COALESCE(jm.slug, ra.job_id) AS slug,
			countIf(ra.status ` + runFailed + `) AS failed_count,
			count() AS total,
			CASE WHEN count() > 0
				THEN countIf(ra.status ` + runFailed + `) / count()
				ELSE 0
			END AS failure_rate
		FROM run_analytics ra
		LEFT JOIN job_metadata AS jm FINAL ON jm.job_id = ra.job_id AND jm.project_id = ra.project_id
		WHERE ra.project_id = ? AND ra.created_at >= ? AND ra.created_at < ?
		GROUP BY ra.job_id, jm.slug
		HAVING countIf(ra.status ` + runFailed + `) > 0
		ORDER BY failed_count DESC
		LIMIT ?`

	rows, err := s.query(ctx, query, projectID, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("clickhouse top failing jobs: %w", err)
	}
	defer rows.Close()

	result := make([]store.TopFailingJob, 0)
	for rows.Next() {
		var j store.TopFailingJob
		if err := rows.Scan(&j.JobID, &j.Slug, &j.FailedCount, &j.Total, &j.FailureRate); err != nil {
			return nil, fmt.Errorf("clickhouse top failing jobs scan: %w", err)
		}
		result = append(result, j)
	}
	return result, rows.Err()
}

// GetTagSummary groups run stats by tag key/value pairs.
func (s *AnalyticsStore) GetTagSummary(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TagSummary, error) { //nolint:dupl // two reports over different groups; each keeps its columns in view
	query := `
		SELECT
			tupleElement(kv, 1) AS tag_key,
			tupleElement(kv, 2) AS tag_value,
			count() AS total,
			countIf(status = 'completed') AS completed,
			countIf(status ` + runFailed + `) AS failed,
			ifNotFinite(avg(duration_ms), 0) AS avg_duration_ms
		FROM run_analytics
		ARRAY JOIN JSONExtractKeysAndValues(tags, 'String') AS kv
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
			AND tags != '{}'
		GROUP BY tag_key, tag_value
		ORDER BY total DESC
		LIMIT ?`

	rows, err := s.query(ctx, query, projectID, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("clickhouse tag summary: %w", err)
	}
	defer rows.Close()

	result := make([]store.TagSummary, 0)
	for rows.Next() {
		var t store.TagSummary
		if err := rows.Scan(&t.TagKey, &t.TagValue, &t.Total, &t.Completed, &t.Failed, &t.AvgDurationMs); err != nil {
			return nil, fmt.Errorf("clickhouse tag summary scan: %w", err)
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

// Tag Analytics.

// GetTopFailingTags ranks tags by failure rate.
func (s *AnalyticsStore) GetTopFailingTags(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopFailingTag, error) { //nolint:dupl // two reports over different groups; each keeps its columns in view
	query := `
		SELECT
			tupleElement(kv, 1) AS tag_key,
			tupleElement(kv, 2) AS tag_value,
			countIf(status ` + runFailed + `) AS failed,
			count() AS total,
			CASE WHEN count() > 0
				THEN countIf(status ` + runFailed + `) / count()
				ELSE 0
			END AS failure_rate
		FROM run_analytics
		ARRAY JOIN JSONExtractKeysAndValues(tags, 'String') AS kv
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
			AND tags != '{}'
		GROUP BY tag_key, tag_value
		HAVING countIf(status ` + runFailed + `) > 0
		ORDER BY failed DESC
		LIMIT ?`

	rows, err := s.query(ctx, query, projectID, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("clickhouse top failing tags: %w", err)
	}
	defer rows.Close()

	result := make([]store.TopFailingTag, 0)
	for rows.Next() {
		var t store.TopFailingTag
		if err := rows.Scan(&t.TagKey, &t.TagValue, &t.Failed, &t.Total, &t.FailureRate); err != nil {
			return nil, fmt.Errorf("clickhouse top failing tags scan: %w", err)
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

// GetTagCost groups cost by tag key/value pairs.
func (s *AnalyticsStore) GetTagCost(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TagCost, error) {
	query := `
		SELECT
			tupleElement(kv, 1) AS tag_key,
			tupleElement(kv, 2) AS tag_value,
			coalesce(sum(compute_cost_microusd), 0) AS total_cost,
			count() AS run_count
		FROM run_analytics
		ARRAY JOIN JSONExtractKeysAndValues(tags, 'String') AS kv
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
			AND tags != '{}'
		GROUP BY tag_key, tag_value
		ORDER BY total_cost DESC
		LIMIT ?`

	rows, err := s.query(ctx, query, projectID, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("clickhouse tag cost: %w", err)
	}
	defer rows.Close()

	result := make([]store.TagCost, 0)
	for rows.Next() {
		var t store.TagCost
		if err := rows.Scan(&t.TagKey, &t.TagValue, &t.TotalCost, &t.RunCount); err != nil {
			return nil, fmt.Errorf("clickhouse tag cost scan: %w", err)
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

// GetPipelineStepDurations returns duration stats per pipeline step.
func (s *AnalyticsStore) GetPipelineStepDurations(ctx context.Context, projectID, pipelineID string, from, to time.Time) ([]store.StepDuration, error) {
	query := `
		SELECT step_ref,
			ifNotFinite(avg(duration_ms), 0) AS avg_ms,
			ifNotFinite(quantile(0.95)(duration_ms), 0) AS p95_ms,
			count() AS count,
			CASE WHEN count() > 0
				THEN countIf(status = 'failed') / count()
				ELSE 0
			END AS failure_rate
		FROM pipeline_step_analytics
		WHERE project_id = ? AND pipeline_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY step_ref
		ORDER BY avg_ms DESC`

	rows, err := s.query(ctx, query, projectID, pipelineID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse pipeline step durations: %w", err)
	}
	defer rows.Close()

	result := make([]store.StepDuration, 0)
	for rows.Next() {
		var d store.StepDuration
		if err := rows.Scan(&d.StepRef, &d.AvgMs, &d.P95Ms, &d.Count, &d.FailureRate); err != nil {
			return nil, fmt.Errorf("clickhouse pipeline step durations scan: %w", err)
		}
		result = append(result, d)
	}
	return result, rows.Err()
}

// Pipeline Analytics.

// GetPipelineCompletionRates returns completion counts by time bucket.
func (s *AnalyticsStore) GetPipelineCompletionRates(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.PipelineCompletionBucket, error) { //nolint:dupl // two reports over different tables; each keeps its columns in view
	truncFn := truncDay
	if bucket == bucketHour {
		truncFn = truncHour
	}

	query := fmt.Sprintf(`
		SELECT %s(created_at, 'UTC') AS period,
			countIf(status = 'completed') AS completed,
			countIf(status = 'failed') AS failed,
			countIf(status = 'timed_out') AS timed_out
		FROM pipeline_run_analytics
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY period
		ORDER BY period`, truncFn)

	rows, err := s.query(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse pipeline completion rates: %w", err)
	}
	defer rows.Close()

	result := make([]store.PipelineCompletionBucket, 0)
	for rows.Next() {
		var b store.PipelineCompletionBucket
		var period time.Time
		if err := rows.Scan(&period, &b.Completed, &b.Failed, &b.TimedOut); err != nil {
			return nil, fmt.Errorf("clickhouse pipeline completion rates scan: %w", err)
		}
		b.Period = period.Format(time.RFC3339)
		result = append(result, b)
	}
	return result, rows.Err()
}

// GetPipelineSummary returns aggregate pipeline analytics.
func (s *AnalyticsStore) GetPipelineSummary(ctx context.Context, projectID string, from, to time.Time) (*store.PipelineSummary, error) {
	query := `
		SELECT
			count() AS total,
			countIf(status = 'completed') AS completed,
			countIf(status = 'failed') AS failed,
			CASE WHEN count() > 0
				THEN countIf(status = 'completed') / count()
				ELSE 0
			END AS success_rate,
			ifNotFinite(avg(duration_ms), 0) AS avg_duration_ms
		FROM pipeline_run_analytics
		WHERE project_id = ? AND created_at >= ? AND created_at < ?`

	var summary store.PipelineSummary
	wfRow, err := s.queryRow(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse pipeline summary: %w", err)
	}
	if err := wfRow.Scan(
		&summary.Total, &summary.Completed, &summary.Failed,
		&summary.SuccessRate, &summary.AvgDurationMs,
	); err != nil {
		return nil, fmt.Errorf("clickhouse pipeline summary: %w", err)
	}
	return &summary, nil
}

// GetWebhookDeliveryStats returns delivery stats per webhook URL.
func (s *AnalyticsStore) GetWebhookDeliveryStats(ctx context.Context, projectID string, from, to time.Time) ([]store.WebhookEndpointStats, error) {
	query := `
		SELECT webhook_host,
			count() AS total,
			countIf(status = 'delivered') AS delivered,
			countIf(status = 'failed') AS failed,
			countIf(status = 'dead') AS dead,
			ifNotFinite(avg(duration_ms), 0) AS avg_latency_ms,
			ifNotFinite(quantile(0.95)(duration_ms), 0) AS p95_latency_ms
		FROM webhook_delivery_events
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY webhook_host
		ORDER BY total DESC`

	rows, err := s.query(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse webhook delivery stats: %w", err)
	}
	defer rows.Close()

	result := make([]store.WebhookEndpointStats, 0)
	for rows.Next() {
		var s store.WebhookEndpointStats
		if err := rows.Scan(&s.URL, &s.Total, &s.Delivered, &s.Failed, &s.Dead, &s.AvgLatencyMs, &s.P95LatencyMs); err != nil {
			return nil, fmt.Errorf("clickhouse webhook delivery stats scan: %w", err)
		}
		s.URL = redactWebhookAnalyticsURL(s.URL)
		result = append(result, s)
	}
	return result, rows.Err()
}

// Webhook Analytics.

// GetWebhookEndpointHealth returns per-URL health over time.
func (s *AnalyticsStore) GetWebhookEndpointHealth(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.WebhookHealthBucket, error) {
	truncFn := truncDay
	if bucket == bucketHour {
		truncFn = truncHour
	}

	query := fmt.Sprintf(`
		SELECT webhook_host,
			%s(created_at, 'UTC') AS period,
			CASE WHEN count() > 0
				THEN countIf(status = 'delivered') / count()
				ELSE 0
			END AS success_rate,
			ifNotFinite(avg(duration_ms), 0) AS avg_latency_ms
		FROM webhook_delivery_events
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY webhook_host, period
		ORDER BY webhook_host, period`, truncFn)

	rows, err := s.query(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse webhook endpoint health: %w", err)
	}
	defer rows.Close()

	result := make([]store.WebhookHealthBucket, 0)
	for rows.Next() {
		var b store.WebhookHealthBucket
		var period time.Time
		if err := rows.Scan(&b.URL, &period, &b.SuccessRate, &b.AvgLatencyMs); err != nil {
			return nil, fmt.Errorf("clickhouse webhook endpoint health scan: %w", err)
		}
		b.URL = redactWebhookAnalyticsURL(b.URL)
		b.Period = period.Format(time.RFC3339)
		result = append(result, b)
	}
	return result, rows.Err()
}

// GetTopFailingWebhooks ranks webhook endpoints by failure count.
func (s *AnalyticsStore) GetTopFailingWebhooks(ctx context.Context, projectID string, from, to time.Time, limit int) ([]store.TopFailingEndpoint, error) {
	query := `
		SELECT webhook_host,
			countIf(status = 'failed') AS failed,
			count() AS total,
			CASE WHEN count() > 0
				THEN countIf(status = 'failed') / count()
				ELSE 0
			END AS failure_rate,
			'' AS last_error
		FROM webhook_delivery_events
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY webhook_host
		HAVING countIf(status = 'failed') > 0
		ORDER BY failed DESC
		LIMIT ?`

	rows, err := s.query(ctx, query, projectID, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("clickhouse top failing webhooks: %w", err)
	}
	defer rows.Close()

	result := make([]store.TopFailingEndpoint, 0)
	for rows.Next() {
		var e store.TopFailingEndpoint
		if err := rows.Scan(&e.URL, &e.Failed, &e.Total, &e.FailureRate, &e.LastError); err != nil {
			return nil, fmt.Errorf("clickhouse top failing webhooks scan: %w", err)
		}
		e.URL = redactWebhookAnalyticsURL(e.URL)
		result = append(result, e)
	}
	return result, rows.Err()
}

// GetEventVolume returns event trigger counts by time bucket.
func (s *AnalyticsStore) GetEventVolume(ctx context.Context, projectID string, from, to time.Time, bucket string) ([]store.EventVolumeBucket, error) { //nolint:dupl // two reports over different tables; each keeps its columns in view
	truncFn := truncDay
	if bucket == bucketHour {
		truncFn = truncHour
	}

	query := fmt.Sprintf(`
		SELECT %s(created_at, 'UTC') AS period,
			uniqExactIf(trigger_id, status = 'waiting') AS created,
			uniqExactIf(trigger_id, status = 'received') AS received,
			uniqExactIf(trigger_id, status = 'timed_out') AS timed_out
		FROM event_trigger_events
		WHERE project_id = ? AND created_at >= ? AND created_at < ?
		GROUP BY period
		ORDER BY period`, truncFn)

	rows, err := s.query(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse event volume: %w", err)
	}
	defer rows.Close()

	result := make([]store.EventVolumeBucket, 0)
	for rows.Next() {
		var b store.EventVolumeBucket
		var period time.Time
		if err := rows.Scan(&period, &b.Created, &b.Received, &b.TimedOut); err != nil {
			return nil, fmt.Errorf("clickhouse event volume scan: %w", err)
		}
		b.Period = period.Format(time.RFC3339)
		result = append(result, b)
	}
	return result, rows.Err()
}

func redactWebhookAnalyticsURL(rawURL string) string {
	return httputil.RedactURLForLog(rawURL)
}

// Event Analytics.

// GetEventLatency returns aggregate event wait duration statistics.
func (s *AnalyticsStore) GetEventLatency(ctx context.Context, projectID string, from, to time.Time) (*store.EventLatencyStats, error) {
	// A wait's row can be written twice, so each wait is taken once. An
	// aggregate of no rows is NaN, which a JSON response cannot carry.
	query := `
		SELECT
			ifNotFinite(avg(waited_ms), 0) AS avg_ms,
			ifNotFinite(quantile(0.50)(waited_ms), 0) AS p50_ms,
			ifNotFinite(quantile(0.95)(waited_ms), 0) AS p95_ms,
			ifNotFinite(quantile(0.99)(waited_ms), 0) AS p99_ms,
			count() AS count
		FROM (
			SELECT any(wait_duration_ms) AS waited_ms
			FROM event_trigger_events
			WHERE project_id = ? AND created_at >= ? AND created_at < ?
				AND status = 'received' AND wait_duration_ms > 0
			GROUP BY trigger_id
		)`

	var stats store.EventLatencyStats
	latencyRow, err := s.queryRow(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse event latency: %w", err)
	}
	if err := latencyRow.Scan(
		&stats.AvgMs, &stats.P50Ms, &stats.P95Ms, &stats.P99Ms, &stats.Count,
	); err != nil {
		return nil, fmt.Errorf("clickhouse event latency: %w", err)
	}
	return &stats, nil
}

// GetCostForecast projects future costs based on recent daily rate.
func (s *AnalyticsStore) GetCostForecast(ctx context.Context, projectID string, from, to time.Time) (*store.CostForecast, error) {
	query := `
		WITH daily AS (
			SELECT date, sum(cost) AS daily_cost
			FROM (
				SELECT day AS date, compute_cost_microusd AS cost
				FROM cost_daily
				WHERE project_id = ? AND day >= ? AND day < ?
				UNION ALL
				SELECT toDate(created_at, 'UTC') AS date, compute_cost_microusd AS cost
				FROM run_analytics
				WHERE project_id = ? AND created_at >= ? AND created_at < ? AND NOT (created_at >= ? AND created_at < ?)
			)
			GROUP BY date
			ORDER BY date
		)
		SELECT
			ifNotFinite(avg(daily_cost), 0) AS daily_rate,
			ifNotFinite(avg(daily_cost) * 30, 0) AS projected_monthly,
			ifNotFinite(CASE WHEN count() >= 2
				THEN ((last_value(daily_cost) - first_value(daily_cost)) / greatest(first_value(daily_cost), 1)) * 100
				ELSE 0
			END, 0) AS trend_pct
		FROM daily`

	var forecast store.CostForecast
	forecastRow, err := s.queryRow(ctx, query,
		slices.Concat(dailyArgs(projectID, from, to), edgeArgs(projectID, from, to))...)
	if err != nil {
		return nil, fmt.Errorf("clickhouse cost forecast: %w", err)
	}
	if err := forecastRow.Scan(
		&forecast.DailyRate, &forecast.ProjectedMonthly, &forecast.TrendPct,
	); err != nil {
		return nil, fmt.Errorf("clickhouse cost forecast: %w", err)
	}
	return &forecast, nil
}

// Cost Analytics (new endpoints).

// GetCostByTrigger groups cost by trigger type.
func (s *AnalyticsStore) GetCostByTrigger(ctx context.Context, projectID string, from, to time.Time) ([]store.CostByTrigger, error) {
	query := `
		SELECT ra.triggered_by,
			coalesce(sum(ra.compute_cost_microusd), 0) AS cost,
			count() AS run_count,
			0 AS pct
		FROM run_analytics ra
		WHERE ra.project_id = ? AND ra.created_at >= ? AND ra.created_at < ?
		GROUP BY ra.triggered_by
		ORDER BY cost DESC`

	rows, err := s.query(ctx, query, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse cost by trigger: %w", err)
	}
	defer rows.Close()

	result := make([]store.CostByTrigger, 0)
	var totalCost int64
	for rows.Next() {
		var c store.CostByTrigger
		if err := rows.Scan(&c.Trigger, &c.Cost, &c.RunCount, &c.Pct); err != nil {
			return nil, fmt.Errorf("clickhouse cost by trigger scan: %w", err)
		}
		totalCost += c.Cost
		result = append(result, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse cost by trigger rows: %w", err)
	}

	for i := range result {
		if totalCost > 0 {
			result[i].Pct = float64(result[i].Cost) / float64(totalCost) * 100
		}
	}
	return result, nil
}

// GetPerformanceAnalyticsScoped is GetPerformanceAnalytics for the project of the scope.
func (s *AnalyticsStore) GetPerformanceAnalyticsScoped(ctx context.Context, scope store.ProjectScope, periodHours int) (*store.PerformanceAnalytics, error) {
	return s.GetPerformanceAnalytics(ctx, scope.ProjectID(), periodHours)
}

// The scoped forms of the reads Postgres also serves. ClickHouse holds no row level security, so
// the scope is what names the one project whose rows a query may read.

// GetCostAnalyticsScoped is GetCostAnalytics for the project of the scope.
func (s *AnalyticsStore) GetCostAnalyticsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.CostAnalytics, error) {
	return s.GetCostAnalytics(ctx, scope.ProjectID(), from, to)
}

// GetCostTrendsScoped is GetCostTrends for the project of the scope.
func (s *AnalyticsStore) GetCostTrendsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) ([]store.CostTrendPoint, error) {
	return s.GetCostTrends(ctx, scope.ProjectID(), from, to)
}

// GetTopCostsScoped is GetTopCosts for the project of the scope.
func (s *AnalyticsStore) GetTopCostsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, limit int) ([]store.TopCostItem, error) {
	return s.GetTopCosts(ctx, scope.ProjectID(), from, to, limit)
}

// GetCostOutliersScoped is GetCostOutliers for the project of the scope.
func (s *AnalyticsStore) GetCostOutliersScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, threshold float64) ([]store.CostOutlier, error) {
	return s.GetCostOutliers(ctx, scope.ProjectID(), from, to, threshold)
}

// GetApprovalStatsScoped is GetApprovalStats for the project of the scope.
func (s *AnalyticsStore) GetApprovalStatsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.ApprovalStats, error) {
	return s.GetApprovalStats(ctx, scope.ProjectID(), from, to)
}

func (s *AnalyticsStore) slowestJobs(ctx context.Context, projectID string, since time.Time) ([]store.JobPerformance, error) {
	// Slowest jobs from run_analytics joined with job_metadata for slugs.
	slowestQuery := `
		SELECT ra.job_id,
			COALESCE(jm.slug, ra.job_id) AS job_slug,
			ifNotFinite(avg(ra.duration_ms / 1000.0), 0) AS avg_duration,
			ifNotFinite(quantile(0.95)(ra.duration_ms / 1000.0), 0) AS p95_duration,
			count() AS total_runs,
			countIf(ra.status ` + runFailed + `) AS failed_runs
		FROM run_analytics ra
		LEFT JOIN job_metadata AS jm FINAL ON jm.job_id = ra.job_id AND jm.project_id = ra.project_id
		WHERE ra.project_id = ?
			AND ra.created_at >= ?
			AND ra.duration_ms > 0
		GROUP BY ra.job_id, jm.slug
		HAVING count() >= 5
		ORDER BY avg_duration DESC
		LIMIT 10`

	jobs := make([]store.JobPerformance, 0, 10)
	rows, err := s.query(ctx, slowestQuery, projectID, since)
	if err != nil {
		return nil, fmt.Errorf("clickhouse analytics slowest jobs: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var jp store.JobPerformance
		if err := rows.Scan(&jp.JobID, &jp.JobSlug, &jp.AvgDurationSecs, &jp.P95DurationSecs, &jp.TotalRuns, &jp.FailedRuns); err != nil {
			return nil, fmt.Errorf("clickhouse analytics slowest jobs scan: %w", err)
		}
		jobs = append(jobs, jp)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse analytics slowest jobs rows: %w", err)
	}
	return jobs, nil
}

// scanThroughput fills the counts of stats and leaves its period alone.
func (s *AnalyticsStore) scanThroughput(ctx context.Context, projectID string, since time.Time, stats *store.ThroughputStats) error {
	// Throughput from run_analytics.
	throughputQuery := `
		SELECT
			countIf(status = 'completed') AS completed,
			countIf(status ` + runFailed + `) AS failed,
			countIf(status = 'timed_out') AS timed_out,
			countIf(status = 'canceled') AS canceled
		FROM run_analytics
		WHERE project_id = ? AND created_at >= ?`

	throughputRow, err := s.queryRow(ctx, throughputQuery, projectID, since)
	if err != nil {
		return fmt.Errorf("clickhouse analytics throughput: %w", err)
	}
	if err := throughputRow.Scan(
		&stats.Completed,
		&stats.Failed,
		&stats.TimedOut,
		&stats.Canceled,
	); err != nil {
		return fmt.Errorf("clickhouse analytics throughput: %w", err)
	}
	return nil
}

// scanHealth fills the part of the health summary ClickHouse holds.
func (s *AnalyticsStore) scanHealth(ctx context.Context, projectID string, since time.Time, summary *store.HealthSummary) error {
	healthQuery := `
		SELECT
			CASE WHEN count() > 0
				THEN round(countIf(status = 'completed') / count(), 4)
				ELSE 0
			END AS success_rate,
			ifNotFinite(avg(duration_ms / 1000.0), 0) AS avg_duration
		FROM run_analytics
		WHERE project_id = ? AND created_at >= ?`

	healthRow, err := s.queryRow(ctx, healthQuery, projectID, since)
	if err != nil {
		return fmt.Errorf("clickhouse analytics health: %w", err)
	}
	if err := healthRow.Scan(
		&summary.SuccessRate,
		&summary.AvgDurationSecs,
	); err != nil {
		return fmt.Errorf("clickhouse analytics health: %w", err)
	}
	return nil
}

func (s *AnalyticsStore) costByJob(ctx context.Context, projectID string, from, to time.Time) ([]store.CostByJob, error) {
	jobQuery := `
		SELECT ra.job_id,
			coalesce(jm.slug, ra.job_id),
			coalesce(sum(ra.compute_cost_microusd), 0),
			count()
		FROM run_analytics ra
		LEFT JOIN job_metadata AS jm FINAL ON jm.job_id = ra.job_id AND jm.project_id = ra.project_id
		WHERE ra.project_id = ? AND ra.created_at >= ? AND ra.created_at < ?
		GROUP BY ra.job_id, jm.slug
		ORDER BY coalesce(sum(ra.compute_cost_microusd), 0) DESC, count() DESC`
	byJob := make([]store.CostByJob, 0)
	jobRows, err := s.query(ctx, jobQuery, projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("clickhouse cost analytics by job: %w", err)
	}
	defer jobRows.Close()
	for jobRows.Next() {
		var j store.CostByJob
		if err := jobRows.Scan(&j.JobID, &j.JobSlug, &j.CostMicrousd, &j.RunCount); err != nil {
			return nil, fmt.Errorf("clickhouse cost analytics by job scan: %w", err)
		}
		byJob = append(byJob, j)
	}
	if err := jobRows.Err(); err != nil {
		return nil, fmt.Errorf("clickhouse cost analytics by job rows: %w", err)
	}
	return byJob, nil
}
