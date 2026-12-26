package store

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// JobStatsWindow asks for the finished runs of a job created since a time.
type JobStatsWindow struct {
	JobID string
	Since time.Time
}

// GetJobHealthStats returns health metrics for a job's finished runs since a
// time. It reads the run_stats rollup, never runs, so its cost does not grow
// with the job's run volume; see run_stats for what the rollup rounds.
//
// It is the read on the dispatch path, so it has a statement of its own: the
// planner reuses its plan, and plans the multi-window one anew on every call.
func (q *Queries) GetJobHealthStats(ctx context.Context, jobID string, since time.Time) (*JobHealthStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobHealthStats")
	defer span.End()

	return q.getJobHealthStats(ctx, jobID, since, "")
}

// GetJobHealthStatsScoped is GetJobHealthStats for a job of the project. A job of another project
// has a zero total, as a job with no finished run does.
func (q *Queries) GetJobHealthStatsScoped(ctx context.Context, scope ProjectScope, jobID string, since time.Time) (*JobHealthStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobHealthStatsScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get job health stats: %w", err)
	}
	return q.getJobHealthStats(ctx, jobID, since, projectID)
}

//nolint:gocritic // unnamed results are clear from the signature.
func jobHealthStatsQuery(jobID string, since time.Time, projectID string) (string, []any) {
	hourFrom, fineFrom := jobStatsEdges(since, time.Now())
	projectOfJob := "(SELECT project_id FROM jobs WHERE id = $1)"
	args := []any{
		jobID, hourFrom, fineFrom,
		int32(jobStatsHourSpan / time.Second), int32(jobStatsFineSpan / time.Second),
	}
	live := ""
	if projectID != "" {
		projectOfJob = "$6::uuid"
		live = " AND " + liveProject("$6")
		args = append(args, projectID)
	}
	query := `
		SELECT 1::bigint, s.outcome, s.latency_bin, SUM(s.runs)::bigint, SUM(s.duration_secs_sum),
			MIN(s.duration_secs_min), MAX(s.duration_secs_max)
		FROM (
			SELECT outcome, latency_bin, runs, duration_secs_sum, duration_secs_min, duration_secs_max
			FROM run_stats
			WHERE project_id = ` + projectOfJob + ` AND job_id = $1
				AND span_secs = $4 AND bucket >= $2` + live + `
			UNION ALL
			SELECT outcome, latency_bin, runs, duration_secs_sum, duration_secs_min, duration_secs_max
			FROM run_stats
			WHERE project_id = ` + projectOfJob + ` AND job_id = $1
				AND span_secs = $5 AND bucket >= $3 AND bucket < $2` + live + `
		) s
		GROUP BY s.outcome, s.latency_bin`
	return query, args
}

// getJobHealthStats reads the rollup of a job. A projectID holds the job to that project; without
// one the project is the job's own.
func (q *Queries) getJobHealthStats(ctx context.Context, jobID string, since time.Time, projectID string) (*JobHealthStats, error) {
	query, args := jobHealthStatsQuery(jobID, since, projectID)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("get job health stats: %w", err)
	}
	stats, err := scanJobHealth(rows, 1)
	if err != nil {
		return nil, err
	}
	return stats[0], nil
}

// GetJobHealthStatsForWindows answers many windows with one statement. The
// result has one entry per window, in order. A window with no finished run, or
// whose job is not visible, has a zero total.
func (q *Queries) GetJobHealthStatsForWindows(ctx context.Context, windows []JobStatsWindow) ([]*JobHealthStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobHealthStatsForWindows")
	defer span.End()

	if len(windows) == 0 {
		return nil, nil
	}
	now := time.Now()
	jobIDs := make([]string, len(windows))
	hourFrom := make([]time.Time, len(windows))
	fineFrom := make([]time.Time, len(windows))
	for i, w := range windows {
		jobIDs[i] = w.JobID
		hourFrom[i], fineFrom[i] = jobStatsEdges(w.Since, now)
	}

	rows, err := q.db.Query(ctx, `
		SELECT w.ord, s.outcome, s.latency_bin, SUM(s.runs)::bigint, SUM(s.duration_secs_sum),
			MIN(s.duration_secs_min), MAX(s.duration_secs_max)
		FROM unnest($1::uuid[], $2::timestamptz[], $3::timestamptz[]) WITH ORDINALITY
			AS w(job_id, hour_from, fine_from, ord)
		JOIN jobs j ON j.id = w.job_id
		CROSS JOIN LATERAL (
			SELECT h.outcome, h.latency_bin, h.runs, h.duration_secs_sum, h.duration_secs_min, h.duration_secs_max
			FROM run_stats h
			WHERE h.project_id = j.project_id AND h.job_id = w.job_id AND h.span_secs = $4
				AND h.bucket >= w.hour_from
			UNION ALL
			SELECT f.outcome, f.latency_bin, f.runs, f.duration_secs_sum, f.duration_secs_min, f.duration_secs_max
			FROM run_stats f
			WHERE f.project_id = j.project_id AND f.job_id = w.job_id AND f.span_secs = $5
				AND f.bucket >= w.fine_from AND f.bucket < w.hour_from
		) s
		GROUP BY w.ord, s.outcome, s.latency_bin`,
		jobIDs, hourFrom, fineFrom,
		int32(jobStatsHourSpan/time.Second), int32(jobStatsFineSpan/time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("get job health stats: %w", err)
	}
	return scanJobHealth(rows, len(windows))
}

// scanJobHealth reads rows of (window number from one, outcome, latency bin,
// runs, summed, shortest and longest duration) into one result per window.
func scanJobHealth(rows pgx.Rows, windows int) ([]*JobHealthStats, error) {
	defer rows.Close()

	stats := make([]*JobHealthStats, windows)
	for i := range stats {
		stats[i] = &JobHealthStats{}
	}
	durations := make([]durationHistogram, windows)
	for rows.Next() {
		var (
			ord           int64
			outcome       string
			bin           int16
			runs          int64
			sum, low, top float64
		)
		if err := rows.Scan(&ord, &outcome, &bin, &runs, &sum, &low, &top); err != nil {
			return nil, fmt.Errorf("get job health stats: scan: %w", err)
		}
		i := ord - 1
		countOutcome(stats[i], outcome, int(runs))
		if bin != jobStatsNoDuration {
			durations[i].add(bin, runs, sum, low, top)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get job health stats: %w", err)
	}

	for i, s := range stats {
		h := &durations[i]
		if h.runs > 0 {
			slices.SortFunc(h.bins, func(a, b durationBin) int { return int(a.bin) - int(b.bin) })
			s.AvgDurationSecs = h.sum / float64(h.runs)
			s.P95DurationSecs = h.percentile(0.95) //nolint:mnd // The p95.
			s.P99DurationSecs = h.percentile(0.99) //nolint:mnd // The p99.
		}
		completeJobHealthStats(s)
	}
	return stats, nil
}

// jobStatsEdges returns where the hour buckets of a window starting at since
// begin, and where the five minute buckets before them begin. A window longer
// than the five minute buckets are kept for uses hour buckets only.
func jobStatsEdges(since, now time.Time) (hourFrom, fineFrom time.Time) {
	since = since.UTC()
	hourFrom = since.Truncate(jobStatsHourSpan)
	if now.Sub(since) > jobStatsFineWindow {
		return hourFrom, hourFrom
	}
	if hourFrom.Before(since) {
		hourFrom = hourFrom.Add(jobStatsHourSpan)
	}
	return hourFrom, since.Truncate(jobStatsFineSpan)
}

func countOutcome(stats *JobHealthStats, outcome string, runs int) {
	stats.TotalRuns += runs
	switch outcome {
	case outcomeCompleted:
		stats.CompletedRuns += runs
	case outcomeFailed:
		stats.FailedRuns += runs
	case outcomeTimedOut:
		stats.TimedOutRuns += runs
	case outcomeCrashed:
		stats.CrashedRuns += runs
	case outcomeCanceled:
		stats.CanceledRuns += runs
	case outcomeExpired:
		stats.ExpiredRuns += runs
	}
}

type durationBin struct {
	bin      int16
	runs     int64
	min, max float64
}

// durationHistogram is the durations of one window.
type durationHistogram struct {
	bins []durationBin
	runs int64
	sum  float64
}

// add merges the rows of one latency bin, which arrive once per outcome.
func (h *durationHistogram) add(bin int16, runs int64, sum, low, high float64) {
	h.runs += runs
	h.sum += sum
	i := slices.IndexFunc(h.bins, func(b durationBin) bool { return b.bin == bin })
	if i < 0 {
		h.bins = append(h.bins, durationBin{bin: bin, runs: runs, min: low, max: high})
		return
	}
	b := &h.bins[i]
	b.runs += runs
	b.min = min(b.min, low)
	b.max = max(b.max, high)
}

// percentile interpolates between the two nearest ranks, as PERCENTILE_CONT
// does. The bins must be sorted.
func (h *durationHistogram) percentile(q float64) float64 {
	rank := q * float64(h.runs-1)
	below := int64(rank)
	value := h.at(below)
	if fraction := rank - float64(below); fraction > 0 {
		value += fraction * (h.at(below+1) - value)
	}
	return value
}

// at estimates the duration of rank k, counting from zero, by spreading a bin's
// runs evenly from its shortest to its longest. It is exact for a bin of one or
// two runs.
func (h *durationHistogram) at(k int64) float64 {
	for _, b := range h.bins {
		if k >= b.runs {
			k -= b.runs
			continue
		}
		if b.runs == 1 {
			return b.min
		}
		return b.min + (b.max-b.min)*float64(k)/float64(b.runs-1)
	}
	return h.bins[len(h.bins)-1].max
}

// The health score is the success rate weighted to 70 points, and 30 points for
// stable durations, which a p95 past twice the average takes back.
const (
	successWeight   = 0.7
	stabilityPoints = 30.0
	penaltyPerRatio = 15
)

func completeJobHealthStats(stats *JobHealthStats) {
	if stats.TotalRuns == 0 {
		stats.HealthScore = -1 // unknown
		return
	}

	stats.SuccessRate = float64(stats.CompletedRuns) / float64(stats.TotalRuns) * 100

	// Health score: 70% success rate + 30% duration stability (0-100).
	successComponent := stats.SuccessRate * successWeight
	stabilityComponent := 0.0 // default: no duration data = no stability credit
	if stats.AvgDurationSecs > 0 {
		stabilityComponent = stabilityPoints // full credit for stable durations
		if stats.P95DurationSecs > 2*stats.AvgDurationSecs {
			// Penalize high variance: ratio > 2 means unstable.
			ratio := stats.P95DurationSecs / stats.AvgDurationSecs
			penalty := min((ratio-2)*penaltyPerRatio, stabilityPoints)
			stabilityComponent = max(0, stabilityPoints-penalty)
		}
	}
	stats.HealthScore = min(100, successComponent+stabilityComponent)
}
