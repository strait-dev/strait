package store

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// JobRunWindow is how the runs of a job ended that were created in one span of time. It counts the runs whose code
// gave an answer: one that was canceled or that expired says nothing about the job. It comes from run_stats,
// which the relay fills from run.state_changed.
type JobRunWindow struct {
	JobID     string
	ProjectID string
	// EnvironmentID is empty for a job of the whole project.
	EnvironmentID string
	Start         time.Time
	Runs          int64
	Failed        int64
	// P95DurationSecs is zero when no run has a duration.
	P95DurationSecs float64
	// EndpointHealth is the score dispatch keeps of the job's endpoint. It is nil when there is none, or none
	// from this window.
	EndpointHealth *float64
}

// jobWindowOutcomes are the outcomes a JobRunWindow counts.
var jobWindowOutcomes = []string{outcomeCompleted, outcomeFailed, outcomeTimedOut, outcomeCrashed}

// ListBusyJobWindows returns, in the order of their ids, up to limit jobs after the job afterJobID that ended at
// least minRuns runs created since a time, with those runs as one window.
func (q *Queries) ListBusyJobWindows(
	ctx context.Context, system SystemScope, since time.Time, minRuns int, afterJobID string, limit int,
) ([]JobRunWindow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListBusyJobWindows")
	defer span.End()

	// The key of the score is the one dispatch.EndpointKey builds. A job whose environment replaces its URL has
	// its score under the other URL, and shows none.
	const query = `
		WITH busy AS MATERIALIZED (
			SELECT j.id, j.project_id, j.environment_id, j.endpoint_url
			FROM jobs j
			JOIN projects p ON p.id = j.project_id AND p.deleted_at IS NULL
			WHERE ($1 = '' OR j.id > NULLIF($1, '')::uuid)
			  AND (
				SELECT SUM(s.runs) FROM run_stats s
				WHERE s.project_id = j.project_id AND s.job_id = j.id AND s.span_secs = $2
				  AND s.bucket >= $3 AND s.outcome = ANY($4::text[])
			  ) >= $5::bigint
			ORDER BY j.id
			LIMIT $6
		)
		SELECT b.id::text, b.project_id::text, COALESCE(b.environment_id::text, ''), $3::timestamptz, h.health_score,
		       s.outcome, s.latency_bin, SUM(s.runs)::bigint, SUM(s.duration_secs_sum),
		       MIN(s.duration_secs_min), MAX(s.duration_secs_max)
		FROM busy b
		JOIN run_stats s ON s.project_id = b.project_id AND s.job_id = b.id AND s.span_secs = $2
		                AND s.bucket >= $3 AND s.outcome = ANY($4::text[])
		LEFT JOIN endpoint_health_scores h ON h.updated_at >= $3 AND h.endpoint_url =
			'project:' || b.project_id || COALESCE(':environment:' || b.environment_id, '')
			|| ':endpoint:' || encode(sha256(convert_to(b.endpoint_url, 'UTF8')), 'hex')
		GROUP BY b.id, b.project_id, b.environment_id, h.health_score, s.outcome, s.latency_bin
		ORDER BY b.id, s.latency_bin`
	windows, err := q.jobWindows(ctx, system, query,
		afterJobID, int32(jobStatsFineSpan/time.Second), since, jobWindowOutcomes, minRuns, limit)
	if err != nil {
		return nil, fmt.Errorf("list busy job windows: %w", err)
	}
	return windows, nil
}

// ListJobHours returns one window for each hour from a time until another in which a run of the jobs was created
// that has ended, by job and then by hour.
func (q *Queries) ListJobHours(ctx context.Context, system SystemScope, jobIDs []string, from, until time.Time) ([]JobRunWindow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListJobHours")
	defer span.End()

	if len(jobIDs) == 0 {
		return nil, nil
	}
	const query = `
		SELECT j.id::text, j.project_id::text, COALESCE(j.environment_id::text, ''), s.bucket, NULL::float8,
		       s.outcome, s.latency_bin, s.runs, s.duration_secs_sum, s.duration_secs_min, s.duration_secs_max
		FROM jobs j
		JOIN run_stats s ON s.project_id = j.project_id AND s.job_id = j.id AND s.span_secs = $2
		                AND s.bucket >= $3 AND s.bucket < $4 AND s.outcome = ANY($5::text[])
		WHERE j.id = ANY($1::uuid[])
		ORDER BY j.id, s.bucket, s.latency_bin`
	hours, err := q.jobWindows(ctx, system, query, jobIDs, int32(jobStatsHourSpan/time.Second), from, until, jobWindowOutcomes)
	if err != nil {
		return nil, fmt.Errorf("list job hours: %w", err)
	}
	return hours, nil
}

// jobWindows runs a query whose rows are the latency bins of windows, those of one window together and in the
// order of the bins, and builds the windows.
func (q *Queries) jobWindows(ctx context.Context, system SystemScope, query string, args ...any) ([]JobRunWindow, error) {
	if err := bindSystemScope(system); err != nil {
		return nil, err
	}
	var b jobWindowBuilder
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		b = jobWindowBuilder{}
		rows, err := tq.db.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		var (
			row           JobRunWindow
			outcome       string
			bin           int16
			runs          int64
			sum, low, top float64
		)
		_, err = pgx.ForEachRow(rows, []any{
			&row.JobID, &row.ProjectID, &row.EnvironmentID, &row.Start, &row.EndpointHealth,
			&outcome, &bin, &runs, &sum, &low, &top,
		}, func() error {
			b.enter(row)
			b.add(outcome, bin, runs, sum, low, top)
			return nil
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	b.finish()
	return slices.Clip(b.windows), nil
}

// jobWindowBuilder gathers the latency bins of one window after another.
type jobWindowBuilder struct {
	windows []JobRunWindow
	// durations are those of the last window.
	durations durationHistogram
}

// enter starts the window of a row unless the row before was of the same one.
func (b *jobWindowBuilder) enter(row JobRunWindow) {
	if last := len(b.windows) - 1; last < 0 || b.windows[last].JobID != row.JobID || !b.windows[last].Start.Equal(row.Start) {
		b.finish()
		b.windows = append(b.windows, row)
	}
}

// add counts a bin in the last window.
func (b *jobWindowBuilder) add(outcome string, bin int16, runs int64, sum, low, top float64) {
	window := &b.windows[len(b.windows)-1]
	window.Runs += runs
	if outcome != outcomeCompleted {
		window.Failed += runs
	}
	if bin != jobStatsNoDuration {
		b.durations.add(bin, runs, sum, low, top)
	}
}

// finish sets the p95 of the last window.
func (b *jobWindowBuilder) finish() {
	if b.durations.runs > 0 {
		b.windows[len(b.windows)-1].P95DurationSecs = b.durations.percentile(0.95) //nolint:mnd // The p95.
	}
	b.durations = durationHistogram{}
}

// TopicJobAnomaly is the event of a job whose duration or failure rate left its usual range. The relay tells the
// notification channels that hear of the job's environment.
const TopicJobAnomaly = domain.NotificationEventJobAnomaly

// JobAnomaly is the payload of a TopicJobAnomaly event.
type JobAnomaly struct {
	JobID string `json:"job_id"`
	// Metric is the figure that left its range, Value what it is now, Average what it usually is, and Limit the
	// end of the range.
	Metric  string  `json:"metric"`
	Value   float64 `json:"value"`
	Average float64 `json:"average"`
	Limit   float64 `json:"limit"`
	// Runs is how many runs Value is about.
	Runs int64 `json:"runs"`
	// EndpointHealth is JobRunWindow.EndpointHealth.
	EndpointHealth *float64 `json:"endpoint_health_score"`
}

// RecordJobAnomaly writes the event of an anomaly of a job of the project. It reports false when the project has
// no such job.
func (q *Queries) RecordJobAnomaly(ctx context.Context, scope ProjectScope, anomaly JobAnomaly) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordJobAnomaly")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("record job anomaly: %w", err)
	}
	payload, err := json.Marshal(anomaly)
	if err != nil {
		return false, fmt.Errorf("record job anomaly: %w", err)
	}
	// The aggregate is the job's anomalies and not the job: an alert that cannot be delivered must not hold back
	// the cache events of the job.
	tag, err := q.db.Exec(ctx, `
		INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
		SELECT j.project_id, j.environment_id, $3, 'job_anomaly', j.id::text, $4::jsonb
		FROM jobs j
		WHERE j.id = $1 AND j.project_id = $2`, anomaly.JobID, projectID, TopicJobAnomaly, string(payload))
	if err != nil {
		return false, fmt.Errorf("record job anomaly: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
