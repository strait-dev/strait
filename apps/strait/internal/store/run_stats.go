package store

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// run_stats holds the finished runs of each job twice: in buckets of five
// minutes for windows up to jobStatsFineWindow, and of an hour for longer ones.
// A window therefore starts on a bucket edge, up to one bucket before the time
// asked for.
const (
	jobStatsFineSpan   = 5 * time.Minute
	jobStatsHourSpan   = time.Hour
	jobStatsFineWindow = 48 * time.Hour
	jobStatsFineKept   = jobStatsFineWindow + time.Hour
	// jobStatsKept covers the longest window read: 30 days.
	jobStatsKept = 31 * 24 * time.Hour
	// jobStatsSweepGrace is how long after its retention a row is swept. A fold
	// adds nothing to a bucket past its retention, so with the grace the sweep and
	// a fold do not lock the same rows.
	jobStatsSweepGrace = time.Hour
)

// A latency bin is jobStatsBinRatio wider than the one below it, starting at
// jobStatsBinFloor seconds, so a percentile read from the bins is within five
// percent of the exact one.
const (
	jobStatsBinFloor = 0.001
	jobStatsBinRatio = 1.05
	jobStatsMaxBin   = 1000
	// jobStatsNoDuration is the bin of a run that never started or never finished.
	jobStatsNoDuration int16 = -1
)

// Outcomes a finished run is counted under.
const (
	outcomeCompleted = string(domain.RunStatsCompleted)
	outcomeFailed    = string(domain.RunStatsFailed)
	outcomeTimedOut  = string(domain.RunStatsTimedOut)
	outcomeCrashed   = string(domain.RunStatsCrashed)
	outcomeCanceled  = string(domain.RunStatsCanceled)
	outcomeExpired   = string(domain.RunStatsExpired)
)

// JobRunSample is one finished run of a job.
type JobRunSample struct {
	ProjectID     string
	JobID         string
	CreatedAt     time.Time
	State         domain.RunStateName
	FailureReason string
	// Duration is from start to finish. It is nil when the run has no start or no finish.
	Duration *time.Duration
}

func runOutcome(state domain.RunStateName, failureReason string) (string, bool) {
	switch state {
	case domain.RunStateCompleted:
		return outcomeCompleted, true
	case domain.RunStateFailed:
		return outcomeFailed, true
	case domain.RunStateDeadLetter:
		if failureReason == "crash" || failureReason == "system_error" {
			return outcomeCrashed, true
		}
		return outcomeFailed, true
	case domain.RunStateTimedOut:
		return outcomeTimedOut, true
	case domain.RunStateCanceled:
		return outcomeCanceled, true
	case domain.RunStateExpired:
		return outcomeExpired, true
	default:
		return "", false
	}
}

func latencyBinOf(secs float64) int16 {
	if secs <= jobStatsBinFloor {
		return 0
	}
	return int16(min(math.Log(secs/jobStatsBinFloor)/math.Log(jobStatsBinRatio), jobStatsMaxBin))
}

type jobStatsKey struct {
	projectID string
	jobID     string
	spanSecs  int32
	bucket    time.Time
	outcome   string
	bin       int16
}

type jobStatsDelta struct {
	jobStatsKey

	runs          int64
	sum, min, max float64
}

// jobStatsDeltas groups the samples into the rows they add to, in key order, so
// that two folds lock rows in the same order. A bucket already past its
// retention gets nothing.
func jobStatsDeltas(samples []JobRunSample, now time.Time) []jobStatsDelta {
	rows := make(map[jobStatsKey]*jobStatsDelta, 2*len(samples))
	for _, s := range samples {
		outcome, ok := runOutcome(s.State, s.FailureReason)
		if !ok {
			continue
		}
		bin, secs := jobStatsNoDuration, 0.0
		if s.Duration != nil {
			secs = max(s.Duration.Seconds(), 0)
			bin = latencyBinOf(secs)
		}
		for _, width := range [...]struct{ span, kept time.Duration }{
			{span: jobStatsFineSpan, kept: jobStatsFineKept},
			{span: jobStatsHourSpan, kept: jobStatsKept},
		} {
			bucket := s.CreatedAt.UTC().Truncate(width.span)
			if bucket.Before(now.Add(-width.kept)) {
				continue
			}
			key := jobStatsKey{
				projectID: s.ProjectID, jobID: s.JobID, spanSecs: int32(width.span / time.Second), //nolint:gosec // The spans are the constants above.
				bucket: bucket, outcome: outcome, bin: bin,
			}
			row := rows[key]
			if row == nil {
				row = &jobStatsDelta{jobStatsKey: key, min: secs, max: secs}
				rows[key] = row
			}
			row.runs++
			row.sum += secs
			row.min = min(row.min, secs)
			row.max = max(row.max, secs)
		}
	}

	out := make([]jobStatsDelta, 0, len(rows))
	for _, row := range rows {
		out = append(out, *row)
	}
	slices.SortFunc(out, func(a, b jobStatsDelta) int {
		return cmp.Or(
			cmp.Compare(a.projectID, b.projectID),
			cmp.Compare(a.jobID, b.jobID),
			cmp.Compare(a.spanSecs, b.spanSecs),
			a.bucket.Compare(b.bucket),
			cmp.Compare(a.outcome, b.outcome),
			cmp.Compare(a.bin, b.bin),
		)
	})
	return out
}

// FoldJobRunStats adds finished runs to the rollup in one statement. It is not
// idempotent: the caller commits it with whatever records that these runs were
// counted. SweepJobRunStats removes the rows past their retention.
func (q *Queries) FoldJobRunStats(ctx context.Context, system SystemScope, samples []JobRunSample) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FoldJobRunStats")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("fold run stats: %w", err)
	}
	deltas := jobStatsDeltas(samples, time.Now())
	if len(deltas) == 0 {
		return nil
	}

	var (
		projects = make([]string, len(deltas))
		jobs     = make([]string, len(deltas))
		spans    = make([]int32, len(deltas))
		buckets  = make([]time.Time, len(deltas))
		outcomes = make([]string, len(deltas))
		bins     = make([]int16, len(deltas))
		runs     = make([]int64, len(deltas))
		sums     = make([]float64, len(deltas))
		mins     = make([]float64, len(deltas))
		maxes    = make([]float64, len(deltas))
	)
	for i, d := range deltas {
		projects[i], jobs[i], spans[i], buckets[i] = d.projectID, d.jobID, d.spanSecs, d.bucket
		outcomes[i], bins[i], runs[i] = d.outcome, d.bin, d.runs
		sums[i], mins[i], maxes[i] = d.sum, d.min, d.max
	}

	_, err := q.db.Exec(ctx, `
		WITH incoming AS (
			SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::int[], $4::timestamptz[], $5::text[],
				$6::smallint[], $7::bigint[], $8::float8[], $9::float8[], $10::float8[])
			AS i(project_id, job_id, span_secs, bucket, outcome, latency_bin,
				runs, duration_secs_sum, duration_secs_min, duration_secs_max)
		)
		INSERT INTO run_stats AS s (project_id, job_id, span_secs, bucket, outcome, latency_bin,
			runs, duration_secs_sum, duration_secs_min, duration_secs_max, environment_id)
		SELECT i.*, (SELECT j.environment_id FROM jobs j WHERE j.id = i.job_id) FROM incoming i
		ON CONFLICT (project_id, job_id, span_secs, bucket, outcome, latency_bin) DO UPDATE SET
			runs = s.runs + EXCLUDED.runs,
			duration_secs_sum = s.duration_secs_sum + EXCLUDED.duration_secs_sum,
			duration_secs_min = LEAST(s.duration_secs_min, EXCLUDED.duration_secs_min),
			duration_secs_max = GREATEST(s.duration_secs_max, EXCLUDED.duration_secs_max)`,
		projects, jobs, spans, buckets, outcomes, bins, runs, sums, mins, maxes,
	)
	if err != nil {
		return fmt.Errorf("fold run stats: %w", err)
	}
	return nil
}

// SweepJobRunStats deletes up to limit rows of the rollup that are past the
// retention of their bucket width. Every reader asks for a span of buckets inside
// the retention, so a row that waits for the sweep is never read.
//
// No index leads with the bucket, so it steps through the primary key one job at
// a time and reads only the oldest rows of each. Jobs that were deleted are in
// the key too, so their rows go as well.
func (q *Queries) SweepJobRunStats(ctx context.Context, system SystemScope, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepJobRunStats")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep job run stats: %w", err)
	}
	var deleted int64
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		tag, err := tq.db.Exec(ctx, sweepJobRunStatsSQL, limit,
			int32(jobStatsFineSpan/time.Second), (jobStatsFineKept + jobStatsSweepGrace).Seconds(),
			int32(jobStatsHourSpan/time.Second), (jobStatsKept + jobStatsSweepGrace).Seconds())
		deleted = tag.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("sweep job run stats: %w", err)
	}
	return deleted, nil
}

const sweepJobRunStatsSQL = `
	WITH RECURSIVE counted(project_id, job_id) AS (
		(SELECT project_id, job_id FROM run_stats ORDER BY project_id, job_id LIMIT 1)
		UNION ALL
		SELECT n.project_id, n.job_id
		FROM counted c
		CROSS JOIN LATERAL (
			SELECT s.project_id, s.job_id FROM run_stats s
			WHERE (s.project_id, s.job_id) > (c.project_id, c.job_id)
			ORDER BY s.project_id, s.job_id
			LIMIT 1
		) n
	), expired AS MATERIALIZED (
		SELECT e.project_id, e.job_id, e.span_secs, e.bucket, e.outcome, e.latency_bin
		FROM counted c
		CROSS JOIN (VALUES
			($2::int, now() - make_interval(secs => $3::float8)),
			($4::int, now() - make_interval(secs => $5::float8))
		) AS w(span_secs, before)
		CROSS JOIN LATERAL (
			SELECT s.* FROM run_stats s
			WHERE s.project_id = c.project_id AND s.job_id = c.job_id
			  AND s.span_secs = w.span_secs AND s.bucket < w.before
			ORDER BY s.bucket
			LIMIT $1
		) e
		LIMIT $1
	)
	DELETE FROM run_stats s
	USING expired e
	WHERE s.project_id = e.project_id AND s.job_id = e.job_id AND s.span_secs = e.span_secs
	  AND s.bucket = e.bucket AND s.outcome = e.outcome AND s.latency_bin = e.latency_bin`
