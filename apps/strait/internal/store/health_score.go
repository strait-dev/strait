package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

func (q *Queries) GetEndpointHealthScore(ctx context.Context, endpointURL string) (*domain.EndpointHealthScore, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEndpointHealthScore")
	defer span.End()

	const sql = `
		SELECT endpoint_url, health_score, success_rate, timeout_rate, COALESCE(error_rate, 0.0), latency_score,
		       total_requests, last_latency_ms, updated_at, created_at
		FROM endpoint_health_scores
		WHERE endpoint_url = $1
	`

	s, err := scanEndpointHealthScore(q.db.QueryRow(ctx, sql, endpointURL))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("query endpoint health score: %w", err)
	}
	return s, nil
}

func scanEndpointHealthScore(scanner scanTarget) (*domain.EndpointHealthScore, error) {
	var s domain.EndpointHealthScore
	if err := scanner.Scan(
		&s.EndpointURL,
		&s.HealthScore,
		&s.SuccessRate,
		&s.TimeoutRate,
		&s.ErrorRate,
		&s.LatencyScore,
		&s.TotalRequests,
		&s.LastLatencyMs,
		&s.UpdatedAt,
		&s.CreatedAt,
	); err != nil {
		return nil, err
	}
	return &s, nil
}

func (q *Queries) UpsertEndpointHealthScore(ctx context.Context, score *domain.EndpointHealthScore) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpsertEndpointHealthScore")
	defer span.End()

	const sql = `
		INSERT INTO endpoint_health_scores (
			endpoint_url, health_score, success_rate, timeout_rate, error_rate, latency_score,
			total_requests, last_latency_ms, updated_at
		) VALUES ($1, $2, $3, $4, $8, $5, $6, $7, NOW())
		ON CONFLICT (endpoint_url) DO UPDATE SET
			health_score = EXCLUDED.health_score,
			success_rate = EXCLUDED.success_rate,
			timeout_rate = EXCLUDED.timeout_rate,
			error_rate = EXCLUDED.error_rate,
			latency_score = EXCLUDED.latency_score,
			total_requests = EXCLUDED.total_requests,
			last_latency_ms = EXCLUDED.last_latency_ms,
			updated_at = NOW()
		WHERE endpoint_health_scores.health_score IS DISTINCT FROM EXCLUDED.health_score
		   OR endpoint_health_scores.success_rate IS DISTINCT FROM EXCLUDED.success_rate
		   OR endpoint_health_scores.timeout_rate IS DISTINCT FROM EXCLUDED.timeout_rate
		   OR endpoint_health_scores.error_rate IS DISTINCT FROM EXCLUDED.error_rate
		   OR endpoint_health_scores.latency_score IS DISTINCT FROM EXCLUDED.latency_score
		   OR endpoint_health_scores.total_requests IS DISTINCT FROM EXCLUDED.total_requests
		   OR endpoint_health_scores.last_latency_ms IS DISTINCT FROM EXCLUDED.last_latency_ms
	`

	if _, err := q.db.Exec(ctx, sql,
		score.EndpointURL,
		score.HealthScore,
		score.SuccessRate,
		score.TimeoutRate,
		score.LatencyScore,
		score.TotalRequests,
		score.LastLatencyMs,
		score.ErrorRate,
	); err != nil {
		return fmt.Errorf("upsert endpoint health score: %w", err)
	}

	return nil
}

// AtomicRecordHealthResult computes EWMA health scores server-side in a single
// INSERT ... ON CONFLICT DO UPDATE to prevent lost-update races under concurrent
// writes. Parameters: successVal/timeoutVal/errorVal/latencyVal are the raw signal values
// (0.0 or 1.0), alpha is the EWMA smoothing factor, and the weight parameters
// control how each component contributes to the composite score.
//
//nolint:maintidx // One upsert that computes the scores in SQL.
func (q *Queries) AtomicRecordHealthResult(
	ctx context.Context,
	endpointURL string,
	successVal, timeoutVal, errorVal, latencyVal, alpha float64,
	weightSuccess, weightTimeout, weightLatency float64,
	lastLatencyMs float64,
) (*domain.EndpointHealthScore, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AtomicRecordHealthResult")
	defer span.End()

	// $1=endpoint_url $2=successVal $3=timeoutVal $4=latencyVal
	// $5=alpha $6=wSuccess $7=wTimeout $8=wLatency $9=lastLatencyMs
	// $10=errorVal
	//
	// The wTimeout weight applies to the share of dispatches that neither failed
	// by timeout nor failed otherwise: timeout and error are exclusive outcomes,
	// so (1 - timeout_rate - error_rate) keeps the composite score identical to
	// one that counted every failure as a timeout, while timeout_rate itself
	// reports timeouts only.
	//
	// All parameter references are explicitly cast to float8 to avoid
	// "operator is not unique: unknown * unknown".
	const atomicSQL = `
		INSERT INTO endpoint_health_scores AS ehs (
			endpoint_url, success_rate, timeout_rate, error_rate, latency_score,
			health_score, total_requests, last_latency_ms, updated_at
		) VALUES (
			$1,
			$5::float8 * $2::float8 + (1.0 - $5::float8) * 1.0,
			$5::float8 * $3::float8 + (1.0 - $5::float8) * 0.0,
			$5::float8 * $10::float8 + (1.0 - $5::float8) * 0.0,
			$5::float8 * $4::float8 + (1.0 - $5::float8) * 1.0,
			LEAST(100.0, GREATEST(0.0,
				($6::float8 * ($5::float8 * $2::float8 + (1.0 - $5::float8) * 1.0) +
				 $7::float8 * (1.0 - ($5::float8 * $3::float8 + (1.0 - $5::float8) * 0.0)
				               - ($5::float8 * $10::float8 + (1.0 - $5::float8) * 0.0)) +
				 $8::float8 * ($5::float8 * $4::float8 + (1.0 - $5::float8) * 1.0)) * 100.0
			)),
			1,
			$9::float8,
			NOW()
		)
		ON CONFLICT (endpoint_url) DO UPDATE SET
			success_rate  = $5::float8 * $2::float8 + (1.0 - $5::float8) * ehs.success_rate,
			timeout_rate  = $5::float8 * $3::float8 + (1.0 - $5::float8) * ehs.timeout_rate,
			error_rate    = $5::float8 * $10::float8 + (1.0 - $5::float8) * COALESCE(ehs.error_rate, 0.0),
			latency_score = $5::float8 * $4::float8 + (1.0 - $5::float8) * ehs.latency_score,
			health_score  = LEAST(100.0, GREATEST(0.0,
				($6::float8 * ($5::float8 * $2::float8 + (1.0 - $5::float8) * ehs.success_rate) +
				 $7::float8 * (1.0 - ($5::float8 * $3::float8 + (1.0 - $5::float8) * ehs.timeout_rate)
				               - ($5::float8 * $10::float8 + (1.0 - $5::float8) * COALESCE(ehs.error_rate, 0.0))) +
				 $8::float8 * ($5::float8 * $4::float8 + (1.0 - $5::float8) * ehs.latency_score)) * 100.0
			)),
			total_requests = ehs.total_requests + 1,
			last_latency_ms = $9::float8,
			updated_at = NOW()
		RETURNING endpoint_url, health_score, success_rate, timeout_rate, COALESCE(error_rate, 0.0), latency_score,
		          total_requests, last_latency_ms, updated_at, created_at
	`

	var s domain.EndpointHealthScore
	err := q.db.QueryRow(ctx, atomicSQL,
		endpointURL,   // $1
		successVal,    // $2
		timeoutVal,    // $3
		latencyVal,    // $4
		alpha,         // $5
		weightSuccess, // $6
		weightTimeout, // $7
		weightLatency, // $8
		lastLatencyMs, // $9
		errorVal,      // $10
	).Scan(
		&s.EndpointURL,
		&s.HealthScore,
		&s.SuccessRate,
		&s.TimeoutRate,
		&s.ErrorRate,
		&s.LatencyScore,
		&s.TotalRequests,
		&s.LastLatencyMs,
		&s.UpdatedAt,
		&s.CreatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("atomic record health result: %w", err)
	}

	return &s, nil
}

// ClaimEndpointHealthProbe lets one caller through to an unhealthy endpoint.
// It succeeds only when the score has not been touched for cooldown, and it
// touches the score in the same statement, so across every engine node exactly
// one probe is admitted per cooldown. Without a probe an unhealthy endpoint
// would receive no traffic and its score could never recover.
func (q *Queries) ClaimEndpointHealthProbe(ctx context.Context, endpointURL string, cooldown time.Duration) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimEndpointHealthProbe")
	defer span.End()

	const sql = `
		UPDATE endpoint_health_scores
		SET updated_at = NOW()
		WHERE endpoint_url = $1
		  AND updated_at <= NOW() - make_interval(secs => $2::float8)
	`
	tag, err := q.db.Exec(ctx, sql, endpointURL, cooldown.Seconds())
	if err != nil {
		return false, fmt.Errorf("claim endpoint health probe: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// EndpointHealthKept is how long a score is kept with no call to its endpoint.
const EndpointHealthKept = 30 * 24 * time.Hour

// SweepIdleHealthScores deletes up to limit scores that no call has touched for
// EndpointHealthKept. The endpoint then starts again as a healthy one, as a new
// endpoint does.
func (q *Queries) SweepIdleHealthScores(ctx context.Context, system SystemScope, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepIdleHealthScores")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep idle health scores: %w", err)
	}
	var deleted int64
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		// The age is tested on the row itself too, so a score that a call touches
		// while the statement waits for it is kept.
		tag, err := tq.db.Exec(ctx, `
			DELETE FROM endpoint_health_scores
			WHERE updated_at < now() - make_interval(secs => $1::float8)
			  AND endpoint_url IN (
				SELECT endpoint_url FROM endpoint_health_scores
				WHERE updated_at < now() - make_interval(secs => $1::float8)
				ORDER BY endpoint_url
				LIMIT $2)`, EndpointHealthKept.Seconds(), limit)
		deleted = tag.RowsAffected()
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("sweep idle health scores: %w", err)
	}
	return deleted, nil
}
