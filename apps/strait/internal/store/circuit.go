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

func (q *Queries) GetEndpointCircuitState(ctx context.Context, endpointURL string) (*domain.EndpointCircuitState, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetEndpointCircuitState")
	defer span.End()

	return q.getEndpointCircuitState(ctx, endpointURL)
}

func (q *Queries) getEndpointCircuitState(ctx context.Context, endpointURL string) (*domain.EndpointCircuitState, error) {
	const sql = `
		SELECT endpoint_url, state, consecutive_failures, opened_at, half_open_until, updated_at, created_at
		FROM endpoint_circuit_state
		WHERE endpoint_url = $1
	`

	state, err := scanEndpointCircuitState(q.db.QueryRow(ctx, sql, endpointURL))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil //nolint:nilnil // No row is not an error; callers test for nil.
		}
		return nil, fmt.Errorf("query endpoint circuit state: %w", err)
	}
	return state, nil
}

func scanEndpointCircuitState(scanner scanTarget) (*domain.EndpointCircuitState, error) {
	var state domain.EndpointCircuitState
	if err := scanner.Scan(
		&state.EndpointURL,
		&state.State,
		&state.ConsecutiveFailures,
		&state.OpenedAt,
		&state.HalfOpenUntil,
		&state.UpdatedAt,
		&state.CreatedAt,
	); err != nil {
		return nil, err
	}
	return &state, nil
}

func (q *Queries) CanDispatchEndpoint(ctx context.Context, endpointURL string, now time.Time) (bool, *time.Time, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CanDispatchEndpoint")
	defer span.End()

	state, err := q.getEndpointCircuitState(ctx, endpointURL)
	if err != nil {
		return false, nil, err
	}
	if state == nil || state.State == domain.CircuitStateClosed {
		return true, nil, nil
	}
	if endpointCircuitCoolingDown(state, now) {
		return false, state.HalfOpenUntil, nil
	}

	return q.canDispatchEndpointLocked(ctx, endpointURL, now)
}

func (q *Queries) canDispatchEndpointLocked(ctx context.Context, endpointURL string, now time.Time) (bool, *time.Time, error) {
	// Slow path: serialize only when the circuit is open/half-open and may need
	// a reset transition. The healthy closed path above is a plain read.
	const sql = `
		WITH locked AS (
			SELECT endpoint_url, state, consecutive_failures, opened_at, half_open_until, updated_at, created_at
			FROM endpoint_circuit_state
			WHERE endpoint_url = $1
			FOR UPDATE
		),
		maybe_reset AS (
			UPDATE endpoint_circuit_state ecs
			SET state = 'closed',
				consecutive_failures = 0,
				opened_at = NULL,
				half_open_until = NULL,
				updated_at = NOW()
			FROM locked l
			WHERE ecs.endpoint_url = l.endpoint_url
			  AND l.state IN ('open', 'half_open')
			  AND (l.half_open_until IS NULL OR l.half_open_until <= $2)
			RETURNING ecs.endpoint_url, ecs.state, ecs.consecutive_failures, ecs.opened_at, ecs.half_open_until, ecs.updated_at, ecs.created_at
		)
		SELECT endpoint_url, state, consecutive_failures, opened_at, half_open_until, updated_at, created_at
		FROM maybe_reset
		UNION ALL
		SELECT endpoint_url, state, consecutive_failures, opened_at, half_open_until, updated_at, created_at
		FROM locked
		WHERE NOT EXISTS (SELECT 1 FROM maybe_reset)
	`

	state, err := scanEndpointCircuitState(q.db.QueryRow(ctx, sql, endpointURL, now))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// The row disappeared between the fast read and locked slow path.
			// No circuit state is equivalent to a closed circuit.
			return true, nil, nil
		}
		return false, nil, fmt.Errorf("can dispatch endpoint circuit check: %w", err)
	}

	// If the circuit is still open (half_open_until is in the future), reject.
	if endpointCircuitCoolingDown(state, now) {
		return false, state.HalfOpenUntil, nil
	}

	return true, nil, nil
}

func endpointCircuitCoolingDown(state *domain.EndpointCircuitState, now time.Time) bool {
	if state == nil {
		return false
	}
	if state.State != domain.CircuitStateOpen {
		return false
	}
	if state.HalfOpenUntil == nil {
		return false
	}
	return state.HalfOpenUntil.After(now)
}

func (q *Queries) RecordEndpointCircuitFailure(ctx context.Context, endpointURL string, now time.Time, threshold int, openDuration time.Duration) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordEndpointCircuitFailure")
	defer span.End()

	if threshold < 1 {
		threshold = 1
	}

	if _, err := q.db.Exec(ctx, `
		INSERT INTO endpoint_circuit_state (endpoint_url)
		VALUES ($1)
		ON CONFLICT (endpoint_url) DO NOTHING
	`, endpointURL); err != nil {
		return fmt.Errorf("upsert endpoint circuit row: %w", err)
	}

	halfOpenUntil := now.Add(openDuration)
	if _, err := q.db.Exec(ctx, `
		UPDATE endpoint_circuit_state
		SET consecutive_failures = CASE
				WHEN state = 'open' AND half_open_until IS NOT NULL AND half_open_until > $2 THEN consecutive_failures
				ELSE consecutive_failures + 1
			END,
			state = CASE
				WHEN state = 'open' AND half_open_until IS NOT NULL AND half_open_until > $2 THEN 'open'
				WHEN consecutive_failures + 1 >= $3 THEN 'open'
				ELSE 'closed'
			END,
			opened_at = CASE
				WHEN state = 'open' AND half_open_until IS NOT NULL AND half_open_until > $2 THEN opened_at
				WHEN consecutive_failures + 1 >= $3 THEN $2
				ELSE NULL
			END,
			half_open_until = CASE
				WHEN state = 'open' AND half_open_until IS NOT NULL AND half_open_until > $2 THEN half_open_until
				WHEN consecutive_failures + 1 >= $3 THEN $4
				ELSE NULL
			END,
			updated_at = NOW()
		WHERE endpoint_url = $1
	`, endpointURL, now.UTC(), threshold, halfOpenUntil.UTC()); err != nil {
		return fmt.Errorf("update endpoint circuit failure state: %w", err)
	}

	return nil
}

func (q *Queries) RecordEndpointCircuitSuccess(ctx context.Context, endpointURL string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordEndpointCircuitSuccess")
	defer span.End()

	if _, err := q.db.Exec(ctx, `
		INSERT INTO endpoint_circuit_state (endpoint_url, state, consecutive_failures, opened_at, half_open_until)
		VALUES ($1, 'closed', 0, NULL, NULL)
		ON CONFLICT (endpoint_url) DO UPDATE
		SET state = 'closed',
			consecutive_failures = 0,
			opened_at = NULL,
			half_open_until = NULL,
			updated_at = NOW()
	`, endpointURL); err != nil {
		return fmt.Errorf("record endpoint circuit success: %w", err)
	}

	return nil
}

// EndpointCircuitKept is how long the circuit of an endpoint is kept after its last change.
const EndpointCircuitKept = 30 * 24 * time.Hour

// SweepIdleCircuits deletes up to limit circuits that did not change for EndpointCircuitKept and do not hold their
// endpoint back. An endpoint without a row has a closed circuit, as a new endpoint does. The rows are keyed by a hash
// that names no project, so this is also what removes the rows of a deleted project.
func (q *Queries) SweepIdleCircuits(ctx context.Context, system SystemScope, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepIdleCircuits")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("sweep idle circuits: %w", err)
	}
	// The rows are locked in key order, as the close of a batch of circuits locks them, and the lock tests them again,
	// so a circuit that a call changes while the statement waits for it is kept.
	tag, err := q.db.Exec(ctx, `
		DELETE FROM endpoint_circuit_state
		WHERE endpoint_url IN (
			SELECT endpoint_url FROM endpoint_circuit_state
			WHERE updated_at < now() - make_interval(secs => $1::float8)
			  AND (half_open_until IS NULL OR half_open_until < now())
			ORDER BY endpoint_url
			LIMIT $2
			FOR UPDATE)`, EndpointCircuitKept.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("sweep idle circuits: %w", err)
	}
	return tag.RowsAffected(), nil
}
