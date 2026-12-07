package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
)

// The log drain's feed and cursors. The model is specs/logdrain/LogDrain.tla.

// OutboxLogDrainRun is a finished run the event relay hands to the log drains of
// its project.
type OutboxLogDrainRun struct {
	ProjectID string
	RunID     string
}

// CreateOutboxLogDrainRuns appends the runs to the feed, in order, in one
// statement. Only the fenced relay pass calls it: that keeps seq in commit
// order, which the cursors rely on.
func (q *Queries) CreateOutboxLogDrainRuns(ctx context.Context, system SystemScope, runs []OutboxLogDrainRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateOutboxLogDrainRuns")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("create log drain runs: %w", err)
	}
	if len(runs) == 0 {
		return nil
	}
	projects, ids := make([]string, len(runs)), make([]string, len(runs))
	for i := range runs {
		projects[i], ids[i] = runs[i].ProjectID, runs[i].RunID
	}
	const query = `
		INSERT INTO log_drain_feed (project_id, run_id)
		SELECT f.project_id, f.run_id
		FROM unnest($1::uuid[], $2::uuid[]) WITH ORDINALITY AS f(project_id, run_id, position)
		ORDER BY f.position`
	if _, err := q.db.Exec(ctx, query, projects, ids); err != nil {
		return fmt.Errorf("create log drain runs: %w", err)
	}
	return nil
}

// ClaimLogDrains leases up to limit enabled drains that have runs to send, the
// longest unserved first, and fixes each one's batch to at most batchRuns runs.
// A drain has one holder at a time. A batch already fixed, by a failed or an
// expired attempt, is claimed unchanged. A drain whose credentials cannot be
// read is left out and named in the error, beside the claims of the others.
func (q *Queries) ClaimLogDrains(
	ctx context.Context, system SystemScope, limit, batchRuns int, lease time.Duration,
) ([]domain.LogDrainClaim, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimLogDrains")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("claim log drains: %w", err)
	}
	if limit <= 0 {
		return nil, nil
	}
	// last_seq is carried into the upsert so that a claim computed before another
	// node moved the cursor writes nothing.
	const query = `
		WITH due AS (
			SELECT d.project_id, d.id, d.created_at, COALESCE(c.last_seq, 0) AS last_seq
			FROM log_drains d
			LEFT JOIN log_drain_cursors c ON c.project_id = d.project_id AND c.drain_id = d.id
			WHERE d.enabled
			  AND (c.lease_until IS NULL OR c.lease_until <= now())
			  AND (c.next_attempt_at IS NULL OR c.next_attempt_at <= now())
			  AND EXISTS (
				SELECT 1 FROM log_drain_feed f
				WHERE f.project_id = d.project_id AND f.seq > COALESCE(c.last_seq, 0) AND f.created_at >= d.created_at)
			ORDER BY c.last_attempt_at NULLS FIRST, d.id
			LIMIT $1
		), claimed AS (
			INSERT INTO log_drain_cursors AS c (
				project_id, drain_id, last_seq, batch_upto, lease_owner, lease_until, last_attempt_at)
			SELECT due.project_id, due.id, due.last_seq,
			       (SELECT max(b.seq) FROM (
				       SELECT f.seq FROM log_drain_feed f
				       WHERE f.project_id = due.project_id AND f.seq > due.last_seq AND f.created_at >= due.created_at
				       ORDER BY f.seq
				       LIMIT $2) b),
			       $3, now() + $4::interval, now()
			FROM due
			ON CONFLICT (project_id, drain_id) DO UPDATE
			SET batch_upto = COALESCE(c.batch_upto, EXCLUDED.batch_upto),
			    lease_owner = EXCLUDED.lease_owner,
			    lease_until = EXCLUDED.lease_until,
			    last_attempt_at = EXCLUDED.last_attempt_at
			WHERE c.last_seq = EXCLUDED.last_seq
			  AND (c.lease_until IS NULL OR c.lease_until <= now())
			  AND (c.next_attempt_at IS NULL OR c.next_attempt_at <= now())
			RETURNING c.project_id, c.drain_id, c.last_seq, c.batch_upto, c.failures
		)
		SELECT d.id::text, d.project_id::text, d.name, d.drain_type, d.endpoint_url, d.auth_type, d.auth_config,
		       d.level_filter, d.enabled, d.created_at, d.updated_at,
		       claimed.last_seq, claimed.batch_upto, claimed.failures
		FROM claimed
		JOIN log_drains d ON d.id = claimed.drain_id AND d.project_id = claimed.project_id`

	token := uuid.Must(uuid.NewV7()).String()
	rows, err := q.db.Query(ctx, query, limit, batchRuns, token, lease)
	if err != nil {
		return nil, fmt.Errorf("claim log drains: %w", err)
	}
	defer rows.Close()

	var (
		claims     []domain.LogDrainClaim
		unreadable []error
	)
	for rows.Next() {
		claim := domain.LogDrainClaim{Token: token}
		d := &claim.Drain
		var authConfig []byte
		if err := rows.Scan(&d.ID, &d.ProjectID, &d.Name, &d.DrainType, &d.EndpointURL, &d.AuthType, &authConfig,
			&d.LevelFilter, &d.Enabled, &d.CreatedAt, &d.UpdatedAt,
			&claim.After, &claim.UpTo, &claim.Failures); err != nil {
			return nil, fmt.Errorf("claim log drains scan: %w", err)
		}
		cfg, err := q.openLogDrainAuthConfig(authConfig)
		if err != nil {
			unreadable = append(unreadable, fmt.Errorf("log drain %s auth config: %w", d.ID, err))
			continue
		}
		d.AuthConfig = cfg
		claims = append(claims, claim)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim log drains: %w", err)
	}
	return claims, errors.Join(unreadable...)
}

// ListLogDrainBatch returns up to limit events of the claimed batch, run by run
// in feed order and each run oldest first. A run is read only when it belongs to
// the drain's project. A drain with a level filter gets only the events of those
// levels, whatever their case; an event with no level counts as info.
func (q *Queries) ListLogDrainBatch(
	ctx context.Context, system SystemScope, claim domain.LogDrainClaim, limit int,
) ([]domain.LogDrainEvent, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListLogDrainBatch")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list log drain batch: %w", err)
	}

	const query = `
		SELECT f.seq, f.created_at, e.id::text, e.run_id::text, e.type, COALESCE(e.level, ''),
		       COALESCE(e.message, ''), e.data, e.created_at
		FROM log_drain_feed f
		JOIN runs r ON r.id = f.run_id AND r.project_id = f.project_id
		JOIN run_events e ON e.run_id = r.id
		WHERE f.project_id = $1 AND f.seq > $2 AND f.seq <= $3 AND f.created_at >= $4
		  AND (cardinality($6::text[]) = 0 OR lower(COALESCE(NULLIF(e.level, ''), 'info')) = ANY($6::text[]))
		ORDER BY f.seq, e.created_at, e.id
		LIMIT $5`
	levels := lo.FlatMap(claim.Drain.LevelFilter, func(name string, _ int) []string { return domain.LogLevelSpellings(name) })
	rows, err := q.db.Query(ctx, query,
		claim.Drain.ProjectID, claim.After, claim.UpTo, claim.Drain.CreatedAt, limit, levels)
	if err != nil {
		return nil, fmt.Errorf("list log drain batch: %w", err)
	}
	defer rows.Close()

	var events []domain.LogDrainEvent
	for rows.Next() {
		var (
			item domain.LogDrainEvent
			data []byte
		)
		e := &item.Event
		if err := rows.Scan(&item.Seq, &item.FedAt, &e.ID, &e.RunID, &e.Type, &e.Level, &e.Message, &data,
			&e.CreatedAt); err != nil {
			return nil, fmt.Errorf("list log drain batch scan: %w", err)
		}
		if data != nil {
			e.Data = json.RawMessage(data)
		}
		events = append(events, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list log drain batch: %w", err)
	}
	return events, nil
}

// PinLogDrainBatch ends the claimed batch at upTo, before it is sent. It reports
// false when the claim no longer holds the lease.
func (q *Queries) PinLogDrainBatch(ctx context.Context, claim domain.LogDrainClaim, upTo int64) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.PinLogDrainBatch")
	defer span.End()

	const query = `
		UPDATE log_drain_cursors SET batch_upto = $4
		WHERE project_id = $1 AND drain_id = $2 AND lease_owner = $3`
	tag, err := q.db.Exec(ctx, query, claim.Drain.ProjectID, claim.Drain.ID, claim.Token, upTo)
	if err != nil {
		return false, fmt.Errorf("pin log drain batch: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// AdvanceLogDrain moves the cursor to upTo, sets the failure count the next
// batch starts with and gives the lease back. It reports false, and writes
// nothing, when the claim no longer holds the lease.
func (q *Queries) AdvanceLogDrain(
	ctx context.Context, claim domain.LogDrainClaim, upTo int64, failures int,
) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AdvanceLogDrain")
	defer span.End()

	const query = `
		UPDATE log_drain_cursors
		SET last_seq = $4, batch_upto = NULL, lease_owner = NULL, lease_until = NULL,
		    failures = $5, next_attempt_at = NULL
		WHERE project_id = $1 AND drain_id = $2 AND lease_owner = $3`
	tag, err := q.db.Exec(ctx, query, claim.Drain.ProjectID, claim.Drain.ID, claim.Token, upTo, failures)
	if err != nil {
		return false, fmt.Errorf("advance log drain: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// DeferLogDrain gives the lease back without moving the cursor. It reports
// false, and writes nothing, when the claim no longer holds the lease.
func (q *Queries) DeferLogDrain(ctx context.Context, claim domain.LogDrainClaim, retry domain.LogDrainRetry) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeferLogDrain")
	defer span.End()

	const query = `
		UPDATE log_drain_cursors
		SET batch_upto = $4, failures = $5, next_attempt_at = now() + $6::interval,
		    lease_owner = NULL, lease_until = NULL
		WHERE project_id = $1 AND drain_id = $2 AND lease_owner = $3`
	tag, err := q.db.Exec(ctx, query,
		claim.Drain.ProjectID, claim.Drain.ID, claim.Token, retry.UpTo, retry.Failures, retry.Delay)
	if err != nil {
		return false, fmt.Errorf("defer log drain: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// SweepLogDrainFeed removes up to limit feed rows every drain of their project
// has passed, and up to limit rows older than retention. expired counts those of
// the second kind that some drain never received.
func (q *Queries) SweepLogDrainFeed(
	ctx context.Context, system SystemScope, retention time.Duration, limit int,
) (passed, expired int64, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepLogDrainFeed")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, 0, fmt.Errorf("sweep log drain feed: %w", err)
	}
	// Each project's rows are read by range, up to its slowest drain, so a long
	// backlog is not walked on every sweep.
	const passedQuery = `
		DELETE FROM log_drain_feed WHERE (project_id, seq) IN (
			SELECT f.project_id, f.seq
			FROM (
				SELECT d.project_id, min(COALESCE(c.last_seq, 0)) AS passed
				FROM log_drains d
				LEFT JOIN log_drain_cursors c ON c.project_id = d.project_id AND c.drain_id = d.id
				GROUP BY d.project_id) p
			JOIN log_drain_feed f ON f.project_id = p.project_id AND f.seq <= p.passed
			LIMIT $1)`
	tag, err := q.db.Exec(ctx, passedQuery, limit)
	if err != nil {
		return 0, 0, fmt.Errorf("sweep passed log drain runs: %w", err)
	}
	passed = tag.RowsAffected()

	const expiredQuery = `
		WITH gone AS (
			DELETE FROM log_drain_feed WHERE (project_id, seq) IN (
				SELECT project_id, seq FROM log_drain_feed
				WHERE created_at < now() - $1::interval
				ORDER BY created_at
				LIMIT $2)
			RETURNING project_id, seq, created_at
		)
		SELECT count(*) FROM gone g
		WHERE EXISTS (
			SELECT 1 FROM log_drains d
			LEFT JOIN log_drain_cursors c ON c.project_id = d.project_id AND c.drain_id = d.id
			WHERE d.project_id = g.project_id AND g.created_at >= d.created_at AND g.seq > COALESCE(c.last_seq, 0))`
	if err := q.db.QueryRow(ctx, expiredQuery, retention, limit).Scan(&expired); err != nil {
		return passed, 0, fmt.Errorf("sweep expired log drain runs: %w", err)
	}
	return passed, expired, nil
}
