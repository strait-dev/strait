package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// A usage lease lets one node count against a meter without touching its daily row. The
// invariants the statements here keep, which specs/usagelease models:
//
//   - usage_daily plus the shards is the committed usage, so a read of both in one
//     statement is exact.
//   - granted minus the shards is what a node may still count, so a grant and an exact
//     check subtract it from the room a limit has.
//   - Whatever takes a lease back or flushes it waits for the transactions counting into the
//     shards, which are short, and a take back deletes the shards, which makes later spends
//     find nothing.
//   - A spend counts on the shard of its connection and never looks for another.
//
// Lease rows are locked before their shards everywhere.

// usageLeaseShards is how many transactions can count into one lease without waiting.
const usageLeaseShards = 64

// usageLeaseLockTimeout bounds how long a grant waits behind exact checks.
const usageLeaseLockTimeout = "250ms"

// ErrUsageLeaseBusy is a grant that gave up waiting for the meter's lock.
var ErrUsageLeaseBusy = errors.New("usage lease: the meter's lock is busy")

// spendUsageLeaseSQL counts on the shard of the connection running it: a connection runs one
// transaction at a time, so it never waits for itself, and two connections wait for each other
// only when their process ids share a shard. A lease that is gone matches nothing. The
// arguments are placeholders, and from adds relations that must also have a row.
func spendUsageLeaseSQL(projectID, leaseID, amount, shards, from string) string {
	return `
	UPDATE usage_lease_shards s SET consumed = s.consumed + ` + amount + `
	FROM usage_leases l` + from + `
	WHERE l.id = ` + leaseID + ` AND l.project_id = ` + projectID + ` AND s.lease_id = l.id
		AND s.shard = pg_backend_pid() % ` + shards + `::int`
}

// SpendUsageLease counts amount on the project's lease in the caller's transaction. It
// reports false when the lease is gone, and the caller then decides against the limit.
func (q *Queries) SpendUsageLease(ctx context.Context, scope ProjectScope, leaseID string, amount int64) (bool, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("spend usage lease: %w", err)
	}
	tag, err := q.db.Exec(ctx, spendUsageLeaseSQL("$1", "$2", "$3", "$4", ""),
		projectID, leaseID, amount, usageLeaseShards)
	if err != nil {
		return false, fmt.Errorf("spend usage lease: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// UsageCommitted returns, for each window [froms[i], tos[i]) of the project's meter, what
// is counted and what is still leased, all from one snapshot.
func (q *Queries) UsageCommitted(ctx context.Context, scope ProjectScope, meter domain.UsageMeter, froms, tos []time.Time) ([]domain.UsageCommitted, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("read committed usage: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		WITH w AS (
			SELECT from_day, to_day, i
			FROM unnest($3::date[], $4::date[]) WITH ORDINALITY AS w(from_day, to_day, i)
		), held AS (
			SELECT l.day, COALESCE(l.granted, 0) AS granted, COALESCE(SUM(s.consumed), 0) AS consumed
			FROM usage_leases l
			LEFT JOIN usage_lease_shards s ON s.lease_id = l.id
			WHERE l.project_id = $1 AND l.meter = $2
				AND l.day >= (SELECT MIN(from_day) FROM w) AND l.day < (SELECT MAX(to_day) FROM w)
			GROUP BY l.id
		)
		SELECT
			LEAST(
				COALESCE((SELECT SUM(d.amount) FROM usage_daily d
					WHERE d.project_id = $1 AND d.meter = $2 AND d.day >= w.from_day AND d.day < w.to_day), 0)
				+ COALESCE((SELECT SUM(h.consumed) FROM held h WHERE h.day >= w.from_day AND h.day < w.to_day), 0),
				9223372036854775807)::bigint,
			LEAST(
				COALESCE((SELECT SUM(GREATEST(h.granted - h.consumed, 0)) FROM held h
					WHERE h.day >= w.from_day AND h.day < w.to_day), 0),
				9223372036854775807)::bigint
		FROM w ORDER BY w.i`,
		projectID, string(meter), froms, tos)
	if err != nil {
		return nil, fmt.Errorf("read committed usage: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[domain.UsageCommitted])
	if err != nil {
		return nil, fmt.Errorf("read committed usage: %w", err)
	}
	return out, nil
}

// CountUsageToCheck takes the advisory lock named lockKey and returns what is counted in each window
// [froms[i], tos[i]) of the project's meter, in one statement. A lock that is not free in time, or a
// read that fails, is returned as failure and leaves the caller's transaction able to go on; err is
// for a statement that could not be run at all.
func (q *Queries) CountUsageToCheck(ctx context.Context, scope ProjectScope, lockKey string, meter domain.UsageMeter,
	froms, tos []time.Time,
) (used []int64, failure string, err error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, "", fmt.Errorf("check usage: %w", err)
	}
	err = q.db.QueryRow(ctx, `SELECT used, COALESCE(failure, '') FROM usage_check_counts($1, $2, $3, $4::date[], $5::date[])`,
		lockKey, projectID, string(meter), froms, tos).Scan(&used, &failure)
	if err != nil {
		return nil, "", fmt.Errorf("check usage: %w", err)
	}
	return used, failure, nil
}

// ListUsageDaily returns the project's totals per day and meter with day in [from, to),
// including what leases have not flushed, oldest first.
func (q *Queries) ListUsageDaily(ctx context.Context, scope ProjectScope, from, to time.Time) ([]domain.UsageDailyAmount, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list usage: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT day, meter, LEAST(SUM(amount), 9223372036854775807)::bigint
		FROM (
			SELECT day, meter, amount FROM usage_daily
			WHERE project_id = $1 AND day >= $2 AND day < $3
			UNION ALL
			SELECT l.day, l.meter, s.consumed FROM usage_leases l
			JOIN usage_lease_shards s ON s.lease_id = l.id
			WHERE l.project_id = $1 AND l.day >= $2 AND l.day < $3 AND s.consumed > 0
		) counted
		GROUP BY day, meter
		ORDER BY day, meter`,
		projectID, from, to)
	if err != nil {
		return nil, fmt.Errorf("list usage: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[domain.UsageDailyAmount])
	if err != nil {
		return nil, fmt.Errorf("list usage: %w", err)
	}
	return out, nil
}

// GrantUsageLease leases a slice of what the grant's limits have left, adding to the lease
// the node holds or opening one. It runs in its own transaction, under the lock exact
// checks take, so it must not be called inside a caller's transaction. It returns an empty
// slice when nothing is left to lease, and ErrUsageLeaseBusy when exact checks held the
// lock too long.
//
//nolint:maintidx // One transaction under the admission locks, from reading the room to writing the lease.
func (q *Queries) GrantUsageLease(ctx context.Context, scope ProjectScope, grant domain.UsageLeaseGrant) (domain.UsageLeaseSlice, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GrantUsageLease")
	defer span.End()

	var slice domain.UsageLeaseSlice
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return slice, fmt.Errorf("grant usage lease: %w", err)
	}
	if len(grant.Limits) == 0 {
		err = q.db.QueryRow(ctx, `
			WITH opened AS (
				INSERT INTO usage_leases (project_id, meter, day, expires_at)
				VALUES ($1, $2, $3, now() + make_interval(secs => $4))
				RETURNING id
			), sharded AS (
				INSERT INTO usage_lease_shards (lease_id, shard)
				SELECT opened.id, n FROM opened, generate_series(0, $5::int - 1) AS n
			)
			SELECT id::text FROM opened`,
			projectID, string(grant.Meter), grant.Day, grant.TTL.Seconds(), usageLeaseShards).Scan(&slice.LeaseID)
		if err != nil {
			return slice, fmt.Errorf("open usage lease: %w", err)
		}
		return slice, nil
	}

	var froms, tos []time.Time
	var limits, stretches []int64
	for _, l := range grant.Limits {
		froms = append(froms, l.From)
		tos = append(tos, l.To)
		limits = append(limits, l.Limit)
		stretches = append(stretches, l.LastStretch)
	}
	batch := &pgx.Batch{}
	batch.Queue(`SELECT set_config('lock_timeout', $1, true)`, usageLeaseLockTimeout)
	batch.Queue(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, grant.LockKey)
	batch.Queue(`
		WITH w AS (
			SELECT from_day, to_day, lim, stretch
			FROM unnest($3::date[], $4::date[], $5::bigint[], $6::bigint[]) AS w(from_day, to_day, lim, stretch)
		), held AS (
			SELECT l.day, GREATEST(COALESCE(l.granted, 0), COALESCE(SUM(s.consumed), 0)) AS n
			FROM usage_leases l
			LEFT JOIN usage_lease_shards s ON s.lease_id = l.id
			WHERE l.project_id = $1 AND l.meter = $2
				AND l.day >= (SELECT MIN(from_day) FROM w) AND l.day < (SELECT MAX(to_day) FROM w)
			GROUP BY l.id
		), room AS (
			SELECT MIN(w.lim::numeric - w.stretch
				- COALESCE((SELECT SUM(d.amount) FROM usage_daily d
					WHERE d.project_id = $1 AND d.meter = $2 AND d.day >= w.from_day AND d.day < w.to_day), 0)
				- COALESCE((SELECT SUM(h.n) FROM held h WHERE h.day >= w.from_day AND h.day < w.to_day), 0)) AS n
			FROM w
		), slice AS (
			SELECT LEAST(div(n, $7::numeric), $8)::bigint AS n FROM room WHERE n >= $7
		), topped AS (
			UPDATE usage_leases l SET granted = l.granted + slice.n, expires_at = now() + make_interval(secs => $10)
			FROM slice
			WHERE l.id = NULLIF($9, '')::uuid AND l.project_id = $1 AND l.meter = $2 AND l.day = $11
				AND l.granted IS NOT NULL
			RETURNING l.id
		), opened AS (
			INSERT INTO usage_leases (project_id, meter, day, granted, expires_at)
			SELECT $1, $2, $11, slice.n, now() + make_interval(secs => $10) FROM slice
			WHERE NOT EXISTS (SELECT 1 FROM topped)
			RETURNING id
		), sharded AS (
			INSERT INTO usage_lease_shards (lease_id, shard)
			SELECT opened.id, n FROM opened, generate_series(0, $12::int - 1) AS n
		)
		SELECT leased.id::text, slice.n
		FROM (SELECT id FROM topped UNION ALL SELECT id FROM opened) leased, slice`,
		projectID, string(grant.Meter), froms, tos, limits, stretches,
		grant.Share, grant.MaxSlice, grant.LeaseID, grant.TTL.Seconds(), grant.Day, usageLeaseShards)

	err = q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		if err := drain(results, 2); err != nil {
			return err
		}
		err := results.QueryRow().Scan(&slice.LeaseID, &slice.Amount)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == pgLockNotAvailable {
		return domain.UsageLeaseSlice{}, ErrUsageLeaseBusy
	}
	if err != nil {
		return domain.UsageLeaseSlice{}, fmt.Errorf("grant usage lease: %w", err)
	}
	return slice, nil
}

// FlushUsageLeases moves what the leases have counted into usage_daily and renews them for
// ttl. It returns the leases that still exist. A shard a transaction is counting into is
// waited for, as a take back waits, so everything counted before the flush reaches the day.
func (q *Queries) FlushUsageLeases(ctx context.Context, system SystemScope, leaseIDs []string, ttl time.Duration) ([]string, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FlushUsageLeases")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("flush usage leases: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		WITH held AS (
			SELECT id, project_id, day, meter FROM usage_leases
			WHERE id = ANY($1::uuid[])
			ORDER BY id FOR NO KEY UPDATE
		), taken AS (
			SELECT s.lease_id, s.shard, s.consumed FROM usage_lease_shards s
			JOIN held h ON h.id = s.lease_id
			WHERE s.consumed > 0
			ORDER BY s.lease_id, s.shard
			FOR UPDATE OF s
		), zeroed AS (
			UPDATE usage_lease_shards s SET consumed = 0
			FROM taken t WHERE s.lease_id = t.lease_id AND s.shard = t.shard
		), counted AS (
			SELECT lease_id, SUM(consumed) AS n FROM taken GROUP BY lease_id
		), folded AS (
			INSERT INTO usage_daily (project_id, day, meter, shard, amount)
			SELECT h.project_id, h.day, h.meter, `+usageDailyShard+`, LEAST(SUM(c.n), 9223372036854775807)::bigint
			FROM held h JOIN counted c ON c.lease_id = h.id
			GROUP BY h.project_id, h.day, h.meter
			ORDER BY h.project_id, h.day, h.meter
			ON CONFLICT (project_id, day, meter, shard) DO UPDATE SET
				amount = LEAST(usage_daily.amount::numeric + EXCLUDED.amount, 9223372036854775807)::bigint,
				updated_at = NOW()
		), renewed AS (
			UPDATE usage_leases l SET
				expires_at = now() + make_interval(secs => $2),
				granted = CASE WHEN l.granted IS NULL THEN NULL
					ELSE GREATEST(l.granted - COALESCE((SELECT c.n FROM counted c WHERE c.lease_id = l.id), 0), 0)::bigint END
			FROM held h WHERE l.id = h.id
		)
		SELECT id::text FROM usage_leases WHERE id = ANY($1::uuid[])`,
		leaseIDs, ttl.Seconds())
	if err != nil {
		return nil, fmt.Errorf("flush usage leases: %w", err)
	}
	alive, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("flush usage leases: %w", err)
	}
	return alive, nil
}

// takeBackUsageLeases deletes the leases that held selects, after moving what they counted
// into usage_daily. It waits for the transactions counting into them.
const takeBackUsageLeases = `
	WITH held AS (
		SELECT id, project_id, day, meter FROM usage_leases %s
	), gone AS (
		DELETE FROM usage_lease_shards s USING held h WHERE s.lease_id = h.id
		RETURNING h.project_id, h.day, h.meter, s.consumed
	), folded AS (
		INSERT INTO usage_daily (project_id, day, meter, shard, amount)
		SELECT project_id, day, meter, ` + usageDailyShard + `, LEAST(SUM(consumed), 9223372036854775807)::bigint
		FROM gone
		GROUP BY project_id, day, meter
		HAVING SUM(consumed) > 0
		ORDER BY project_id, day, meter
		ON CONFLICT (project_id, day, meter, shard) DO UPDATE SET
			amount = LEAST(usage_daily.amount::numeric + EXCLUDED.amount, 9223372036854775807)::bigint,
			updated_at = NOW()
	)
	DELETE FROM usage_leases l USING held h WHERE l.id = h.id`

var (
	revokeUsageLeases = fmt.Sprintf(takeBackUsageLeases,
		`WHERE project_id = $1 AND meter = $2 AND day >= $3 AND day < $4 ORDER BY id FOR NO KEY UPDATE`)
	returnUsageLeases = fmt.Sprintf(takeBackUsageLeases,
		`WHERE id = ANY($1::uuid[]) ORDER BY id FOR NO KEY UPDATE`)
	reapUsageLeases = fmt.Sprintf(takeBackUsageLeases,
		`WHERE expires_at < now() ORDER BY id FOR NO KEY UPDATE LIMIT $1`)
)

// RevokeUsageLeases takes back every lease of the project's meter with a day in
// [from, to), in the caller's transaction, and reports how many. An exact check calls it
// before it refuses what would fit without the leases.
func (q *Queries) RevokeUsageLeases(ctx context.Context, scope ProjectScope, meter domain.UsageMeter, from, to time.Time) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RevokeUsageLeases")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("revoke usage leases: %w", err)
	}
	tag, err := q.db.Exec(ctx, revokeUsageLeases, projectID, string(meter), from, to)
	if err != nil {
		return 0, fmt.Errorf("revoke usage leases: %w", err)
	}
	return tag.RowsAffected(), nil
}

// ReturnUsageLeases gives back a node's own leases and reports how many still existed.
func (q *Queries) ReturnUsageLeases(ctx context.Context, system SystemScope, leaseIDs []string) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReturnUsageLeases")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("return usage leases: %w", err)
	}
	tag, err := q.db.Exec(ctx, returnUsageLeases, leaseIDs)
	if err != nil {
		return 0, fmt.Errorf("return usage leases: %w", err)
	}
	return tag.RowsAffected(), nil
}

// ReapUsageLeases takes back up to limit leases whose node stopped renewing them.
func (q *Queries) ReapUsageLeases(ctx context.Context, system SystemScope, limit int) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReapUsageLeases")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("reap usage leases: %w", err)
	}
	tag, err := q.db.Exec(ctx, reapUsageLeases, limit)
	if err != nil {
		return 0, fmt.Errorf("reap usage leases: %w", err)
	}
	return tag.RowsAffected(), nil
}
