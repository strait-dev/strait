package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The log drain's feed and cursors. The models are specs/logdrain/LogDrain.tla
// and specs/logdrainpending/LogDrainPending.tla.

// OutboxLogDrainRun is a finished run the event relay hands to the log drains of
// its project.
type OutboxLogDrainRun struct {
	ProjectID string
	RunID     string
	// EventID, EventSeq and EventVersion are of the event that announced the run's end.
	EventID      string
	EventSeq     int64
	EventVersion int
}

// CreateOutboxLogDrainRuns appends the runs to the feed, in order, and marks the
// drains of their projects as behind, in one statement. Only the fenced relay
// pass calls it: that keeps seq in commit order, which the cursors rely on.
func (q *Queries) CreateOutboxLogDrainRuns(ctx context.Context, system SystemScope, runs []OutboxLogDrainRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateOutboxLogDrainRuns")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("create log drain runs: %w", err)
	}
	if len(runs) == 0 {
		return nil
	}
	var (
		projects = make([]string, len(runs))
		ids      = make([]string, len(runs))
		eventIDs = make([]*string, len(runs))
		seqs     = make([]int64, len(runs))
		versions = make([]int, len(runs))
	)
	for i := range runs {
		projects[i], ids[i] = runs[i].ProjectID, runs[i].RunID
		eventIDs[i], seqs[i], versions[i] = outboxNullable(runs[i].EventID), runs[i].EventSeq, max(runs[i].EventVersion, 1)
	}
	// Cursor rows are locked in key order. FOR KEY SHARE passes over a drain
	// deleted while the statement ran, where the foreign key would fail it.
	//
	// run-kinds: all. It reads the environment of a run; the relay chooses the runs, from run events.
	const query = `
		WITH fed AS (
			INSERT INTO log_drain_feed (project_id, run_id, environment_id, event_id, event_seq, event_version)
			SELECT f.project_id, f.run_id, (SELECT r.environment_id FROM runs r WHERE r.id = f.run_id),
			       f.event_id, NULLIF(f.event_seq, 0), f.event_version
			FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::bigint[], $5::integer[])
			     WITH ORDINALITY AS f(project_id, run_id, event_id, event_seq, event_version, position)
			ORDER BY f.position
			RETURNING project_id, seq
		), heads AS (
			SELECT project_id, max(seq) AS head FROM fed GROUP BY project_id
		), listening AS (
			SELECT d.project_id, d.id, d.environment_id, h.head
			FROM heads h
			JOIN log_drains d ON d.project_id = h.project_id
			ORDER BY d.project_id, d.id
			FOR KEY SHARE OF d
		)
		INSERT INTO log_drain_cursors (project_id, drain_id, environment_id, fed_seq)
		SELECT project_id, id, environment_id, head FROM listening
		ON CONFLICT (project_id, drain_id) DO UPDATE SET fed_seq = GREATEST(log_drain_cursors.fed_seq, EXCLUDED.fed_seq)`
	if _, err := q.db.Exec(ctx, query, projects, ids, eventIDs, seqs, versions); err != nil {
		return fmt.Errorf("create log drain runs: %w", err)
	}
	return nil
}

// ClaimLogDrains leases up to limit enabled drains that have runs to send, the
// longest unserved first, and fixes each one's batch to at most batchRuns runs.
// A drain has one holder at a time. A batch already fixed, by a failed or an
// expired attempt, is claimed unchanged. A drain whose credentials cannot be
// read is left out and named in the error, beside the claims of the others.
// A claim waits for a relay pass that holds the drain's cursor row, which lasts
// one batch.
//
// Between the moment a batch could be claimed and the claim, the drain waited for
// Strait: its workers were down or busy, or something held them back. The claim
// moves failing_since forward by that wait. After a wait of over a minute it
// also starts working_since again, so runs that waited keep their whole
// retention. A batch that is overdue by then is marked so, and the holder of the
// claim passes it with DropOverdueLogDrainRuns.
//
// While an operator has paused deliveries it claims nothing, so that time is
// waiting for Strait too and does not count as failing.
//
//nolint:maintidx // One claim statement and one destination per column.
func (q *Queries) ClaimLogDrains(
	ctx context.Context, system SystemScope, limit, batchRuns int, lease, retention time.Duration,
) ([]domain.LogDrainClaim, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimLogDrains")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("claim log drains: %w", err)
	}
	if limit <= 0 {
		return nil, nil
	}
	// Only the drains behind their feed are read, through a partial index. The
	// EXISTS check drops a drain whose unsent rows retention removed. OFFSET 0
	// keeps the planner from joining every drain first: it cannot estimate how
	// many rows have fed_seq past last_seq.
	//
	// The candidates are picked without a lock, then locked in key order, so two
	// claims and the relay never wait on each other in a cycle. A lock taken
	// after another claim or the relay released it is checked again: a drain that
	// is no longer free or behind is left out, and the update names last_seq as
	// read, so a claim computed before another node moved the cursor writes
	// nothing.
	const query = `
		WITH picked AS MATERIALIZED (
			SELECT c.project_id, c.drain_id
			FROM log_drain_cursors c
			CROSS JOIN LATERAL (
				SELECT d.created_at FROM log_drains d
				WHERE d.id = c.drain_id AND d.project_id = c.project_id AND d.enabled
				  AND EXISTS (
					SELECT 1 FROM log_drain_feed f
					WHERE f.project_id = c.project_id AND f.seq > c.last_seq AND f.created_at >= d.created_at)
				OFFSET 0
			) d
			WHERE c.fed_seq > c.last_seq
			  AND (c.lease_until IS NULL OR c.lease_until <= now())
			  AND (c.next_attempt_at IS NULL OR c.next_attempt_at <= now())
			  AND NOT deliveries_paused()
			ORDER BY c.last_attempt_at NULLS FIRST, c.drain_id
			LIMIT $1
		), locked AS MATERIALIZED (
			SELECT l.project_id, l.drain_id, l.last_seq, l.created_at,
			       GREATEST(now() - GREATEST(l.last_attempt_at, l.next_attempt_at, l.lease_until,
			           (SELECT f.created_at FROM log_drain_feed f
			            WHERE f.project_id = l.project_id AND f.seq > l.last_seq AND f.created_at >= l.created_at
			            ORDER BY f.seq LIMIT 1)), interval '0') AS waited
			FROM (SELECT project_id, drain_id FROM picked ORDER BY project_id, drain_id) p
			CROSS JOIN LATERAL (
				SELECT c.project_id, c.drain_id, c.last_seq, d.created_at,
				       c.last_attempt_at, c.next_attempt_at, c.lease_until
				FROM log_drain_cursors c
				JOIN log_drains d ON d.id = c.drain_id AND d.project_id = c.project_id
				WHERE c.project_id = p.project_id AND c.drain_id = p.drain_id
				  AND c.fed_seq > c.last_seq
				  AND (c.lease_until IS NULL OR c.lease_until <= now())
				  AND (c.next_attempt_at IS NULL OR c.next_attempt_at <= now())
				  AND NOT deliveries_paused()
				FOR UPDATE OF c
			) l
		), claimed AS (
			UPDATE log_drain_cursors c
			SET batch_upto = COALESCE(c.batch_upto,
			        (SELECT max(b.seq) FROM (
				        SELECT f.seq FROM log_drain_feed f
				        WHERE f.project_id = locked.project_id AND f.seq > locked.last_seq AND f.created_at >= locked.created_at
				        ORDER BY f.seq
				        LIMIT $2) b)),
			    lease_owner = $3, lease_until = now() + $4::interval, last_attempt_at = now(),
			    failing_since = c.failing_since + locked.waited,
			    working_since = CASE WHEN c.working_since IS NOT NULL AND locked.waited > interval '1 minute'
			                         THEN now() ELSE c.working_since END
			FROM locked
			WHERE c.project_id = locked.project_id AND c.drain_id = locked.drain_id
			  AND c.last_seq = locked.last_seq
			  AND (c.lease_until IS NULL OR c.lease_until <= now())
			  AND (c.next_attempt_at IS NULL OR c.next_attempt_at <= now())
			RETURNING c.project_id, c.drain_id, c.last_seq, c.batch_upto, c.failures, c.failing_since, c.working_since
		)
		SELECT d.id::text, d.project_id::text, d.name, d.drain_type, d.endpoint_url, d.auth_type, d.auth_config,
		       d.level_filter, d.enabled, d.created_at, d.updated_at,
		       claimed.last_seq, claimed.batch_upto, claimed.failures,
		       COALESCE(now() - claimed.failing_since, interval '0'),
		       COALESCE(claimed.working_since <= now() - $5::interval, false) AND NOT EXISTS (
		           SELECT 1 FROM log_drain_feed f
		           WHERE f.project_id = claimed.project_id AND f.seq > claimed.last_seq AND f.seq <= claimed.batch_upto
		             AND f.created_at >= GREATEST(d.created_at, now() - $5::interval))
		FROM claimed
		JOIN log_drains d ON d.id = claimed.drain_id AND d.project_id = claimed.project_id`

	token := domain.NewIDString()
	rows, err := q.db.Query(ctx, query, limit, batchRuns, token, lease, retention)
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
			&claim.After, &claim.UpTo, &claim.Failures, &claim.FailingFor, &claim.Overdue); err != nil {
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

	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	const query = `
		SELECT f.seq, f.created_at, e.id::text, e.run_id::text, e.type, COALESCE(e.level, ''),
		       COALESCE(e.message, ''), e.data, e.created_at,
		       COALESCE(f.event_id::text, ''), COALESCE(f.event_seq, 0), f.event_version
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
			&e.CreatedAt, &item.EventID, &item.EventSeq, &item.EventVersion); err != nil {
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

// logDrainAnswerSQL writes what the endpoint's answer says about the drain. $1 is the verdict and $2 the
// error, in every statement that uses it.
const logDrainAnswerSQL = `
	failing_since = CASE $1::text WHEN 'accepted' THEN NULL WHEN 'failed' THEN COALESCE(failing_since, now()) ELSE failing_since END,
	working_since = CASE $1::text WHEN 'accepted' THEN COALESCE(working_since, now()) WHEN 'failed' THEN NULL ELSE working_since END,
	last_error = COALESCE(NULLIF($2::text, ''), last_error),
	last_error_at = CASE WHEN $2::text = '' THEN last_error_at ELSE now() END`

// AdvanceLogDrain moves the cursor to upTo, sets the failure count the next
// batch starts with, writes what the endpoint answered and gives the lease back.
// It reports false, and writes nothing, when the claim no longer holds the lease.
func (q *Queries) AdvanceLogDrain(
	ctx context.Context, claim domain.LogDrainClaim, upTo int64, failures int, answer domain.LogDrainAnswer,
) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AdvanceLogDrain")
	defer span.End()

	// next_attempt_at says when the drain was free again, so a claim can tell how long it waited.
	const query = `
		UPDATE log_drain_cursors
		SET last_seq = $6, batch_upto = NULL, lease_owner = NULL, lease_until = NULL,
		    failures = $7, next_attempt_at = now(),` + logDrainAnswerSQL + `
		WHERE project_id = $3 AND drain_id = $4 AND lease_owner = $5`
	tag, err := q.db.Exec(ctx, query, string(answer.Verdict), answer.Error,
		claim.Drain.ProjectID, claim.Drain.ID, claim.Token, upTo, failures)
	if err != nil {
		return false, fmt.Errorf("advance log drain: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// maxDeadRunIDs bounds the run ids one audit entry names; run_count says how
// many there were.
const maxDeadRunIDs = 100

// RecordLogDrainDead appends an entry to the project's audit record that the
// drain gave up on runs: which drain, which runs (the first maxDeadRunIDs), and
// why. The worker calls it before AdvanceLogDrain passes them, so a cursor
// never passes a run that nobody was told about. A call repeated after a lost
// lease records the entry twice.
func (q *Queries) RecordLogDrainDead(
	ctx context.Context, system SystemScope, claim domain.LogDrainClaim, dead domain.LogDrainDead,
) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordLogDrainDead")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return fmt.Errorf("record log drain dead: %w", err)
	}
	ids := dead.RunIDs[:min(len(dead.RunIDs), maxDeadRunIDs)]
	if err := q.recordDroppedRuns(ctx, claim, dead.Reason, int64(len(dead.RunIDs)), ids, map[string]any{
		"status_code": dead.StatusCode,
		"event_count": dead.Events,
	}); err != nil {
		return fmt.Errorf("record log drain dead: %w", err)
	}
	return nil
}

// recordDroppedRuns appends that the claimed drain passed count runs without sending them, and adds more to the
// details.
func (q *Queries) recordDroppedRuns(
	ctx context.Context, claim domain.LogDrainClaim, reason string, count int64, ids []string, more map[string]any,
) error {
	details := map[string]any{"run_count": count, "run_ids": ids, "reason": reason}
	maps.Copy(details, more)
	return q.recordLogDrain(ctx, claim, domain.AuditActionLogDrainRunsDropped, details)
}

// recordLogDrain appends an entry about the claimed drain, with its name, to its project's audit record. It
// keeps details.
func (q *Queries) recordLogDrain(ctx context.Context, claim domain.LogDrainClaim, action string, details map[string]any) error {
	details["drain_name"] = claim.Drain.Name
	encoded, err := json.Marshal(details)
	if err != nil {
		return fmt.Errorf("encode %s details: %w", action, err)
	}
	return q.AppendAuditEvents(ctx, &domain.AuditEvent{
		ProjectID:    claim.Drain.ProjectID,
		ActorID:      auditSystemActor,
		ActorType:    auditSystemActor,
		Action:       action,
		ResourceType: "log_drain",
		ResourceID:   claim.Drain.ID,
		Details:      encoded,
	})
}

// overdueLogDrainRuns bounds what one DropOverdueLogDrainRuns passes. A claim's
// batch is far smaller, so the bound never ends inside one.
const overdueLogDrainRuns = 10_000

// DropOverdueLogDrainRuns passes the runs at the head of a claimed drain that are
// older than retention, the claimed batch and the ones after it, and names them
// in the project's audit record. Both writes are one transaction that holds the
// lease, so no run is passed without a word. It returns how many runs it passed,
// and false when the claim no longer holds the lease. The caller checks
// claim.Overdue, which says that the drain works and the whole batch is too old.
func (q *Queries) DropOverdueLogDrainRuns(
	ctx context.Context, system SystemScope, claim domain.LogDrainClaim, retention time.Duration,
) (runs int64, held bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DropOverdueLogDrainRuns")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, false, fmt.Errorf("drop overdue log drain runs: %w", err)
	}
	const overdueQuery = `
		SELECT count(*), COALESCE(max(o.seq), 0), COALESCE((array_agg(o.run_id::text ORDER BY o.seq))[1:$6], '{}')
		FROM (
			SELECT f.seq, f.run_id FROM log_drain_feed f
			WHERE f.project_id = $1 AND f.seq > $2 AND f.created_at >= $3
			  AND (f.seq <= $7 OR f.seq < COALESCE((
				SELECT y.seq FROM log_drain_feed y
				WHERE y.project_id = $1 AND y.seq > $2 AND y.created_at >= GREATEST($3, now() - $4::interval)
				ORDER BY y.seq LIMIT 1), 9223372036854775807))
			ORDER BY f.seq
			LIMIT $5) o`
	//nolint:gosec // G101 takes the lease's owner for a credential; the query holds none.
	const passQuery = `
		UPDATE log_drain_cursors
		SET last_seq = $4, batch_upto = NULL, lease_owner = NULL, lease_until = NULL, next_attempt_at = now()
		WHERE project_id = $1 AND drain_id = $2 AND lease_owner = $3`
	err = q.withTxInheritKeys(ctx, func(tx *Queries) error {
		var (
			last int64
			ids  []string
		)
		drain := &claim.Drain
		if err := tx.db.QueryRow(ctx, overdueQuery, drain.ProjectID, claim.After, drain.CreatedAt, retention,
			overdueLogDrainRuns, maxDeadRunIDs, claim.UpTo).Scan(&runs, &last, &ids); err != nil {
			return fmt.Errorf("read overdue runs: %w", err)
		}
		tag, err := tx.db.Exec(ctx, passQuery, drain.ProjectID, drain.ID, claim.Token, max(last, claim.UpTo))
		if err != nil {
			return fmt.Errorf("pass overdue runs: %w", err)
		}
		if held = tag.RowsAffected() > 0; !held || runs == 0 {
			return nil
		}
		return tx.recordDroppedRuns(ctx, claim, domain.LogDrainDeadOverdue, runs, ids, nil)
	})
	if err != nil {
		return 0, false, fmt.Errorf("drop overdue log drain runs: %w", err)
	}
	if !held {
		return 0, false, nil
	}
	return runs, true, nil
}

// StopLogDrain turns a claimed drain off and says so in the project's audit
// record, in one transaction that holds the lease. The cursor and the batch stay,
// so the drain goes on from there when a person turns it on again. It reports
// false, and writes nothing, when the claim no longer holds the lease or the
// drain is off or gone already.
func (q *Queries) StopLogDrain(
	ctx context.Context, system SystemScope, claim domain.LogDrainClaim, stop domain.LogDrainStop,
) (stopped bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.StopLogDrain")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return false, fmt.Errorf("stop log drain: %w", err)
	}
	// The drain before its cursor, as UpdateLogDrain and the delete of a drain take them.
	const lockQuery = `SELECT true FROM log_drains WHERE id = $1 AND project_id = $2 AND enabled FOR NO KEY UPDATE`
	const cursorQuery = `
		UPDATE log_drain_cursors
		SET stopped_at = now(), failing_since = COALESCE(failing_since, now()), working_since = NULL,
		    last_error = $6, last_error_at = now(), batch_upto = $4, failures = $5,
		    next_attempt_at = NULL, lease_owner = NULL, lease_until = NULL
		WHERE project_id = $1 AND drain_id = $2 AND lease_owner = $3
		RETURNING failing_since`
	const drainQuery = `UPDATE log_drains SET enabled = false, updated_at = now() WHERE id = $1 AND project_id = $2`
	drain := &claim.Drain
	err = q.withTxInheritKeys(ctx, func(tx *Queries) error {
		var enabled bool
		if err := tx.db.QueryRow(ctx, lockQuery, drain.ID, drain.ProjectID).Scan(&enabled); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("lock drain: %w", err)
		}
		var failingSince time.Time
		if err := tx.db.QueryRow(ctx, cursorQuery, drain.ProjectID, drain.ID, claim.Token, stop.UpTo, stop.Failures,
			stop.Error).Scan(&failingSince); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("write cursor: %w", err)
		}
		if _, err := tx.db.Exec(ctx, drainQuery, drain.ID, drain.ProjectID); err != nil {
			return fmt.Errorf("turn drain off: %w", err)
		}
		stopped = true
		return tx.recordLogDrain(ctx, claim, domain.AuditActionLogDrainStopped, map[string]any{
			"failing_since": failingSince.UTC().Format(time.RFC3339),
			"last_error":    stop.Error, "status_code": stop.StatusCode,
		})
	})
	if err != nil {
		return false, fmt.Errorf("stop log drain: %w", err)
	}
	return stopped, nil
}

// DeferLogDrain writes what the endpoint answered and gives the lease back without moving the cursor. It reports
// false, and writes nothing, when the claim no longer holds the lease.
func (q *Queries) DeferLogDrain(ctx context.Context, claim domain.LogDrainClaim, retry domain.LogDrainRetry) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeferLogDrain")
	defer span.End()

	const query = `
		UPDATE log_drain_cursors
		SET batch_upto = $6, failures = $7, next_attempt_at = now() + $8::interval,
		    lease_owner = NULL, lease_until = NULL,` + logDrainAnswerSQL + `
		WHERE project_id = $3 AND drain_id = $4 AND lease_owner = $5`
	tag, err := q.db.Exec(ctx, query, string(retry.Answer.Verdict), retry.Answer.Error,
		claim.Drain.ProjectID, claim.Drain.ID, claim.Token, retry.UpTo, retry.Failures, retry.Delay)
	if err != nil {
		return false, fmt.Errorf("defer log drain: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// SweepLogDrainFeed moves up to limit drains that are off past their runs older
// than retention, then removes up to limit feed rows every drain of their project
// has passed and up to limit rows older than retention that no drain needs. It
// then takes up to limit drains with nothing left to receive off the claim's
// list. A run that a drain which is on has not passed stays, whatever its age: a
// working drain drops it with an audit entry, and a failing one stops first.
//
//nolint:maintidx // The deletes and cursor repairs of one sweep, in order.
func (q *Queries) SweepLogDrainFeed(
	ctx context.Context, system SystemScope, retention time.Duration, limit int,
) (sweep domain.LogDrainSweep, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SweepLogDrainFeed")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return sweep, fmt.Errorf("sweep log drain feed: %w", err)
	}
	// A drain that is off passes its old runs, unless they end inside a batch whose
	// end is fixed: the endpoint may have accepted that batch, and what is left of
	// it would be sent with another token. The cursors are locked in key order.
	const offQuery = `
		WITH off AS MATERIALIZED (
			SELECT c.project_id, c.drain_id, c.last_seq, old.upto, old.runs
			FROM log_drain_cursors c
			JOIN log_drains d ON d.id = c.drain_id AND d.project_id = c.project_id
			CROSS JOIN LATERAL (
				SELECT max(f.seq) AS upto, count(*) AS runs FROM log_drain_feed f
				WHERE f.project_id = c.project_id AND f.seq > c.last_seq AND f.created_at >= d.created_at
				  AND f.seq < COALESCE((
					SELECT y.seq FROM log_drain_feed y
					WHERE y.project_id = c.project_id AND y.seq > c.last_seq
					  AND y.created_at >= GREATEST(d.created_at, now() - $1::interval)
					ORDER BY y.seq LIMIT 1), 9223372036854775807)) old
			WHERE NOT d.enabled AND c.fed_seq > c.last_seq
			  AND (c.lease_until IS NULL OR c.lease_until <= now())
			  AND old.runs > 0 AND old.upto >= COALESCE(c.batch_upto, 0)
			LIMIT $2
		), locked AS MATERIALIZED (
			SELECT l.project_id, l.drain_id, o.last_seq, o.upto, o.runs
			FROM (SELECT * FROM off ORDER BY project_id, drain_id) o
			CROSS JOIN LATERAL (
				SELECT c.project_id, c.drain_id FROM log_drain_cursors c
				WHERE c.project_id = o.project_id AND c.drain_id = o.drain_id AND c.last_seq = o.last_seq
				  AND (c.lease_until IS NULL OR c.lease_until <= now())
				FOR UPDATE OF c
			) l
		), moved AS (
			UPDATE log_drain_cursors c
			SET last_seq = locked.upto, batch_upto = NULL
			FROM locked
			WHERE c.project_id = locked.project_id AND c.drain_id = locked.drain_id
			RETURNING locked.runs
		)
		SELECT COALESCE(sum(runs), 0)::bigint FROM moved`
	if err := q.db.QueryRow(ctx, offQuery, retention, limit).Scan(&sweep.Expired); err != nil {
		return sweep, fmt.Errorf("pass old runs of log drains that are off: %w", err)
	}

	// Each project's rows are read by range, up to its slowest drain, so a long
	// backlog is not walked on every sweep.
	//nolint:gosec // G101: SQL text, no credential.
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
		return sweep, fmt.Errorf("sweep passed log drain runs: %w", err)
	}
	sweep.Passed = tag.RowsAffected()

	// What no drain needs: the runs of a project without one, and the ones fed
	// before its drains were created.
	const unneededQuery = `
		DELETE FROM log_drain_feed WHERE (project_id, seq) IN (
			SELECT f.project_id, f.seq FROM log_drain_feed f
			WHERE f.created_at < now() - $1::interval
			  AND NOT EXISTS (
				SELECT 1 FROM log_drains d
				LEFT JOIN log_drain_cursors c ON c.project_id = d.project_id AND c.drain_id = d.id
				WHERE d.project_id = f.project_id AND f.created_at >= d.created_at AND f.seq > COALESCE(c.last_seq, 0))
			ORDER BY f.created_at
			LIMIT $2)`
	if _, err := q.db.Exec(ctx, unneededQuery, retention, limit); err != nil {
		return sweep, fmt.Errorf("sweep unneeded log drain runs: %w", err)
	}

	// A drain created while a relay pass ran can have a run fed past it with no
	// mark. This statement lists such a drain again, also when it is off: it raises the mark and never
	// lowers it, so it cannot undo a later feed.
	const repairQuery = `
		INSERT INTO log_drain_cursors AS c (project_id, drain_id, environment_id, fed_seq)
		SELECT d.project_id, d.id, d.environment_id, h.head
		FROM log_drains d
		CROSS JOIN LATERAL (
			SELECT max(f.seq) AS head FROM log_drain_feed f
			WHERE f.project_id = d.project_id AND f.created_at >= d.created_at) h
		LEFT JOIN log_drain_cursors k ON k.project_id = d.project_id AND k.drain_id = d.id
		WHERE h.head > COALESCE(k.fed_seq, 0) AND h.head > COALESCE(k.last_seq, 0)
		ORDER BY d.project_id, d.id
		LIMIT $1
		ON CONFLICT (project_id, drain_id) DO UPDATE SET fed_seq = GREATEST(c.fed_seq, EXCLUDED.fed_seq)`
	if _, err := q.db.Exec(ctx, repairQuery, limit); err != nil {
		return sweep, fmt.Errorf("repair log drain cursors: %w", err)
	}
	// The cursors are locked in key order, as a claim locks them. The update
	// writes only while the marks are the ones the statement read: a run fed in
	// between keeps its drain listed.
	const settleQuery = `
		WITH idle AS (
			SELECT c.project_id, c.drain_id, c.fed_seq, c.last_seq
			FROM log_drain_cursors c
			JOIN log_drains d ON d.id = c.drain_id AND d.project_id = c.project_id
			WHERE c.fed_seq > c.last_seq
			  AND (c.lease_until IS NULL OR c.lease_until <= now())
			  AND NOT EXISTS (
				SELECT 1 FROM log_drain_feed f
				WHERE f.project_id = c.project_id AND f.seq > c.last_seq AND f.created_at >= d.created_at)
			LIMIT $1
		), locked AS MATERIALIZED (
			SELECT i.project_id, i.drain_id, i.fed_seq, i.last_seq
			FROM (SELECT * FROM idle ORDER BY project_id, drain_id) i
			CROSS JOIN LATERAL (
				SELECT c.project_id FROM log_drain_cursors c
				WHERE c.project_id = i.project_id AND c.drain_id = i.drain_id
				FOR UPDATE OF c
			) l
		), settled AS (
			UPDATE log_drain_cursors c
			SET fed_seq = c.last_seq
			FROM locked
			WHERE c.project_id = locked.project_id AND c.drain_id = locked.drain_id
			  AND c.fed_seq = locked.fed_seq AND c.last_seq = locked.last_seq
			RETURNING 1
		)
		SELECT (SELECT count(*) FROM log_drain_cursors WHERE fed_seq > last_seq) - (SELECT count(*) FROM settled)`
	if err := q.db.QueryRow(ctx, settleQuery, limit).Scan(&sweep.Behind); err != nil {
		return sweep, fmt.Errorf("settle log drain cursors: %w", err)
	}
	return sweep, nil
}
