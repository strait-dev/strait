package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/store"
)

// A run its endpoint's gate refused is parked behind that gate (run_parked.gate)
// instead of being snoozed, so an outage costs a queued backlog no attempt, however
// long it lasts. A run that has not started still expires at its start deadline.
// specs/gatepark models it.

const (
	// gateOpenBatch is how many runs one transaction takes out from behind an
	// open gate. It matches the release cap of queue_release_parked.
	gateOpenBatch = 1000
	// gateStaleAfter is how long a gate stays closed with no call touching its
	// endpoint's state. Probes touch it every cooldown, so silence this long
	// means the parked runs no longer call that endpoint.
	gateStaleAfter = 5 * domain.EndpointProbeCooldown
)

// ParkBehindGate returns a claimed run to queued on the same attempt and holds
// it behind gate, with no ready event, until ReleaseGatedRuns lets it through.
// The move and the parked row share a transaction. It returns
// store.ErrRunConflict or store.ErrRunLocked when the run is no longer this
// claim's to move.
func (q *PgQueQueue) ParkBehindGate(ctx context.Context, run *domain.JobRun, gate, reason string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.ParkBehindGate")
	defer span.End()

	_, err := q.releaseInTx(ctx, "park behind gate", func(tx store.DBTX) (int, error) {
		if err := store.New(tx).SnoozeRunWithLock(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{
			"error":         reason,
			"started_at":    nil,
			"finished_at":   nil,
			"next_retry_at": nil,
		}); err != nil {
			return 0, err
		}
		routeKey, err := q.routeKeyForRun(ctx, tx, run)
		if err != nil {
			return 0, err
		}
		generation, err := q.readyGeneration(ctx, tx, run.ID)
		if err != nil {
			return 0, err
		}
		payload := marshalPgQueReadyEventText(pgQueReadyEvent{
			RunID:      run.ID,
			RouteKey:   routeKey,
			Generation: generation,
			Priority:   run.Priority,
		})
		if _, err := tx.Exec(ctx, pgQueParkBehindGateSQL, run.ID, pgQueQueueName(routeKey), payload, gate); err != nil {
			return 0, fmt.Errorf("insert: %w", err)
		}
		return 1, nil
	})
	if err != nil {
		return err
	}
	recordParkedRuns(ctx, parkedByGate, 1)
	return nil
}

// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const pgQueParkBehindGateSQL = `
	INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key, ready_generation,
	                        priority, run_created_at, queue_name, payload, gate, attempt, environment_id)
	SELECT r.id, r.project_id, r.definition_id, COALESCE(r.concurrency_key, ''), r.ready_generation,
	       r.priority, r.created_at, $2, $3, $4, r.attempt, r.environment_id
	FROM runs r
	WHERE r.id = $1
	ON CONFLICT (run_id) DO UPDATE SET
		ready_generation = EXCLUDED.ready_generation, priority = EXCLUDED.priority,
		queue_name = EXCLUDED.queue_name, payload = EXCLUDED.payload,
		gate = EXCLUDED.gate, attempt = EXCLUDED.attempt,
		parked_at = now(), released_at = NULL`

type gateVerdict string

const (
	gateClosed gateVerdict = "closed"
	gateProbe  gateVerdict = "probe"
	gateOpen   gateVerdict = "open"
)

// gateVerdictsSQL walks the gates that hold runs, one index probe each, and says
// what each allows. It reads the state the executor's guards read: a cooling
// circuit allows nothing; an unhealthy endpoint one probe per cooldown; a
// circuit that has not seen a success since it failed or opened, one probe; and
// anything else every run. $1 is the unhealthy score, $2 the probe cooldown and
// $3 gateStaleAfter, both in seconds. The last column is when it was asked.
const gateVerdictsSQL = `
	WITH RECURSIVE gates AS (
		(SELECT gate FROM run_parked WHERE released_at IS NULL AND gate IS NOT NULL ORDER BY gate LIMIT 1)
		UNION ALL
		SELECT (SELECT p.gate FROM run_parked p
		        WHERE p.released_at IS NULL AND p.gate IS NOT NULL AND p.gate > g.gate
		        ORDER BY p.gate LIMIT 1)
		FROM gates g
		WHERE g.gate IS NOT NULL
	)
	SELECT g.gate,
	       CASE
	           WHEN c.state = 'open' AND c.half_open_until > now() THEN 'closed'
	           WHEN GREATEST(c.updated_at, h.updated_at) <= now() - make_interval(secs => $3::double precision) THEN 'open'
	           WHEN h.health_score < $1 THEN
	               CASE WHEN h.updated_at <= now() - make_interval(secs => $2::double precision) THEN 'probe' ELSE 'closed' END
	           WHEN c.state <> 'closed' OR c.consecutive_failures > 0 THEN 'probe'
	           ELSE 'open'
	       END,
	       now()
	FROM gates g
	LEFT JOIN endpoint_circuit_state c ON c.endpoint_url = g.gate
	LEFT JOIN endpoint_health_scores h ON h.endpoint_url = g.gate
	WHERE g.gate IS NOT NULL`

// gateProbeSQL releases the run behind gate $1 that has made the fewest calls,
// unless a probe released less than $2 seconds ago is still unclaimed. Only the
// leader of the gate release runs it, and no claim touches a gated row, so the
// row lock waits for nobody for long.
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
var gateProbeSQL = `
	WITH probe AS (
		SELECT p.run_id
		FROM run_parked p
		JOIN runs r ON r.id = p.run_id AND r.state = 'queued' AND r.ready_generation = p.ready_generation
		JOIN jobs j ON j.id = p.definition_id AND j.enabled AND NOT j.paused
		WHERE p.gate = $1 AND p.released_at IS NULL
		  AND (r.deadline_at IS NULL OR r.deadline_at > now())
		  AND (r.expires_at IS NULL OR r.expires_at > now() OR NOT ` + store.RunNeverStarted("r") + `)
		  AND NOT EXISTS (
		      SELECT 1 FROM run_parked s
		      JOIN runs sr ON sr.id = s.run_id AND sr.state = 'queued' AND sr.ready_generation = s.ready_generation
		      WHERE s.gate = $1 AND s.released_at > now() - make_interval(secs => $2::double precision)
		  )
		ORDER BY p.attempt, p.priority DESC, p.run_created_at, p.run_id
		LIMIT 1
		FOR UPDATE OF p
	),
	released AS (
		UPDATE run_parked p SET released_at = now()
		FROM probe
		WHERE p.run_id = probe.run_id
		RETURNING p.run_id, p.ready_generation, p.queue_name, p.payload
	),
	marked AS (
		INSERT INTO strait_pgque_ready_events (run_id, ready_generation)
		SELECT run_id, ready_generation FROM released
		ON CONFLICT (run_id, ready_generation) DO UPDATE SET emitted_at = now()
	)
	SELECT queue_name, payload FROM released`

// gateOpenSQL takes up to $2 runs out from behind gate $1, of those gated by
// $3. They then wait only for their jobs' limits. A run refused again while the
// gate drains waits for the next sweep, so a drain ends.
const gateOpenSQL = `
	WITH batch AS (
		SELECT run_id FROM run_parked
		WHERE gate = $1 AND released_at IS NULL AND parked_at <= $3
		ORDER BY attempt, priority DESC, run_created_at, run_id
		LIMIT $2
		FOR UPDATE
	),
	opened AS (
		UPDATE run_parked p SET gate = NULL
		FROM batch b
		WHERE p.run_id = b.run_id
		RETURNING p.definition_id, p.concurrency_key
	)
	SELECT definition_id::text, array_agg(DISTINCT concurrency_key), count(*)
	FROM opened
	GROUP BY definition_id
	ORDER BY definition_id`

// ReleaseGatedRuns releases what the endpoints' gates now allow: one probe of a
// gate that is owed one, and every run of a gate that is open. It returns how
// many runs left their gate, and releases on one process at a time.
func (q *PgQueQueue) ReleaseGatedRuns(ctx context.Context) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.ReleaseGatedRuns")
	defer span.End()

	verdicts, asked, err := q.gateVerdicts(ctx)
	if err != nil {
		return 0, err
	}
	var total int64
	var errs []error
	for gate, verdict := range verdicts {
		var released int64
		switch verdict {
		case gateProbe:
			released, err = q.releaseGateProbe(ctx, gate)
		case gateOpen:
			released, err = q.openGate(ctx, gate, asked)
		case gateClosed:
			continue
		}
		total += released
		recordGateReleases(ctx, verdict, released)
		if err != nil {
			errs = append(errs, err)
		}
	}
	return total, errors.Join(errs...)
}

// gateVerdicts returns what each gate holding runs allows, and the database time
// it was asked.
func (q *PgQueQueue) gateVerdicts(ctx context.Context) (map[string]gateVerdict, time.Time, error) {
	var asked time.Time
	rows, err := q.db.Query(ctx, gateVerdictsSQL,
		domain.EndpointUnhealthyScore, domain.EndpointProbeCooldown.Seconds(), gateStaleAfter.Seconds())
	if err != nil {
		return nil, asked, fmt.Errorf("pgque gate verdicts: %w", err)
	}
	verdicts := make(map[string]gateVerdict)
	var gate string
	var verdict gateVerdict
	if _, err := pgx.ForEachRow(rows, []any{&gate, &verdict, &asked}, func() error {
		verdicts[gate] = verdict
		return nil
	}); err != nil {
		return nil, asked, fmt.Errorf("pgque gate verdicts: %w", err)
	}
	return verdicts, asked, nil
}

func (q *PgQueQueue) releaseGateProbe(ctx context.Context, gate string) (int64, error) {
	return q.releaseAsLeader(ctx, gateReleaseLock, "release gate probe", func(tx store.DBTX) (int, error) {
		var queueName, payload string
		err := tx.QueryRow(ctx, gateProbeSQL, gate, ReadyEmitStaleAfter.Seconds()).Scan(&queueName, &payload)
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, nil
		}
		if err != nil {
			return 0, fmt.Errorf("probe: %w", err)
		}
		if err := q.pgque(tx).sendTextBatch(ctx, queueName, pgQueReadyEventType, []string{payload}); err != nil {
			return 0, fmt.Errorf("send probe: %w", err)
		}
		return 1, nil
	})
}

const gateReleaseLock = "strait:gated-run-release"

func (q *PgQueQueue) openGate(ctx context.Context, gate string, asked time.Time) (int64, error) {
	var total int64
	for {
		opened, err := q.releaseAsLeader(ctx, gateReleaseLock, "open gate", func(tx store.DBTX) (int, error) {
			return openGateBatch(ctx, tx, gate, asked)
		})
		total += opened
		if err != nil || opened < gateOpenBatch {
			return total, err
		}
	}
}

func openGateBatch(ctx context.Context, tx store.DBTX, gate string, asked time.Time) (int, error) {
	rows, err := tx.Query(ctx, gateOpenSQL, gate, gateOpenBatch, asked)
	if err != nil {
		return 0, fmt.Errorf("open: %w", err)
	}
	type openedJob struct {
		ID   string
		Keys []string
		Runs int
	}
	jobs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[openedJob])
	if err != nil {
		return 0, fmt.Errorf("open: %w", err)
	}
	opened := 0
	// In job id order, like every holder of park locks.
	for _, job := range jobs {
		if _, err := tx.Exec(ctx, `SELECT queue_release_parked($1, $2, $3)`, job.ID, job.Keys, gateOpenBatch); err != nil {
			return 0, fmt.Errorf("release job %s: %w", job.ID, err)
		}
		opened += job.Runs
	}
	return opened, nil
}

func recordGateReleases(ctx context.Context, verdict gateVerdict, released int64) {
	if released == 0 {
		return
	}
	if qm, err := Metrics(); err == nil {
		qm.GateReleasedTotal.Add(ctx, released, metric.WithAttributes(attribute.String("kind", string(verdict))))
	}
}
