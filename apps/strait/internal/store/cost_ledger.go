package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// costRunCounts is the clause that says a reservation of runs u still counts: the claim it
// was taken for is still the run's, and the run is working or ended so recently that its
// cost may still be on the way. $1 is the grace in seconds.
const costRunCounts = `u.id = r.run_id AND u.ready_generation = r.claim_generation AND (
	u.state IN ('queued', 'running', 'waiting')
	OR (u.state IN ('completed', 'failed', 'timed_out', 'canceled', 'expired', 'dead_letter')
	    AND u.finished_at > now() - make_interval(secs => %s)))`

// RunJobID returns the job of one of the project's runs, or "" when there is no such run.
func (q *Queries) RunJobID(ctx context.Context, scope ProjectScope, runID string) (string, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return "", fmt.Errorf("run job: %w", err)
	}
	var jobID string
	err = q.db.QueryRow(ctx,
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		`SELECT COALESCE(definition_id::text, '') FROM runs WHERE project_id = $1 AND id = $2`,
		projectID, runID).Scan(&jobID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("run job: %w", err)
	}
	return jobID, nil
}

// LockRunForCost reads one of the project's runs and locks its cost and its row, so that its
// state holds and no other cost of it is written until the transaction ends. It returns
// ErrRunNotFound when there is no such run.
func (q *Queries) LockRunForCost(ctx context.Context, scope ProjectScope, runID string) (domain.CostRun, error) {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return domain.CostRun{}, fmt.Errorf("lock run for cost: %w", err)
	}
	batch := &pgx.Batch{}
	batch.Queue(lockRunCost, projectID, runID)
	batch.Queue(lockRunReservation, projectID, runID)
	batch.Queue(
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		`SELECT COALESCE(definition_id::text, ''), state, attempt, ready_generation
		 FROM runs WHERE project_id = $1 AND id = $2 FOR UPDATE`,
		projectID, runID)
	var run domain.CostRun
	err = q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		if err := drain(results, 2); err != nil {
			return err
		}
		return results.QueryRow().Scan(&run.JobID, &run.State, &run.Attempt, &run.Generation)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.CostRun{}, ErrRunNotFound
	}
	if err != nil {
		return domain.CostRun{}, fmt.Errorf("lock run for cost: %w", err)
	}
	return run, nil
}

// SumReportedRunCost returns what the cost reports whose keys start with keyPrefix have
// recorded for the run.
func (q *Queries) SumReportedRunCost(ctx context.Context, scope ProjectScope, runID, keyPrefix string) (int64, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return 0, fmt.Errorf("sum reported run cost: %w", err)
	}
	var total int64
	err = q.db.QueryRow(ctx,
		`SELECT LEAST(COALESCE(SUM(compute_cost_microusd), 0), 9223372036854775807)::bigint
		 FROM billing_cost_events
		 WHERE project_id = $1 AND run_id = $2 AND starts_with(idempotency_key, $3)`,
		projectID, runID, keyPrefix).Scan(&total)
	if err != nil {
		return 0, fmt.Errorf("sum reported run cost: %w", err)
	}
	return total, nil
}

// SumCostUse returns what was spent and what is reserved. Both sums come from one
// statement: a cost recorded between two reads would be counted in neither.
func (q *Queries) SumCostUse(ctx context.Context, scope ProjectScope, query domain.CostUseQuery, grace time.Duration) (domain.CostUse, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SumCostUse")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return domain.CostUse{}, fmt.Errorf("sum cost use: %w", err)
	}
	optional := func(s string) *string {
		if s == "" {
			return nil
		}
		return &s
	}
	instant := func(t time.Time) *time.Time {
		if t.IsZero() {
			return nil
		}
		return &t
	}
	var use domain.CostUse
	sum := func(ctx context.Context, q *Queries) error {
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		return q.db.QueryRow(ctx, `
		WITH members AS (
			SELECT $2::uuid AS id
			UNION
			SELECT p.id FROM projects own JOIN projects p ON p.org_id = own.org_id
			WHERE own.id = $2::uuid AND $3::boolean
		)
		SELECT
			LEAST(COALESCE((
				SELECT SUM(e.compute_cost_microusd) FROM billing_cost_events e
				WHERE e.project_id IN (SELECT id FROM members)
				  AND ($4::uuid IS NULL OR e.job_id = $4::uuid)
				  AND ($5::uuid IS NULL OR e.run_id = $5::uuid)
				  AND ($6::timestamptz IS NULL OR e.created_at >= $6::timestamptz)
				  AND ($7::timestamptz IS NULL OR e.created_at < $7::timestamptz)
			), 0), 9223372036854775807)::bigint,
			LEAST(COALESCE((
				SELECT SUM(r.amount_microusd) FROM cost_reservations r
				WHERE $5::uuid IS NULL
				  AND r.project_id IN (SELECT id FROM members)
				  AND ($4::uuid IS NULL OR r.job_id = $4::uuid)
				  AND r.run_id IS DISTINCT FROM $8::uuid
				  AND EXISTS (SELECT 1 FROM runs u WHERE `+fmt.Sprintf(costRunCounts, "$1")+`)
			), 0), 9223372036854775807)::bigint`,
			grace.Seconds(), projectID, query.Organization, optional(query.JobID), optional(query.RunID),
			instant(query.From), instant(query.To), optional(query.ExcludeRunID),
		).Scan(&use.SpentMicroUSD, &use.ReservedMicroUSD)
	}
	// A sibling project's run decides whether its reservation still counts.
	if query.Organization {
		err = q.acrossOrganization(ctx, sum)
	} else {
		err = sum(ctx, q)
	}
	if err != nil {
		return domain.CostUse{}, fmt.Errorf("sum cost use: %w", err)
	}
	return use, nil
}

// ReserveRunCost records what the run's current claim is expected to cost, replacing what
// an earlier claim reserved. A run whose cost is already recorded under chargeKey reserves
// nothing more.
func (q *Queries) ReserveRunCost(ctx context.Context, scope ProjectScope, res domain.CostReservation, chargeKey string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReserveRunCost")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("reserve run cost: %w", err)
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	_, err = q.db.Exec(ctx, `
		INSERT INTO cost_reservations AS r (run_id, project_id, environment_id, job_id, workflow_id, claim_generation, amount_microusd)
		SELECT $2::uuid, $1::uuid,
		       (SELECT u.environment_id FROM runs u WHERE u.id = $2::uuid AND u.project_id = $1::uuid),
		       NULLIF($3, '')::uuid, NULLIF($7, '')::uuid, $4::bigint,
		       CASE WHEN EXISTS (SELECT 1 FROM billing_cost_events e WHERE e.idempotency_key = $6)
		            THEN 0 ELSE $5::bigint END
		ON CONFLICT (run_id) DO UPDATE
		SET claim_generation = EXCLUDED.claim_generation, amount_microusd = EXCLUDED.amount_microusd, created_at = now()
		WHERE r.project_id = EXCLUDED.project_id`,
		projectID, res.RunID, res.JobID, res.ClaimGeneration, res.AmountMicroUSD, chargeKey, res.WorkflowID)
	if err != nil {
		return fmt.Errorf("reserve run cost: %w", err)
	}
	return nil
}

// SettleCost records one cost and its meter, and drops the run's reservation unless the
// charge keeps it, in one transaction. The job, and an organization the charge does not
// name, come from the run's project. It reports false when the charge's key was already
// recorded.
func (q *Queries) SettleCost(ctx context.Context, scope ProjectScope, charge domain.CostCharge) (bool, error) {
	recorded, _, err := q.SettleCostCounted(ctx, scope, charge, nil)
	return recorded, err
}

// SettleCostCounted is SettleCost that also reads, in the same round trip and after the
// charge is counted, what the counters of the budgets in windows hold. The read is the one a
// caller that decides on the budgets would make next, and it is part of the batch so that the
// meter rows the charge locked are not held across a round trip of their own. A budget without
// a counter for its window is absent from the map, and nothing is read when windows is empty.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // One batched round trip: the charge and the counter read are queued together.
func (q *Queries) SettleCostCounted(ctx context.Context, scope ProjectScope, charge domain.CostCharge,
	windows []domain.CostBudgetWindow,
) (settled bool, uses map[string]domain.CostUse, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SettleCost")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, nil, fmt.Errorf("settle cost: %w", err)
	}
	var (
		recorded bool
		counters map[string]domain.CostUse
	)
	// Inside a transaction the batch joins it: a savepoint would add two statements to every
	// cost, and a failed statement ends the transaction of its owner either way, because a
	// caller that holds one rolls it back on the error this returns.
	run := q.atomically
	if q.joinsOpenTx(ctx) {
		run = func(ctx context.Context, fn func(context.Context, *Queries) error) error { return fn(ctx, q) }
	}
	err = run(ctx, func(ctx context.Context, q *Queries) error {
		// One batch, so the project is named once for all of it. The locks come first, one
		// statement for the two advisory locks and, when the reservation stays, one for its row;
		// the deletes, the ledger row and the meters follow in a single statement, so a meter's
		// row is locked for as short a part of the transaction as there is.
		batch := &pgx.Batch{}
		before := 0
		if charge.RunID != "" {
			batch.Queue(lockRunCost, projectID, charge.RunID)
			before++
			if charge.KeepReservation {
				batch.Queue(lockRunReservation, projectID, charge.RunID)
				before++
			}
		}
		// The run's debt of this cost goes with its ledger row, whether this call wrote the
		// row or found it written, so no sweep records it again. The reservation is deleted
		// unless the charge keeps it; the delete locks its row. Both run to completion
		// whatever the statement reads.
		var deletes string
		if charge.RunID != "" && charge.Key == RunCostKey(charge.RunID) {
			deletes += `
				cleared AS (DELETE FROM run_cost_owed WHERE project_id = $3::uuid AND run_id = NULLIF($8, '')::uuid RETURNING 1),`
		}
		if charge.RunID != "" && !charge.KeepReservation {
			deletes += `
				released AS (DELETE FROM cost_reservations WHERE project_id = $3::uuid AND run_id = NULLIF($8, '')::uuid RETURNING 1),`
		}
		// The meters are counted from the row the statement wrote, so a charge found already
		// recorded counts nothing. A meter named twice counts once, with the two amounts
		// added: two rows of one key would make the upsert fail.
		//
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		batch.Queue(`
			WITH`+deletes+`
			written AS (
				INSERT INTO billing_cost_events (
					idempotency_key, org_id, project_id, period_date, dispatch_mode,
					compute_cost_microusd, created_at, run_id, job_id, environment_id
				) VALUES (
					$1,
					COALESCE(NULLIF($2, ''), (SELECT org_ref_of(p.org_id) FROM projects p WHERE p.id = $3::uuid), ''),
					$3::uuid, $4, $5, $6, $7, NULLIF($8, '')::uuid,
					(SELECT u.definition_id FROM runs u WHERE u.id = NULLIF($8, '')::uuid AND u.project_id = $3::uuid),
					(SELECT u.environment_id FROM runs u WHERE u.id = NULLIF($8, '')::uuid AND u.project_id = $3::uuid))
				ON CONFLICT (idempotency_key) DO NOTHING
				RETURNING 1
			), metered AS (
				INSERT INTO usage_daily (project_id, day, meter, shard, amount)
				SELECT $3::uuid, $4::date, m.meter, `+usageDailyShard+`,
					LEAST(SUM(m.amount::numeric), 9223372036854775807)::bigint
				FROM written, (VALUES ($9::text, $6::bigint), ($10::text, $11::bigint)) AS m(meter, amount)
				WHERE m.amount > 0
				GROUP BY m.meter
				ORDER BY m.meter`+addToUsageDay+`
			)
			SELECT EXISTS (SELECT 1 FROM written)`,
			charge.Key, charge.OrganizationID, projectID, domain.UsageDay(charge.At), charge.ExecutionMode,
			charge.AmountMicroUSD, charge.At, charge.RunID,
			string(cmp.Or(charge.Meter, domain.UsageMeterComputeCost)), string(domain.UsageMeterTokenCost), charge.TokenMicroUSD)
		if len(windows) > 0 {
			queueCostCounters(batch, projectID, windows)
		}
		return q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
			if err := drain(results, before); err != nil {
				return err
			}
			if err := results.QueryRow().Scan(&recorded); err != nil {
				return err
			}
			if len(windows) == 0 {
				return nil
			}
			var err error
			counters, err = collectCostCounters(results, len(windows))
			return err
		})
	})
	if err != nil {
		return false, nil, fmt.Errorf("settle cost: %w", err)
	}
	return recorded, counters, nil
}

// costSweepBatch bounds one delete of the sweep, and with it the owners it locks.
const costSweepBatch = 500

// DeleteStaleCostReservations removes reservations that no longer count, and reports how
// many. It never waits for a row another transaction is working on, because a wait could invert
// the lock order of the paths that settle and reserve: such a row is left for the next sweep, and
// every other one is deleted.
func (q *Queries) DeleteStaleCostReservations(ctx context.Context, system SystemScope, grace time.Duration) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.DeleteStaleCostReservations")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return 0, fmt.Errorf("delete stale cost reservations: %w", err)
	}
	var deleted int64
	after := uuid.Nil.String()
	for {
		ids, err := q.listStaleCostReservations(ctx, grace, after)
		if err != nil {
			return deleted, fmt.Errorf("delete stale cost reservations: %w", err)
		}
		n, err := q.deleteFreeStaleReservations(ctx, grace, ids)
		deleted += n
		if err != nil {
			return deleted, fmt.Errorf("delete stale cost reservations: %w", err)
		}
		if len(ids) < costSweepBatch {
			return deleted, nil
		}
		after = ids[len(ids)-1]
	}
}

// staleCostReservation is true for a reservation r that counts for nothing. The argument is the
// placeholder of the grace in seconds.
func staleCostReservation(grace string) string {
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	return `NOT EXISTS (SELECT 1 FROM runs u WHERE ` + fmt.Sprintf(costRunCounts, grace) + `)`
}

// listStaleCostReservations reads the next batch of runs after the run after whose reservation
// counts for nothing, in key order and without a lock.
func (q *Queries) listStaleCostReservations(ctx context.Context, grace time.Duration, after string) (ids []string, err error) {
	// A reservation whose run is out of sight reads as stale, so the sweep asks for every
	// project itself.
	err = q.inEveryProject(ctx, func(ctx context.Context, q *Queries) error {
		rows, err := q.db.Query(ctx, `
			SELECT r.run_id::text FROM cost_reservations r
			WHERE r.run_id > $2::uuid AND `+staleCostReservation("$1")+`
			ORDER BY r.run_id LIMIT $3`, grace.Seconds(), after, costSweepBatch)
		if err != nil {
			return err
		}
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	return ids, err
}

// deleteFreeStaleReservations deletes the reservations of ids that still count for nothing. When
// another transaction holds one of them it deletes each half on its own, down to the held row.
func (q *Queries) deleteFreeStaleReservations(ctx context.Context, grace time.Duration, ids []string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	var deleted int64
	err := q.inEveryProject(ctx, func(ctx context.Context, q *Queries) error {
		if _, err := q.db.Exec(ctx, `SELECT 1 FROM cost_reservations WHERE run_id = ANY($1::uuid[])
			ORDER BY run_id FOR UPDATE NOWAIT`, ids); err != nil {
			return err
		}
		// Checked again by a statement that begins under the locks: a claim may have reserved anew.
		tag, err := q.db.Exec(ctx, `DELETE FROM cost_reservations r WHERE r.run_id = ANY($2::uuid[]) AND `+
			staleCostReservation("$1"), grace.Seconds(), ids)
		deleted = tag.RowsAffected()
		return err
	})
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != pgLockNotAvailable {
		return deleted, err
	}
	if len(ids) == 1 {
		return 0, nil
	}
	half := len(ids) / 2
	first, err := q.deleteFreeStaleReservations(ctx, grace, ids[:half])
	if err != nil {
		return first, err
	}
	second, err := q.deleteFreeStaleReservations(ctx, grace, ids[half:])
	return first + second, err
}

// AnnounceCostBreach publishes the breach once for its budget and period key, in the
// caller's transaction. It reports false when it was announced before.
func (q *Queries) AnnounceCostBreach(ctx context.Context, scope ProjectScope, breach domain.CostBreach) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.AnnounceCostBreach")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("announce cost breach: %w", err)
	}
	body := map[string]any{
		"budget_id":  breach.Budget.ID,
		"scope":      breach.Budget.Scope,
		"period":     breach.Budget.Period,
		"on_breach":  breach.Budget.OnBreach,
		keyProjectID: projectID,
		"run_id":     breach.RunID,
	}
	// An organization's amounts cover other projects, which this project may not read.
	if breach.Budget.Scope != domain.CostBudgetOrganization {
		body["limit_microusd"] = breach.Budget.LimitMicroUSD
		body["spent_microusd"] = breach.SpentMicroUSD
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return false, fmt.Errorf("announce cost breach: %w", err)
	}
	tag, err := q.db.Exec(ctx, `
		WITH first AS (
			INSERT INTO cost_budget_breaches (budget_id, period_key)
			SELECT b.id, $3::text FROM cost_budgets b WHERE b.id = $2::uuid
			ON CONFLICT DO NOTHING
			RETURNING budget_id, period_key
		)
		INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
		SELECT $1::uuid, $4::text, 'cost_budget', f.budget_id::text || ':' || f.period_key, $5::jsonb
		FROM first f`,
		projectID, breach.Budget.ID, breach.PeriodKey, domain.TopicBudgetBreached, string(payload))
	if err != nil {
		return false, fmt.Errorf("announce cost breach: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// RunCostKey is the idempotency key of the cost a run records when it finishes, the ledger key
// that settles its debt in run_cost_owed.
func RunCostKey(runID string) string {
	return "strait:cost_recorded:" + runID
}

// OwedRunCost is a finished run whose cost has not been recorded.
type OwedRunCost struct {
	ProjectID  string
	RunID      string
	WorkerMode bool
	OwedAt     time.Time
}

// ListOwedRunCosts returns up to limit debts older than grace, oldest first, after the debt after
// of the page before. The zero debt starts at the oldest. A debt younger than grace belongs to a
// process that is still writing it.
func (q *Queries) ListOwedRunCosts(ctx context.Context, system SystemScope, grace time.Duration, after OwedRunCost, limit int) ([]OwedRunCost, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListOwedRunCosts")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("list owed run costs: %w", err)
	}
	rows, err := q.db.Query(ctx, `
		SELECT project_id::text, run_id::text, worker_mode, owed_at FROM run_cost_owed
		WHERE owed_at < now() - $1::interval
		  AND (owed_at, run_id) > ($2, COALESCE(NULLIF($3, ''), '00000000-0000-0000-0000-000000000000')::uuid)
		ORDER BY owed_at, run_id
		LIMIT $4`, grace, after.OwedAt, after.RunID, limit)
	if err != nil {
		return nil, fmt.Errorf("list owed run costs: %w", err)
	}
	owed, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (OwedRunCost, error) {
		var o OwedRunCost
		err := row.Scan(&o.ProjectID, &o.RunID, &o.WorkerMode, &o.OwedAt)
		return o, err
	})
	if err != nil {
		return nil, fmt.Errorf("list owed run costs: %w", err)
	}
	return owed, nil
}
