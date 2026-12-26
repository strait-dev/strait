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

// Every writer of the ledger or of reservations holds the budget owner's seed lock shared,
// and seeding a counter holds it exclusive (see migration 000023). Paths that work on one run
// take, in this order: the seed lock, the run's cost lock, the run's reservation row, the
// counter rows (organization first), then run and hold rows.
const (
	lockRunCost = `SELECT pg_advisory_xact_lock_shared(cost_budget_seed_key(cost_budget_owner($1::uuid))),
		pg_advisory_xact_lock(hashtextextended('cost_run:' || $2::uuid::text, 0))`

	lockRunReservation = `SELECT run_id FROM cost_reservations WHERE project_id = $1 AND run_id = $2 FOR UPDATE`

	// costBudgetOwned restricts a budget b to the ones that apply to project $1.
	costBudgetOwned = `(b.project_id = $1::uuid OR b.org_id = (SELECT p.org_id FROM projects p WHERE p.id = $1::uuid))`

	// costCounterCovers is true when counter c holds the window of a. A node whose clock is a
	// little behind meets the next window's counter and uses it.
	costCounterCovers = `c.timezone = a.timezone AND c.window_from >= a.window_from AND c.window_from <= a.window_to`

	// costCounterShards adds, as sh, what has been counted into the shards of counter c since
	// the counter row was seeded. The row itself does not change between seedings, so a cost
	// that is counted does not lock it.
	costCounterShards = `LEFT JOIN LATERAL (
		SELECT COALESCE(SUM(s.spent_microusd), 0) AS spent, COALESCE(SUM(s.reserved_microusd), 0) AS reserved
		FROM cost_budget_counter_shards s WHERE s.budget_id = c.budget_id) sh ON true`

	// costCounterSpent and costCounterReserved are what counter c, joined with costCounterShards,
	// has counted. A shard holds a change that may be negative, so the sum is clamped as the
	// counter always was. They are null when there is no counter.
	costCounterSpent    = `LEAST(GREATEST(c.spent_microusd + sh.spent, 0), 9223372036854775807)::bigint`
	costCounterReserved = `LEAST(GREATEST(c.reserved_microusd + sh.reserved, 0), 9223372036854775807)::bigint`
)

type batchSender interface {
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

// sendBatch sends the statements in one round trip. On a pool they run in one implicit
// transaction; in a transaction they join it. Each statement sees what committed before it.
func (q *Queries) sendBatch(ctx context.Context, batch *pgx.Batch, read func(pgx.BatchResults) error) (err error) {
	db := q.db
	if routed, ok := db.(*ctxAwareDBTX); ok {
		db = routed.pool
		if tx, ok := TxFromContext(ctx); ok {
			db = tx
		}
	}
	sender, ok := db.(batchSender)
	if !ok {
		return errors.New("send batch: the database handle cannot batch")
	}
	results := sender.SendBatch(ctx, batch)
	defer func() {
		if closeErr := results.Close(); err == nil {
			err = closeErr
		}
	}()
	return read(results)
}

// drain reads the results of the first n statements of a batch, which return nothing wanted.
func drain(results pgx.BatchResults, n int) error {
	for range n {
		if _, err := results.Exec(); err != nil {
			return err
		}
	}
	return nil
}

type costWindowColumns struct {
	ids       []string
	limits    []int64
	actions   []string
	perRun    []bool
	froms     []time.Time
	tos       []time.Time
	timezones []string
}

func costWindows(budgets []domain.CostBudgetWindow) costWindowColumns {
	var c costWindowColumns
	for i := range budgets {
		w := &budgets[i]
		c.ids = append(c.ids, w.Budget.ID)
		c.limits = append(c.limits, w.Budget.LimitMicroUSD)
		c.actions = append(c.actions, string(w.Budget.OnBreach))
		c.perRun = append(c.perRun, w.Budget.Period == domain.CostPeriodRun)
		c.froms = append(c.froms, w.From)
		c.tos = append(c.tos, w.To)
		c.timezones = append(c.timezones, w.Timezone)
	}
	return c
}

// admissionStatementsBeforeRead is the number of statements the admission batch
// queues before the one whose rows it reads.
const admissionStatementsBeforeRead = 3

// ReserveCostBudgets writes the claim's reservation if no budget of the admission is breached,
// in one round trip: it takes the admission lock of each budget, organization first, and decides
// and writes in one statement. A budget is breached once it has used its limit, or when the
// estimate no longer fits in what is left. Budgets the run was approved to pass are not checked
// unless they block. On a pool the call is its own transaction.
//
// The admission lock is held until the transaction ends, so claims on one budget decide one at a
// time and each sees the reservations of the claims before it. Counting a cost does not take it:
// a cost that is being recorded changes what the budget has used only by moving a run's
// reservation into what it spent, so a claim that decides without it counts the reservation
// that is about to be settled and is never more generous than the settled state would be.
//
//nolint:gocognit,maintidx // One batched round trip: the locks, the check and the insert are queued together.
func (q *Queries) ReserveCostBudgets(ctx context.Context, scope ProjectScope, admission domain.CostAdmission) (domain.CostAdmissionCheck, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReserveCostBudgets")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return domain.CostAdmissionCheck{}, fmt.Errorf("reserve cost budgets: %w", err)
	}
	res := admission.Reservation
	columns := costWindows(admission.Budgets)

	batch := &pgx.Batch{}
	batch.Queue(lockRunCost, projectID, res.RunID)
	batch.Queue(lockRunReservation, projectID, res.RunID)
	batch.Queue(`
		SELECT pg_advisory_xact_lock(hashtextextended('cost_admit:' || o.id::text, 0))
		FROM (
			SELECT b.id FROM cost_budgets b
			WHERE b.id = ANY($2::uuid[]) AND `+costBudgetOwned+`
			ORDER BY (b.scope_kind <> 'organization'), b.id
		) o`, projectID, columns.ids)
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	batch.Queue(`
		WITH own AS (
			SELECT COALESCE(SUM(amount_microusd), 0) AS amount FROM cost_reservations
			WHERE project_id = $1::uuid AND run_id = $2::uuid
		), approved AS (
			SELECT unnest(approved_budget_ids) AS budget_id FROM cost_holds
			WHERE project_id = $1::uuid AND run_id = $2::uuid
		), used AS (
			SELECT a.budget_id, a.limit_microusd,
			       a.per_run OR COALESCE(`+costCounterCovers+`, false) AS seeded,
			       CASE WHEN a.per_run THEN (
			           SELECT COALESCE(SUM(e.compute_cost_microusd), 0) FROM billing_cost_events e
			           WHERE e.project_id = $1::uuid AND e.run_id = $2::uuid
			       ) ELSE COALESCE(`+costCounterSpent+`, 0) END AS spent,
			       CASE WHEN a.per_run THEN 0
			            ELSE GREATEST(COALESCE(`+costCounterReserved+`, 0) - own.amount, 0) END AS reserved
			FROM unnest($3::uuid[], $4::bigint[], $5::text[], $6::boolean[], $7::timestamptz[], $8::timestamptz[], $9::text[])
			     AS a(budget_id, limit_microusd, on_breach, per_run, window_from, window_to, timezone)
			JOIN cost_budgets b ON b.id = a.budget_id AND `+costBudgetOwned+`
			CROSS JOIN own
			LEFT JOIN cost_budget_counters c ON c.budget_id = a.budget_id
			`+costCounterShards+`
			WHERE a.on_breach = 'block' OR a.budget_id NOT IN (SELECT budget_id FROM approved)
		), written AS (
			INSERT INTO cost_reservations AS r (run_id, project_id, environment_id, job_id, workflow_id, claim_generation, amount_microusd)
			SELECT $2::uuid, $1::uuid,
			       (SELECT u.environment_id FROM runs u WHERE u.id = $2::uuid AND u.project_id = $1::uuid),
			       NULLIF($11, '')::uuid, NULLIF($15, '')::uuid, $12::bigint,
			       CASE WHEN EXISTS (SELECT 1 FROM billing_cost_events e WHERE e.idempotency_key = $14)
			            THEN 0 ELSE $13::bigint END
			WHERE NOT EXISTS (
				SELECT 1 FROM used u
				WHERE NOT u.seeded OR u.spent + u.reserved > u.limit_microusd - GREATEST($10::bigint, 1))
			ON CONFLICT (run_id) DO UPDATE
			SET claim_generation = EXCLUDED.claim_generation, amount_microusd = EXCLUDED.amount_microusd, created_at = now()
			WHERE r.project_id = EXCLUDED.project_id
			RETURNING 1
		)
		SELECT o.reserved, u.budget_id::text, u.seeded,
		       LEAST(u.spent, 9223372036854775807)::bigint, LEAST(u.reserved, 9223372036854775807)::bigint
		FROM (SELECT EXISTS (SELECT 1 FROM written) AS reserved) o
		LEFT JOIN used u ON true
		ORDER BY u.budget_id`,
		projectID, res.RunID, columns.ids, columns.limits, columns.actions, columns.perRun,
		columns.froms, columns.tos, columns.timezones, admission.EstimateMicroUSD,
		res.JobID, res.ClaimGeneration, res.AmountMicroUSD, admission.ChargeKey, res.WorkflowID)

	var check domain.CostAdmissionCheck
	err = q.sendBatch(ctx, batch, func(results pgx.BatchResults) error {
		check = domain.CostAdmissionCheck{}
		if err := drain(results, admissionStatementsBeforeRead); err != nil {
			return err
		}
		rows, err := results.Query()
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var (
				budgetID        *string
				seeded          *bool
				spent, reserved *int64
			)
			if err := rows.Scan(&check.Reserved, &budgetID, &seeded, &spent, &reserved); err != nil {
				return err
			}
			// No row of used: every budget is approved.
			if budgetID == nil || seeded == nil || spent == nil || reserved == nil {
				continue
			}
			check.Unseeded = check.Unseeded || !*seeded
			check.Budgets = append(check.Budgets, domain.CostBudgetUse{
				BudgetID: *budgetID,
				Use:      domain.CostUse{SpentMicroUSD: *spent, ReservedMicroUSD: *reserved},
			})
		}
		return rows.Err()
	})
	if err != nil {
		return domain.CostAdmissionCheck{}, fmt.Errorf("reserve cost budgets: %w", err)
	}
	return check, nil
}

// SeedCostBudgetCounters fills the counters that do not cover their window from the ledger
// and the reservations, in a transaction of its own that holds the owner's seed lock
// exclusive. Calling it inside a transaction that already wrote costs would deadlock with
// itself, so it must not be.
func (q *Queries) SeedCostBudgetCounters(ctx context.Context, scope ProjectScope, budgets []domain.CostBudgetWindow) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SeedCostBudgetCounters")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("seed cost budget counters: %w", err)
	}
	columns := costWindows(budgets)
	batch := &pgx.Batch{}
	batch.Queue(`SELECT pg_advisory_xact_lock(cost_budget_seed_key(cost_budget_owner($1::uuid)))`, projectID)
	batch.Queue(`
		SELECT seed_cost_budget_counter(a.budget_id, a.window_from, a.window_to, a.timezone)
		FROM unnest($2::uuid[], $3::boolean[], $4::timestamptz[], $5::timestamptz[], $6::text[])
		     AS a(budget_id, per_run, window_from, window_to, timezone)
		JOIN cost_budgets b ON b.id = a.budget_id AND `+costBudgetOwned+`
		WHERE NOT a.per_run
		  AND NOT EXISTS (SELECT 1 FROM cost_budget_counters c WHERE c.budget_id = a.budget_id AND `+costCounterCovers+`)`,
		projectID, columns.ids, columns.perRun, columns.froms, columns.tos, columns.timezones)
	if err := q.sendBatch(ctx, batch, func(results pgx.BatchResults) error { return drain(results, 2) }); err != nil {
		return fmt.Errorf("seed cost budget counters: %w", err)
	}
	return nil
}

// ReadCostBudgetCounters returns the counters that cover their window, by budget id. A budget
// without one is absent.
func (q *Queries) ReadCostBudgetCounters(ctx context.Context, scope ProjectScope, budgets []domain.CostBudgetWindow) (map[string]domain.CostUse, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReadCostBudgetCounters")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("read cost budget counters: %w", err)
	}
	columns := costWindows(budgets)
	rows, err := q.db.Query(ctx, readCostCountersSQL,
		projectID, columns.ids, columns.froms, columns.tos, columns.timezones)
	if err != nil {
		return nil, fmt.Errorf("read cost budget counters: %w", err)
	}
	defer rows.Close()
	counters, err := scanCostCounters(rows, len(budgets))
	if err != nil {
		return nil, fmt.Errorf("read cost budget counters: %w", err)
	}
	return counters, nil
}

// readCostCountersSQL reads the counters that cover the windows in $3 to $5 of the budgets in $2,
// what each has counted into its shards included.
const readCostCountersSQL = `
	SELECT c.budget_id::text, ` + costCounterSpent + `, ` + costCounterReserved + `
	FROM unnest($2::uuid[], $3::timestamptz[], $4::timestamptz[], $5::text[])
	     AS a(budget_id, window_from, window_to, timezone)
	JOIN cost_budgets b ON b.id = a.budget_id AND ` + costBudgetOwned + `
	JOIN cost_budget_counters c ON c.budget_id = a.budget_id AND ` + costCounterCovers + `
	` + costCounterShards

// queueCostCounters adds the read of the counters of the windows to a batch.
func queueCostCounters(batch *pgx.Batch, projectID string, budgets []domain.CostBudgetWindow) {
	columns := costWindows(budgets)
	batch.Queue(readCostCountersSQL, projectID, columns.ids, columns.froms, columns.tos, columns.timezones)
}

// collectCostCounters reads the result of a statement queued by queueCostCounters.
func collectCostCounters(results pgx.BatchResults, budgets int) (map[string]domain.CostUse, error) {
	rows, err := results.Query()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanCostCounters(rows, budgets)
}

func scanCostCounters(rows pgx.Rows, budgets int) (map[string]domain.CostUse, error) {
	counters := make(map[string]domain.CostUse, budgets)
	for rows.Next() {
		var (
			id  string
			use domain.CostUse
		)
		if err := rows.Scan(&id, &use.SpentMicroUSD, &use.ReservedMicroUSD); err != nil {
			return nil, err
		}
		counters[id] = use
	}
	return counters, rows.Err()
}

// ExpireCostReservations deletes the reservations of the project, or of its organization,
// that no longer count, so that a refusal does not rest on them. It never waits: when another
// transaction is working on a reservation that no longer counts, nothing is deleted, and the
// next call or the sweep takes it.
func (q *Queries) ExpireCostReservations(ctx context.Context, scope ProjectScope, organization bool, exceptRunID string, grace time.Duration) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ExpireCostReservations")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return 0, fmt.Errorf("expire cost reservations: %w", err)
	}
	var tag pgconn.CommandTag
	expire := func(ctx context.Context, q *Queries) error {
		// A savepoint, so that a reservation another transaction holds fails this statement
		// alone and not the caller's transaction.
		err := q.atomically(ctx, func(ctx context.Context, q *Queries) error {
			var err error
			// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
			tag, err = q.db.Exec(ctx, `
		WITH stale AS (
			SELECT r.run_id FROM cost_reservations r
			WHERE r.project_id IN (
				SELECT $2::uuid
				UNION
				SELECT p.id FROM projects own JOIN projects p ON p.org_id = own.org_id
				WHERE own.id = $2::uuid AND $3::boolean
			)
			  AND r.run_id IS DISTINCT FROM NULLIF($4, '')::uuid
			  AND NOT EXISTS (SELECT 1 FROM runs u WHERE `+fmt.Sprintf(costRunCounts, "$1")+`)
			ORDER BY r.run_id
			FOR UPDATE OF r NOWAIT
		)
		DELETE FROM cost_reservations r USING stale WHERE r.run_id = stale.run_id`,
				grace.Seconds(), projectID, organization, exceptRunID)
			return err
		})
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgLockNotAvailable {
			tag = pgconn.CommandTag{}
			return nil
		}
		return err
	}
	// A sibling project's run decides whether its reservation still counts.
	if organization {
		err = q.acrossOrganization(ctx, expire)
	} else {
		err = expire(ctx, q)
	}
	if err != nil {
		return 0, fmt.Errorf("expire cost reservations: %w", err)
	}
	return tag.RowsAffected(), nil
}

// DeleteCostReservation drops what the run reserved: it is not going to be called.
func (q *Queries) DeleteCostReservation(ctx context.Context, scope ProjectScope, runID string) error {
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("delete cost reservation: %w", err)
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM cost_reservations WHERE project_id = $1 AND run_id = $2`,
		projectID, runID); err != nil {
		return fmt.Errorf("delete cost reservation: %w", err)
	}
	return nil
}
