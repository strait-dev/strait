package store

import (
	"context"
	"fmt"
	"strconv"

	"strait/internal/domain"

	"go.opentelemetry.io/otel"
)

// A run owes the flat compute cost of its dispatch mode once, when it ends, if a claim of it got
// as far as a call. The statement that ends a run records that cost itself (runChargeEffect), so
// no mover can end a run and leave it out. Every statement that can move a run into a final state
// carries the effect: a move of one run, a batch of moves and every set cancel.
//
// An attempt made no call when it ended canceled (a snooze, a hand back to the queue, a claim a
// budget held), and the attempt of the ending claim made none when the run ends system_error or
// the move says no_call. The calls of the run's other attempts still count.

// RunCharge says what a move that ended a run left to be done about its cost.
type RunCharge struct {
	// Settled is set by MoveRuns when the statement that moved the run left no debt: it wrote the
	// cost, or the run owes none. The recorder then has nothing to write.
	Settled bool
}

// runFieldNoCall is the move field a mover sets when the claim it ends was stopped before its
// call, as a run a cost budget refuses is.
const runFieldNoCall = "no_call"

// runChargeEffect writes the cost of the runs of moved that ended and made a call. source selects
// them from moved as m, and noCall is an SQL condition that the ending claim of m made no call.
//
// A run that no budget of its project, its organization or its job can apply to, and that holds
// no reservation, has its ledger row and its day's meter written here: the cost commits with the
// move, so a process killed after the move owes nothing, and the run costs the recorder no
// transaction. The ledger key is the one the recorder uses, so a recorder that runs anyway writes
// nothing twice. The triggers of billing_cost_events count the row against budgets, which there
// are none of unless one was created since the check; creating one seeds its counter under a lock
// this statement's trigger holds shared until it commits.
//
// Every other run that owes a cost, and a cost row already in the ledger, leaves the debt row,
// which the recorder settles after the commit. The meters of one statement are written in key
// order so that concurrent batches cannot deadlock on them.
func runChargeEffect(source, noCall string) string {
	worker := "m.dispatch_mode = '" + string(domain.ExecutionModeWorker) + "'"
	return `run_charged AS (
	SELECT m.id, m.project_id, m.environment_id, m.definition_id, ` + worker + ` AS worker_mode,
	       CASE WHEN ` + worker + ` THEN ` + strconv.FormatInt(domain.WorkerRunCostMicroUSD, 10) +
		` ELSE ` + strconv.FormatInt(domain.HTTPRunCostMicroUSD, 10) + ` END::bigint AS amount
	FROM ` + source + `
	WHERE m.state NOT IN ` + runUnfinishedStates + `
	  AND EXISTS (
		SELECT 1 FROM run_attempts a
		WHERE a.run_id = m.id AND a.outcome IS DISTINCT FROM 'canceled'
		  AND NOT ((m.failure_reason IS NOT DISTINCT FROM '` + string(domain.FailureReasonSystemError) + `' OR ` + noCall + `)
		           AND a.attempt_number = m.attempt AND a.started_at IS NOT DISTINCT FROM m.started_at))
),
run_costs AS (
	INSERT INTO billing_cost_events (
		idempotency_key, org_id, project_id, period_date, dispatch_mode,
		compute_cost_microusd, created_at, run_id, job_id, environment_id)
	SELECT 'strait:cost_recorded:' || m.id, COALESCE(org_ref_of(p.org_id), ''), m.project_id,
	       (now() AT TIME ZONE 'UTC')::date, CASE WHEN m.worker_mode THEN 'worker' ELSE 'http' END,
	       m.amount, now(), m.id, m.definition_id, m.environment_id
	FROM run_charged m
	LEFT JOIN projects p ON p.id = m.project_id
	WHERE NOT EXISTS (SELECT 1 FROM cost_budgets b WHERE b.project_id = m.project_id)
	  AND NOT EXISTS (SELECT 1 FROM cost_budgets b WHERE b.org_id = p.org_id)
	  AND NOT EXISTS (SELECT 1 FROM cost_reservations r WHERE r.run_id = m.id)
	ORDER BY m.id
	ON CONFLICT (idempotency_key) DO NOTHING
	RETURNING run_id, project_id, period_date, compute_cost_microusd
),
run_cost_meters AS (
	INSERT INTO usage_daily (project_id, day, meter, shard, amount)
	SELECT k.project_id, k.period_date, 'compute_cost', ` + usageDailyShard + `, LEAST(sum(k.compute_cost_microusd), 9223372036854775807)::bigint
	FROM run_costs k
	GROUP BY k.project_id, k.period_date
	ORDER BY k.project_id, k.period_date` + addToUsageDay + `
),
run_owed AS (
	INSERT INTO run_cost_owed (run_id, project_id, environment_id, worker_mode)
	SELECT m.id, m.project_id, m.environment_id, m.worker_mode
	FROM run_charged m
	WHERE NOT EXISTS (SELECT 1 FROM run_costs k WHERE k.run_id = m.id)
	ON CONFLICT (run_id) DO NOTHING
	RETURNING run_id
)`
}

// RecordUncalledClaim records that the claim of a run just paused was stopped before its call, so
// the run is not charged for it. The claim's attempt ends canceled, as a snooze's does. A run
// that starts again an attempt which had made a call keeps it. The run loses its start deadline:
// with its only attempt canceled it counts as never started, and it would expire once released.
func (q *Queries) RecordUncalledClaim(ctx context.Context, scope ProjectScope, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordUncalledClaim")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("record uncalled claim: %w", err)
	}
	_, err = q.db.Exec(ctx, `
		WITH uncalled AS (
			UPDATE run_attempts a SET
				outcome = 'canceled',
				finished_at = clock_timestamp(),
				duration_ms = (extract(epoch FROM clock_timestamp() - a.started_at) * 1000)::bigint
			FROM runs r
			WHERE r.id = $2::uuid AND r.project_id = $1::uuid AND r.state = 'paused'
			  AND a.run_id = r.id AND a.attempt_number = r.attempt
			  AND a.outcome IS NULL AND a.started_at = r.started_at
			RETURNING a.run_id
		)
		UPDATE runs r SET expires_at = NULL FROM uncalled u WHERE r.id = u.run_id`,
		projectID, runID)
	if err != nil {
		return fmt.Errorf("record uncalled claim: %w", err)
	}
	return nil
}
