package store

import (
	"context"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// A run owes the flat compute cost of its dispatch mode once, when it ends, if it made a call,
// however it ends. The statement that ends a run records that cost itself (runChargeEffect), so
// no mover can end a run and leave it out. Every statement that can move a run into a final state
// carries the effect: a move of one run, a batch of moves and every set cancel.
//
// Whether a call was made is a fact the sender records, not one read off the way the run ended:
// right before a call it sets target on the open attempt (RecordCallSent, and CreateWorkerTask
// for a worker), and it takes that back when the call was refused before anything was sent
// (WithdrawCall). A cancel or a reaper that ends the run reads it from the attempt.

// RunCharge says what a move that ended a run left to be done about its cost.
type RunCharge struct {
	// Settled is set by MoveRuns when the statement that moved the run left no debt: it wrote the
	// cost, or the run owes none. The recorder then has nothing to write.
	Settled bool
}

// CallVia names which call of an attempt was sent.
type CallVia string

// The calls an attempt can make.
const (
	CallPrimary  CallVia = "http"
	CallFallback CallVia = "fallback"
	CallWorker   CallVia = "worker"
)

// callMark is the target of an attempt whose claim sent a call. The claim keeps one that was
// refused from taking back what another call or an earlier claim recorded.
func callMark(via CallVia, claim int64) string {
	return string(via) + ":" + strconv.FormatInt(claim, 10)
}

// The project is a check on the run the id finds. IS TRUE keeps the planner from reading the
// project's runs through an index on project_id instead, which costs the same as the primary key
// while the table is small and stays in the prepared statement's plan as it grows.
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const recordCallSentSQL = `
UPDATE run_attempts a SET target = COALESCE(a.target, $3::text)
FROM runs r
WHERE r.id = $2::uuid AND (r.project_id = $1::uuid) IS TRUE AND r.state <> 'canceled'
  AND a.run_id = r.id AND a.attempt_number = r.attempt AND a.outcome IS NULL`

// RecordCallSent records on the open attempt of a run that a call of this claim is about to go
// out, which is what makes the run owe its cost. It reports false when no open attempt took the
// record: the run was canceled or ended since the claim. A cancel that is committing holds the
// attempt, so the record waits for it and then finds the attempt closed; a cancel that comes after
// the record reads it from the attempt it closes.
//
// It is the one statement between a dispatch's inputs and its send, so it commits without waiting
// for the disk. Every session sees the record at once, and it outlives the sender: a reaper of a
// killed worker still charges the run. Only a database crash before the WAL writer flushes it, with
// no later commit to carry it, loses it, and that run is then not charged.
func (q *Queries) RecordCallSent(ctx context.Context, scope ProjectScope, runID string, claim int64, via CallVia) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordCallSent")
	defer span.End()

	// Asked of the caller's Queries: the bound one hides a transaction it was given.
	statement := recordCallSentSQL
	if q.commitsOnItsOwn(ctx) {
		statement += commitsAsync
	}
	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return false, fmt.Errorf("record call sent: %w", err)
	}
	tag, err := q.db.Exec(ctx, statement, projectID, runID, callMark(via, claim))
	if err != nil {
		return false, fmt.Errorf("record call sent: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// SentCall is a call that RecordCallsSent records, with what RecordCallSent takes for one.
type SentCall struct {
	Scope ProjectScope
	RunID string
	Claim int64
	Via   CallVia
}

// recordCallsSentSQL is recordCallSentSQL for several runs, each checked against its own project.
// NOWAIT fails the statement when another transaction holds one of the attempts.
//
// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
const recordCallsSentSQL = `
WITH calling AS MATERIALIZED (
	SELECT a.id, c.ord, c.mark
	FROM unnest($1::uuid[], $2::uuid[], $3::text[]) WITH ORDINALITY AS c(run_id, project_id, mark, ord)
	JOIN runs r ON r.id = c.run_id
	JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
	WHERE (r.project_id = c.project_id) IS TRUE AND r.state <> 'canceled' AND a.outcome IS NULL
	ORDER BY a.run_id
	FOR NO KEY UPDATE OF a NOWAIT
)
UPDATE run_attempts a SET target = COALESCE(a.target, c.mark)
FROM calling c
WHERE a.id = c.id`

// RecordCallsSent is RecordCallSent for calls of several runs, in one statement. It reports for
// each call, in order, whether an open attempt took the record. It never waits for a lock: while
// another transaction holds an attempt of any of the runs it records nothing and returns an
// error, and the caller records each call with RecordCallSent, which waits.
//
// It takes a system scope because the calls of one worker belong to many projects. Each call
// carries the scope of its own run, and the statement finds the run only in that project.
func (q *Queries) RecordCallsSent(ctx context.Context, system SystemScope, calls []SentCall) ([]bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordCallsSent")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("record calls sent: %w", err)
	}
	runIDs, projectIDs, marks := make([]string, len(calls)), make([]string, len(calls)), make([]string, len(calls))
	for i := range calls {
		projectID, _, err := bindScope(calls[i].Scope)
		if err != nil {
			return nil, fmt.Errorf("record calls sent: %w", err)
		}
		runIDs[i], projectIDs[i], marks[i] = calls[i].RunID, projectID, callMark(calls[i].Via, calls[i].Claim)
	}
	statement := recordCallsSentSQL
	if q.commitsOnItsOwn(ctx) {
		statement += commitsAsync
	}
	rows, err := q.db.Query(ctx, statement+" RETURNING c.ord", runIDs, projectIDs, marks)
	if err != nil {
		return nil, fmt.Errorf("record calls sent: %w", err)
	}
	recorded := make([]bool, len(calls))
	var ord int64
	if _, err := pgx.ForEachRow(rows, []any{&ord}, func() error {
		recorded[ord-1] = true
		return nil
	}); err != nil {
		return nil, fmt.Errorf("record calls sent: %w", err)
	}
	return recorded, nil
}

// WithdrawCall takes back what RecordCallSent or CreateWorkerTask recorded for a call that was
// refused before anything was sent. It removes only what that call of that claim recorded.
func (q *Queries) WithdrawCall(ctx context.Context, scope ProjectScope, runID string, claim int64, via CallVia) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.WithdrawCall")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("withdraw call: %w", err)
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	_, err = q.db.Exec(ctx, `
		UPDATE run_attempts a SET target = NULL
		FROM runs r
		WHERE r.id = $2::uuid AND (r.project_id = $1::uuid) IS TRUE
		  AND a.run_id = r.id AND a.attempt_number = r.attempt AND a.target = $3::text`,
		projectID, runID, callMark(via, claim))
	if err != nil {
		return fmt.Errorf("withdraw call: %w", err)
	}
	return nil
}

// runChargeEffect writes the cost of the runs of moved that ended and made a call. source selects
// them from moved as m. The attempt a statement closes is read from run_attempt_close, which
// returns it as it is now, with a call recorded after the statement's snapshot.
//
// A run that no budget of its project, its organization or its job can apply to, and that holds
// no reservation, has its ledger row and its day's meter written here: the cost commits with the
// move, so a process killed after the move owes nothing, and the run costs the recorder no
// transaction. The ledger key is the one the recorder uses, so a recorder that runs anyway writes
// nothing twice. The triggers of billing_cost_events count the row against budgets, which there
// are none of unless one was created since the check; creating one seeds its counter under a lock
// this statement's trigger holds shared until it commits.
//
// A workflow run owes nothing here: each of its calls is charged at its own end (settleWorkflowCallSQL).
//
// Every other run that owes a cost, and a cost row already in the ledger, leaves the debt row,
// which the recorder settles after the commit. The meters of one statement are written in key
// order so that concurrent batches cannot deadlock on them.
func runChargeEffect(source string) string {
	worker := "m.dispatch_mode = '" + string(domain.ExecutionModeWorker) + "'"
	return `run_charged AS (
	SELECT m.id, m.project_id, m.environment_id, m.definition_id, ` + worker + ` AS worker_mode,
	       CASE WHEN ` + worker + ` THEN ` + strconv.FormatInt(domain.WorkerRunCostMicroUSD, 10) +
		` ELSE ` + strconv.FormatInt(domain.HTTPRunCostMicroUSD, 10) + ` END::bigint AS amount
	FROM ` + source + `
	WHERE m.state NOT IN ` + runUnfinishedStates + ` AND m.kind <> 'workflow'
	  AND (m.id IN (SELECT c.run_id FROM run_attempt_close c WHERE c.target IS NOT NULL)
	       OR EXISTS (SELECT 1 FROM run_attempts a WHERE a.run_id = m.id AND a.target IS NOT NULL))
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

// RecordUncalledClaim records that the claim of a run just paused was stopped before its call.
// The claim's attempt ends canceled, as a snooze's does, so it does not count as a start. A run
// that starts again an attempt which had made a call keeps it. The run loses its start deadline:
// with its only attempt canceled it counts as never started, and it would expire once released.
func (q *Queries) RecordUncalledClaim(ctx context.Context, scope ProjectScope, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RecordUncalledClaim")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("record uncalled claim: %w", err)
	}
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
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
