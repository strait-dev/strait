package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// A run that ends owes its chain: the job it chains to, or the pipeline, on the outcome it
// reached. The statement that ends the run writes a run_chains row in the same transaction (the
// run_chain effect), the process that ended it starts the chain and deletes the row, and the chain
// relay starts the chain of a row that outlived its grace period. specs/job-chain models this.

// runChainStates are the states a run ends in that a job can chain on: success, and the three
// failures. A canceled or expired run chains to nothing.
const runChainStates = `('completed', 'failed', 'timed_out', 'dead_letter')`

// runChainConfigured is true when the job row aliased a chains on the outcome of the run in
// moved row m: on_complete after a success, on_failure after a failure.
func runChainConfigured(a, m string) string {
	return `((` + m + `.state = 'completed' AND (COALESCE(` + a + `.on_complete_trigger_job, '') <> '' OR COALESCE(` + a + `.on_complete_trigger_pipeline, '') <> ''))` +
		` OR (` + m + `.state <> 'completed' AND (COALESCE(` + a + `.on_failure_trigger_job, '') <> '' OR COALESCE(` + a + `.on_failure_trigger_pipeline, '') <> '')))`
}

// runChainEffect records what an ended run chains to. The chain of a run is read from the job
// version the run was pinned to, as the process that starts it reads it, and from the job as it
// is now: a row for a run that chains to nothing is deleted by the relay without a start. The
// conflict target is the primary key: a dead letter that is replayed and ends again before its
// first row was deleted keeps the one row, and the key chain:<run id> keeps the chain to one start.
var runChainEffect = `
run_chain AS (
	INSERT INTO run_chains (run_id, project_id, environment_id)
	SELECT m.id, m.project_id, m.environment_id FROM changed m
	WHERE m.from_state IS DISTINCT FROM m.state
	  AND m.state IN ` + runChainStates + `
	  AND (EXISTS (SELECT 1 FROM jobs j WHERE j.id = m.definition_id AND ` + runChainConfigured("j", "m") + `)
	    OR EXISTS (SELECT 1 FROM job_versions v WHERE v.job_id = m.definition_id AND v.version = m.job_version
	               AND ` + runChainConfigured("v", "m") + `))
	ON CONFLICT (run_id) DO NOTHING
)`

// RunChain is a run that ended and whose chain the relay is to start.
type RunChain struct {
	RunID     string
	ProjectID string
	// Attempts counts the claims of this row, this one included.
	Attempts  int
	CreatedAt time.Time
}

// ClaimRunChains takes up to limit rows that are due and not held, for lease, oldest first. A row
// whose run is gone is deleted instead of returned. A relay that dies leaves its rows to the first
// pass after the lease lapses. The scan does not use SKIP LOCKED: one relay claims at a time, under
// the scheduler's advisory lock, and the lease is what keeps a row from being started twice at once.
func (q *Queries) ClaimRunChains(ctx context.Context, system SystemScope, limit int, lease time.Duration) ([]RunChain, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ClaimRunChains")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return nil, fmt.Errorf("claim run chains: %w", err)
	}
	var claimed []RunChain
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		claimed = claimed[:0]
		// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
		rows, err := tq.db.Query(ctx, `
			WITH due AS (
				SELECT run_id FROM run_chains
				WHERE failed_at IS NULL AND next_attempt_at <= now()
				  AND (claimed_until IS NULL OR claimed_until < now())
				ORDER BY next_attempt_at, run_id
				LIMIT $1
				FOR UPDATE
			),
			gone AS (
				DELETE FROM run_chains c USING due
				WHERE c.run_id = due.run_id AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = c.run_id)
			)
			UPDATE run_chains c SET
				claimed_until = now() + make_interval(secs => $2),
				attempts = c.attempts + 1
			FROM due
			WHERE c.run_id = due.run_id AND EXISTS (SELECT 1 FROM runs r WHERE r.id = c.run_id)
			RETURNING c.run_id::text, c.project_id::text, c.attempts, c.created_at`,
			limit, lease.Seconds())
		if err != nil {
			return fmt.Errorf("claim run chains: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var chain RunChain
			if err := rows.Scan(&chain.RunID, &chain.ProjectID, &chain.Attempts, &chain.CreatedAt); err != nil {
				return fmt.Errorf("scan run chain: %w", err)
			}
			claimed = append(claimed, chain)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

// FinishRunChain deletes the row of a run whose chain has been started or needs none. A row that is
// already gone is not an error. The row must belong to the scope's project.
func (q *Queries) FinishRunChain(ctx context.Context, scope TenantScope, runID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FinishRunChain")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("finish run chain: %w", err)
	}
	if _, err := q.db.Exec(ctx, `DELETE FROM run_chains WHERE run_id = $1::uuid AND project_id = $2::uuid`, runID, projectID); err != nil {
		return fmt.Errorf("finish run chain: %w", err)
	}
	return nil
}

// RetryRunChain releases a claimed row to be tried again after backoff, and records why in
// reason, which is a class of failure and never an error text. A row that has been claimed
// maxAttempts times is given up on instead: it keeps its place for an operator and is not
// claimed again. It reports whether it gave up.
func (q *Queries) RetryRunChain(ctx context.Context, system SystemScope, runID string, backoff time.Duration, reason string, maxAttempts int) (bool, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RetryRunChain")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return false, fmt.Errorf("retry run chain: %w", err)
	}
	var gaveUp bool
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		err := tq.db.QueryRow(ctx, `
			UPDATE run_chains SET
				claimed_until = NULL,
				last_error = $3,
				next_attempt_at = now() + make_interval(secs => $2),
				failed_at = CASE WHEN attempts >= $4 THEN now() END
			WHERE run_id = $1::uuid
			RETURNING failed_at IS NOT NULL`,
			runID, backoff.Seconds(), reason, maxAttempts).Scan(&gaveUp)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	if err != nil {
		return false, fmt.Errorf("retry run chain: %w", err)
	}
	return gaveUp, nil
}

// RunChainStats is the backlog of the chain relay.
type RunChainStats struct {
	// Pending counts rows the relay has yet to start, past their grace period or not.
	Pending int
	// Failed counts rows the relay gave up on.
	Failed int
	// OldestDue is how long the oldest due row has waited past its grace period.
	OldestDue time.Duration
}

// RunChainStats reads the backlog of the chain relay.
func (q *Queries) RunChainStats(ctx context.Context, system SystemScope) (RunChainStats, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.RunChainStats")
	defer span.End()

	if err := bindSystemScope(system); err != nil {
		return RunChainStats{}, fmt.Errorf("run chain stats: %w", err)
	}
	var stats RunChainStats
	err := q.inEveryProject(ctx, func(ctx context.Context, tq *Queries) error {
		var oldest float64
		err := tq.db.QueryRow(ctx, `
			SELECT count(*) FILTER (WHERE failed_at IS NULL),
			       count(*) FILTER (WHERE failed_at IS NOT NULL),
			       COALESCE(max(extract(epoch FROM now() - next_attempt_at)) FILTER (WHERE failed_at IS NULL AND next_attempt_at <= now()), 0)
			FROM run_chains`).Scan(&stats.Pending, &stats.Failed, &oldest)
		stats.OldestDue = time.Duration(oldest * float64(time.Second))
		return err
	})
	if err != nil {
		return RunChainStats{}, fmt.Errorf("run chain stats: %w", err)
	}
	return stats, nil
}
