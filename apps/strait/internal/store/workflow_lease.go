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

// The sweep of workflow calls whose lease ran out (specs/workflowcall, rules 4 and 5; LeaseOut). A call holds its run
// through the open run_attempts row; when the call stops answering, its saves stop renewing the lease and the sweep
// ends the call as a failed one. A run with a pause request is paused instead, so the request outlives the call
// that never heard of it (PauseNotLost).

// StaleWorkflowCall is a call of a running workflow run whose lease ran out when the sweep read it.
type StaleWorkflowCall struct {
	RunID, ProjectID string
	Attempt          int
	Claim            int64
}

// maxStaleWorkflowCalls is the most calls one pass of the sweep ends. The next pass takes the rest.
const maxStaleWorkflowCalls = 1000

// staleWorkflowLease is the condition of an attempt whose call stopped renewing its lease: silent for the lease its
// claim gave it. The heartbeat of the executor renews the lease while the call is open, over HTTP and on a worker,
// so a call that saves nothing for longer than the stale threshold keeps its run (specs/runs and specs/drain,
// beatWorkflow). threshold ($1) stands in only for an attempt that has no lease.
const staleWorkflowLease = `a.heartbeat_at < now() - COALESCE(a.lease_duration, $1::interval)`

// workflowStaleCallsSQL lists the calls whose lease ran out, oldest first. It reads the open attempts through their
// partial index, as the job reaper does. A run on a worker with an open task is the gateway's to recover.
//
// state-ok: the open attempts are read through their own partial index, and each names its run.
const workflowStaleCallsSQL = `/* action=reaper */
SELECT r.id::text, r.project_id::text, r.attempt, r.ready_generation
FROM runs r
JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt AND a.outcome IS NULL
WHERE r.state = 'running' AND r.kind = 'workflow' AND ` + staleWorkflowLease + `
  AND (r.dispatch_mode <> 'worker' OR NOT EXISTS (
    SELECT 1 FROM worker_tasks wt
    WHERE wt.run_id = r.id AND wt.attempt = r.attempt
      AND wt.status IN ('assigned', 'accepted', 'result_received', 'finalizing')
  ))
ORDER BY a.heartbeat_at
LIMIT $2`

// ListStaleWorkflowCalls lists the calls of workflow runs whose lease ran out, for every project. threshold is the
// lease of an attempt that has none of its own.
func (q *Queries) ListStaleWorkflowCalls(ctx context.Context, threshold time.Duration) ([]StaleWorkflowCall, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListStaleWorkflowCalls")
	defer span.End()
	ctx = PlatformContext(ctx, PlatformScheduler)

	rows, err := q.db.Query(ctx, workflowStaleCallsSQL, threshold, maxStaleWorkflowCalls)
	if err != nil {
		return nil, fmt.Errorf("list stale workflow calls: %w", err)
	}
	calls, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (StaleWorkflowCall, error) {
		var (
			call    StaleWorkflowCall
			attempt int32
		)
		err := row.Scan(&call.RunID, &call.ProjectID, &attempt, &call.Claim)
		call.Attempt = int(attempt)
		return call, err
	})
	if err != nil {
		return nil, fmt.Errorf("list stale workflow calls: %w", err)
	}
	return calls, nil
}

// workflowStaleLockSQL locks the run of a stale call and its open attempt, in the order every move locks them, and
// says whether the lease is still out. A save that renewed the lease after the list, or a move since, leaves the
// call alone: no row, or false.
const workflowStaleLockSQL = `
SELECT ` + staleWorkflowLease + `
FROM runs r
JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt AND a.outcome IS NULL
WHERE r.id = $2::uuid AND r.project_id = $3::uuid AND r.kind = 'workflow' AND r.state = 'running'
  AND r.ready_generation = $4 AND r.attempt = $5
FOR NO KEY UPDATE OF r, a`

// EndStaleWorkflowCall ends a call whose lease ran out, in one transaction that locks the run and its attempt and
// checks the lease again. A run with a pause request is paused; any other run moves as decide says, which is the
// move of a failed call. The zero move says the call was not stale any more.
func (q *Queries) EndStaleWorkflowCall(ctx context.Context, scope ProjectScope, call StaleWorkflowCall, threshold time.Duration, decide func(WorkflowCallState) WorkflowCallMove) (WorkflowCallMove, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.EndStaleWorkflowCall")
	defer span.End()

	bound, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return WorkflowCallMove{}, fmt.Errorf("end stale workflow call: %w", err)
	}
	ctx = WithRunClaim(ctx, call.RunID, call.Claim)
	end := WorkflowCallEnd{RunID: call.RunID, Attempt: call.Attempt, Claim: call.Claim}
	var move WorkflowCallMove
	err = bound.RunInTx(ctx, func(ctx context.Context, tx *Queries) error {
		move = WorkflowCallMove{}
		var stale bool
		err := tx.db.QueryRow(ctx, workflowStaleLockSQL, threshold, call.RunID, projectID, call.Claim, call.Attempt).Scan(&stale)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && !stale {
			return nil
		}
		if err != nil {
			return err
		}
		move, err = tx.endWorkflowCallInTx(ctx, scope, projectID, end, func(state WorkflowCallState) WorkflowCallMove {
			return staleCallMove(state, decide)
		})
		return err
	})
	if err != nil {
		return WorkflowCallMove{}, fmt.Errorf("end stale workflow call: %w", err)
	}
	return move, nil
}

// staleCallMove pauses a run whose call lost its lease with a pause request, whatever decide would do with a failed
// call: the person asked for a pause, not for another call or for the dead letter queue.
func staleCallMove(state WorkflowCallState, decide func(WorkflowCallState) WorkflowCallMove) WorkflowCallMove {
	if state.Held && state.PauseRequested {
		return WorkflowCallMove{To: domain.RunStatePaused}
	}
	return decide(state)
}
