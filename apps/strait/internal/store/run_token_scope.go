package store

import (
	"context"
	"fmt"
	"strconv"
)

// The calls a run token makes carry the project of the token's run. Each statement keeps to that
// project, so a handler that named another run could not reach it. A run outside the project is
// ErrRunNotFound; one inside it that the caller no longer holds is ErrRunConflict.

// runOfProject is the SQL condition that the run aliased r belongs to the live project bound to
// parameter param.
func runOfProject(r string, param int) string {
	p := "$" + strconv.Itoa(param)
	return r + ".project_id = " + p + " AND " + liveProject(p)
}

// refusedRunTokenWrite names why a call fenced on the run's attempt matched nothing.
func (q *Queries) refusedRunTokenWrite(ctx context.Context, scope ProjectScope, runID string, attempt int) error {
	if err := q.requireRunsInScope(ctx, scope, runID); err != nil {
		return err
	}
	return fmt.Errorf("%w: run %s is not active for attempt %d", ErrRunConflict, runID, attempt)
}

// requireRunHeld refuses unless the run is running or waiting on attempt under the claim in ctx.
// A non-empty jobID must also be the run's job.
func (q *Queries) requireRunHeld(ctx context.Context, scope ProjectScope, runID, jobID string, attempt int) error {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return err
	}
	var held bool
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	err = q.db.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM runs jr
			WHERE jr.id = $1
			  AND jr.attempt = $2
			  AND ($3::text = '' OR jr.definition_id = NULLIF($3::text, '')::uuid)
			  AND jr.state IN ('running', 'waiting') AND `+runHeldClaim("jr", 4)+`
			  AND `+runOfProject("jr", 5)+`
		)`, runID, attempt, jobID, runClaimParam(ctx, runID), projectID).Scan(&held)
	if err != nil {
		return fmt.Errorf("check run active for attempt: %w", err)
	}
	if !held {
		return q.refusedRunTokenWrite(ctx, scope, runID, attempt)
	}
	return nil
}
