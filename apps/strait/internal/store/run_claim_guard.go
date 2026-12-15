package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// runHeldClaim is the SQL condition that the claim in parameter param still holds the run
// aliased r: the run carries its generation, or the holder released it by putting the run into
// waiting, which carries the next one. A NULL parameter is a caller that holds no claim.
func runHeldClaim(r string, param int) string {
	claim := "$" + strconv.Itoa(param) + "::bigint"
	return "(" + claim + " IS NULL OR " + r + ".ready_generation = " + claim + " + (" + r + ".state = 'waiting')::int)"
}

// runClaimParam is the argument of runHeldClaim: the claim ctx holds on the run, or nil.
func runClaimParam(ctx context.Context, runID string) *int64 {
	generation, ok := runClaimGeneration(ctx, runID)
	if !ok {
		return nil
	}
	return &generation
}

// HoldRunClaim refuses with ErrRunConflict unless the run is running or waiting on attempt under
// the claim in ctx, and keeps it so until the transaction of q ends. It takes the project row
// before the run row, the order a project delete takes them in. Writes that create something on
// behalf of a run, such as a child run, call it in the transaction that creates it.
func (q *Queries) HoldRunClaim(ctx context.Context, runID string, attempt int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.HoldRunClaim")
	defer span.End()

	var held string
	// run-kinds: job, workflow, agent, external. A claim, a run token or the job run of a step names it.
	err := q.db.QueryRow(ctx, `
		WITH `+runProjectLock("(SELECT project_id FROM runs WHERE id = $1::uuid)")+`
		SELECT r.id FROM runs r
		WHERE r.id = $1::uuid AND r.attempt = $2 AND r.state IN ('running', 'waiting')
		  AND `+runHeldClaim("r", 3)+`
		  AND `+runProjectLive+`
		FOR SHARE OF r`, runID, attempt, runClaimParam(ctx, runID)).Scan(&held)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: run %s is not active for attempt %d", ErrRunConflict, runID, attempt)
	}
	if err != nil {
		return fmt.Errorf("hold run claim: %w", err)
	}
	return nil
}
