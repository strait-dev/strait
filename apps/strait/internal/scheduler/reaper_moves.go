package scheduler

import (
	"context"
	"log/slog"

	"strait/internal/store"
)

// reaperMoveFailureLimit is how many writes made alone may fail in a row before
// a pass leaves the rest for the next one, so a database that is down is not
// asked once for every run.
const reaperMoveFailureLimit = 3

// moveRuns writes the moves of one pass in one statement and returns the result
// of each. A statement fails as a whole, so when it does the moves are written
// one at a time and a row the database refuses cannot hold back the rest.
func (r *Reaper) moveRuns(ctx context.Context, operation string, moves []store.RunMove) []error {
	if len(moves) == 0 {
		return nil
	}
	results, err := r.store.MoveRuns(ctx, moves)
	if err == nil {
		return results
	}
	results = make([]error, len(moves))
	for i := range results {
		results[i] = err
	}
	if len(moves) == 1 || ctx.Err() != nil {
		return results
	}
	slog.Warn("run move batch failed; moving the runs one at a time", "operation", operation, "runs", len(moves), "error", err)
	r.recordOperation(ctx, operation, "batch_split")
	failures := 0
	for i := range moves {
		one, err := r.store.MoveRuns(ctx, moves[i:i+1])
		if err != nil {
			results[i] = err
			failures++
			if failures >= reaperMoveFailureLimit {
				break
			}
			continue
		}
		results[i], failures = one[0], 0
	}
	return results
}
