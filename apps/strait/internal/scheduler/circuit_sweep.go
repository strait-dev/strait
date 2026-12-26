package scheduler

import (
	"context"
	"log/slog"

	"strait/internal/store"
)

const circuitSweepBatch = 500

var circuitSweepScope = store.NewSystemScope("endpoint circuit sweep")

// sweepIdleCircuits removes the circuits of endpoints that no call has changed for store.EndpointCircuitKept. One
// batch per pass keeps the delete short.
func (r *Reaper) sweepIdleCircuits(ctx context.Context) {
	swept, err := r.store.SweepIdleCircuits(ctx, circuitSweepScope, circuitSweepBatch)
	if err != nil {
		slog.Error("failed to sweep idle endpoint circuits", "error", err)
		r.recordOperation(ctx, "sweep_idle_circuits", "error")
		return
	}
	if swept > 0 {
		slog.Info("swept idle endpoint circuits", "count", swept)
	}
}
