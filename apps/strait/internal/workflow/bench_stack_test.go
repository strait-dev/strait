//go:build integration

package workflow_test

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflow"

	"github.com/stretchr/testify/require"
)

var benchDB struct {
	once sync.Once
	db   *testutil.TestDB
	err  error
}

func workflowTestDB(tb testing.TB) *testutil.TestDB {
	tb.Helper()
	benchDB.once.Do(func() {
		benchDB.db, benchDB.err = testutil.SetupSharedTestDB(context.Background(), "../../migrations", "workflow")
	})
	require.NoError(tb, benchDB.err)
	return benchDB.db
}

func newWorkflowStack(queries *store.Queries, q *queue.PgQueQueue, logger *slog.Logger) (*workflow.WorkflowEngine, *workflow.StepCallback, func(context.Context) error) {
	engine := workflow.NewWorkflowEngine(queries, q, logger)
	callback := workflow.NewStepCallback(queries, engine, logger)
	processor := workflow.NewProgressionProcessor(queries, callback, workflow.ProgressionProcessorConfig{
		Interval: 100 * time.Millisecond, Limit: 100, Logger: logger,
	})
	return engine, callback, processor.ProcessOnce
}

// startBenchBackground runs what main.go runs beside the callback.
func startBenchBackground(h *stepBench) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = h.advance(ctx)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func reportLatency(b *testing.B, latencies []time.Duration) {
	b.Helper()
	slices.Sort(latencies)
	at := func(p float64) float64 {
		return float64(latencies[int(p*float64(len(latencies)-1))].Microseconds()) / 1000
	}
	b.ReportMetric(at(0.50), "p50-ms")
	b.ReportMetric(at(0.99), "p99-ms")
}
