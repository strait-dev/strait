//go:build integration

package workflow_test

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflow"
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

func newWorkflowStack(queries *store.Queries, q *queue.PgQueQueue, logger *slog.Logger) (*workflow.WorkflowEngine, *workflow.StepCallback) {
	engine := workflow.NewWorkflowEngine(queries, q, logger)
	return engine, workflow.NewStepCallback(queries, engine, logger)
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
