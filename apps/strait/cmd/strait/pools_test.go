package main

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/workflow"
)

// lazyPool returns a pool that has not connected to anything.
func lazyPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://localhost:1/strait")
	require.NoError(t, err)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// The executor claims, heartbeats and completes. Nothing it uses for that may
// sit on the pool the scheduler fills.
func TestExecutorRunsOnTheDispatchPath(t *testing.T) {
	t.Parallel()

	pools := &databasePools{api: lazyPool(t), dispatch: lazyPool(t), background: lazyPool(t), analytics: lazyPool(t)}
	pools.scope(store.PlanPools(&config.Config{Mode: "all", DBMaxConns: 50}))
	paths, err := newDataPaths(pools, queue.PgQueConfig{}, nil, func(*store.Queries) error { return nil })
	require.NoError(t, err)
	dispatchCallback, backgroundCallback := &workflow.StepCallback{}, &workflow.StepCallback{}
	cfg := &config.Config{Mode: "all"}

	got := buildExecutorConfig(workerRuntimeDeps{
		config:       cfg,
		queries:      paths.background.queries,
		txPool:       paths.background.db,
		db:           paths.background.db,
		queue:        paths.background.queue,
		stepCallback: backgroundCallback,
		dispatch:     dispatchRuntime{dataPath: paths.dispatch, stepCallback: dispatchCallback},
	}, nil, nil, nil, nil)

	t.Run("DB-095 the store, transactions and queue are the dispatch path's", func(t *testing.T) {
		t.Parallel()

		assert.Same(t, paths.dispatch.queries, got.Store)
		assert.Same(t, paths.dispatch.db, got.TxPool)
		assert.Same(t, paths.dispatch.queue, got.Queue)
		assert.Same(t, dispatchCallback, got.WorkflowCallback)
		assert.NotNil(t, got.RunCostRecorder)
		assert.NotNil(t, got.RunAdmission)
		assert.NotNil(t, got.DeadLetterCap)
	})
}
