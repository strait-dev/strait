package main

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	"strait/internal/config"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/workflow"

	"github.com/jackc/pgx/v5/pgxpool"
)

// databasePools are the connection pools of one process, one per path. A path
// the mode does not run shares the background pool, and a connection budget too
// small to split is one pool for every path.
type databasePools struct {
	api        *pgxpool.Pool
	dispatch   *pgxpool.Pool
	background *pgxpool.Pool
	analytics  *pgxpool.Pool
	// locks is nil when leader locks are taken on the background pool.
	locks  *pgxpool.Pool
	opened []openedPool
}

type openedPool struct {
	class store.PoolClass
	pool  *pgxpool.Pool
}

// connectDatabasePools opens the pools store.PlanPools asks for, applying each
// instrument to all of them.
func connectDatabasePools(
	ctx context.Context,
	cfg *config.Config,
	instrument ...func(*pgxpool.Config),
) (*databasePools, error) {
	plan := store.PlanPools(cfg)
	pools := &databasePools{}
	byClass := make(map[store.PoolClass]*pgxpool.Pool, len(plan.Pools))
	for _, spec := range plan.Pools {
		poolConfig, err := store.NewClassPoolConfig(cfg, spec)
		if err != nil {
			pools.Close()
			return nil, err
		}
		pool, err := connectPool(ctx, cfg, poolConfig, instrument...)
		if err != nil {
			pools.Close()
			return nil, fmt.Errorf("%s pool: %w", spec.Class, err)
		}
		byClass[spec.Class] = pool
		pools.opened = append(pools.opened, openedPool{class: spec.Class, pool: pool})
	}
	pools.api = byClass[plan.API]
	pools.dispatch = byClass[plan.Dispatch]
	pools.background = byClass[plan.Background]
	pools.analytics = byClass[plan.Analytics]
	pools.locks = byClass[plan.Locks]

	if plan.Dispatch == store.PoolShared {
		slog.Warn("one database pool serves every path; the scheduler can take the connections claims need",
			"db_max_conns", cfg.DBMaxConns, "split_from", config.DBMinConnsForPoolSplit)
	}
	return pools, nil
}

// Close closes every pool, the last one opened first.
func (p *databasePools) Close() {
	for _, opened := range slices.Backward(p.opened) {
		opened.pool.Close()
	}
}

// newPoolTuners returns the tuning advice loop of every pool.
func newPoolTuners(pools *databasePools) ([]*store.PoolTuner, error) {
	tuners := make([]*store.PoolTuner, 0, len(pools.opened))
	for _, opened := range pools.opened {
		size := opened.pool.Config()
		tuner, err := store.NewPoolTuner(opened.pool, slog.Default(), size.MaxConns, size.MinConns)
		if err != nil {
			return nil, fmt.Errorf("init %s pool tuner: %w", opened.class, err)
		}
		tuners = append(tuners, tuner.Named(opened.class))
	}
	return tuners, nil
}

// workflowRuntime is the workflow engine and step callback of one path.
type workflowRuntime struct {
	engine   *workflow.WorkflowEngine
	callback *workflow.StepCallback
}

// dispatchRuntime is what the executor claims, heartbeats and completes with.
type dispatchRuntime struct {
	dataPath
	engine       *workflow.WorkflowEngine
	stepCallback *workflow.StepCallback
}

// dataPath is how one path of the process reaches the database.
type dataPath struct {
	pool    *pgxpool.Pool
	queries *store.Queries
	queue   *queue.PgQueQueue
}

type dataPaths struct {
	api        dataPath
	dispatch   dataPath
	background dataPath
}

// newDataPaths gives each path a store and a queue on its own pool. prepare
// gives a store the keys and clients every store of the process has.
func newDataPaths(
	pools *databasePools,
	queueConfig queue.PgQueConfig,
	backpressure *queue.Backpressure,
	prepare func(*store.Queries) error,
) (dataPaths, error) {
	newPath := func(pool *pgxpool.Pool, queueConfig queue.PgQueConfig) (dataPath, error) {
		queries := store.NewWithContextRouting(pool)
		if err := prepare(queries); err != nil {
			return dataPath{}, err
		}
		writer := queue.NewPostgresRunWriter(pool, queue.WithBackpressureController(backpressure))
		return dataPath{pool: pool, queries: queries, queue: queue.NewPgQueQueue(pool, writer, queueConfig)}, nil
	}

	dispatch, err := newPath(pools.dispatch, queueConfig)
	if err != nil {
		return dataPaths{}, err
	}
	// Only the dispatch queue claims, so the others tell it about new routes.
	queueConfig.OnNewRoute = dispatch.queue.ForgetWorkerRoutes
	api, err := newPath(pools.api, queueConfig)
	if err != nil {
		return dataPaths{}, err
	}
	background, err := newPath(pools.background, queueConfig)
	if err != nil {
		return dataPaths{}, err
	}
	background.queries.SetLockSessionPool(pools.locks)
	return dataPaths{api: api, dispatch: dispatch, background: background}, nil
}
