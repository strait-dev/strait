package main

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"
	concpool "github.com/sourcegraph/conc/pool"

	"strait/internal/config"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/workflow"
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

	// Statements reach the pools through these, which run each one under the
	// scope its context names (see store.ScopedPool).
	apiDB        *store.ScopedPool
	dispatchDB   *store.ScopedPool
	backgroundDB *store.ScopedPool
	analyticsDB  *store.ScopedPool
	// serviceDB is for what every path calls into, such as usage and
	// backpressure: it runs on the API pool whatever the scope.
	serviceDB *store.ScopedPool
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
	pools.scope(plan)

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

// scope gives each path its way to the database. A request sends what spans
// projects to the background pool; the other paths keep it on their own.
func (p *databasePools) scope(plan store.PoolPlan) {
	p.apiDB = store.NewScopedPool(p.api, p.background, plan.Background.SpansProjects())
	p.dispatchDB = store.NewScopedPool(p.dispatch, p.dispatch, plan.Dispatch.SpansProjects())
	p.backgroundDB = store.NewScopedPool(p.background, p.background, plan.Background.SpansProjects())
	p.analyticsDB = store.NewScopedPool(p.analytics, p.analytics, plan.Analytics.SpansProjects())
	p.serviceDB = store.NewScopedPool(p.api, p.api, plan.API.SpansProjects())
}

// goPlatform runs a background service on g with a context that spans projects
// for reason. Request serving never starts from one of these contexts.
func goPlatform(g *concpool.ContextPool, reason store.PlatformReason, service func(context.Context) error) {
	g.Go(func(ctx context.Context) error {
		return service(store.PlatformContext(ctx, reason))
	})
}

// monitoredAuditCounter counts the audit deadletter under the monitoring scope:
// a health probe is no request and names no project.
type monitoredAuditCounter struct{ queries *store.Queries }

func (m monitoredAuditCounter) CountAuditEventsDeadletter(ctx context.Context) (int64, error) {
	return m.queries.CountAuditEventsDeadletter(store.PlatformContext(ctx, store.PlatformMonitoring))
}

// checkScopes refuses to start on a pool whose sessions have the wrong scope.
func (p *databasePools) checkScopes(ctx context.Context) error {
	for _, opened := range p.opened {
		if err := store.CheckPoolScope(ctx, opened.class, opened.pool); err != nil {
			return err
		}
	}
	return nil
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
	// pool is the path's own pool, for its statistics; statements go through db.
	pool    *pgxpool.Pool
	db      *store.ScopedPool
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
	newPath := func(pool *pgxpool.Pool, db *store.ScopedPool, queueConfig queue.PgQueConfig) (dataPath, error) {
		queries := store.NewWithContextRouting(db)
		if err := prepare(queries); err != nil {
			return dataPath{}, err
		}
		writer := queue.NewPostgresRunWriter(db, queue.WithBackpressureController(backpressure))
		return dataPath{pool: pool, db: db, queries: queries, queue: queue.NewPgQueQueue(db, writer, queueConfig)}, nil
	}

	dispatch, err := newPath(pools.dispatch, pools.dispatchDB, queueConfig)
	if err != nil {
		return dataPaths{}, err
	}
	// Only the dispatch queue claims, so the others tell it about new routes.
	queueConfig.OnNewRoute = dispatch.queue.ForgetWorkerRoutes
	api, err := newPath(pools.api, pools.apiDB, queueConfig)
	if err != nil {
		return dataPaths{}, err
	}
	background, err := newPath(pools.background, pools.backgroundDB, queueConfig)
	if err != nil {
		return dataPaths{}, err
	}
	background.queries.SetLockSessionPool(pools.locks)
	return dataPaths{api: api, dispatch: dispatch, background: background}, nil
}

// newWorkerPressure watches pool against DB_BACKPRESSURE_ACQUIRE_WAIT_THRESHOLD, the wait past
// which the API sheds requests too. It is nil, which never reports pressure, when there is no pool
// or no threshold.
func newWorkerPressure(pool *pgxpool.Pool, cfg *config.Config) *workerPressure {
	if pool == nil || cfg == nil || cfg.DBBackpressureDisabled || cfg.DBBackpressureAcquireWaitThreshold <= 0 {
		return nil
	}
	return &workerPressure{
		threshold: cfg.DBBackpressureAcquireWaitThreshold,
		read: func() poolWaits {
			stat := pool.Stat()
			return poolWaits{
				acquires: stat.AcquireCount(),
				waited:   stat.AcquireDuration(),
				full:     stat.AcquiredConns() >= stat.MaxConns(),
				open:     stat.TotalConns(),
				limit:    stat.MaxConns(),
			}
		},
	}
}
