package store

import (
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/config"
)

// PoolClass names the path a connection pool serves. Each path has a pool of its
// own so that one that holds every connection cannot stall the others.
type PoolClass string

const (
	// PoolShared serves every path when there are too few connections to split.
	PoolShared PoolClass = "shared"
	// PoolAPI serves HTTP requests, triggers included.
	PoolAPI PoolClass = "api"
	// PoolDispatch serves claims, heartbeats and completions.
	PoolDispatch PoolClass = "dispatch"
	// PoolBackground serves the scheduler, the outbox relay and the delivery
	// workers.
	PoolBackground PoolClass = "background"
	// PoolAnalytics serves analytics reads.
	PoolAnalytics PoolClass = "analytics"
	// PoolLocks holds the sessions of the scheduler's leader locks. A pass keeps
	// its lock session while it takes background connections, so the two cannot
	// come out of one pool: see specs/lock-sessions.
	PoolLocks PoolClass = "locks"
)

// SpansProjects reports whether a pool of the class connects with the platform
// scope: the executor's path and the background one. A shared pool serves API
// requests too, so it does not.
func (c PoolClass) SpansProjects() bool {
	return c == PoolDispatch || c == PoolBackground
}

// Bounds of the lock session pool. A loop that finds it full waits for another
// loop's pass to end.
const (
	minLockConns int32 = 4
	maxLockConns int32 = 8
)

// PoolSpec is one pool a process opens.
type PoolSpec struct {
	Class    PoolClass
	MaxConns int32
	MinConns int32
}

// PoolPlan is the pools a process opens and which of them serves each path.
type PoolPlan struct {
	Pools      []PoolSpec
	API        PoolClass
	Dispatch   PoolClass
	Background PoolClass
	Analytics  PoolClass
	// Locks is empty when leader locks are taken on the background pool's own
	// connections: a process with no scheduler, or one with a shared pool.
	Locks PoolClass
}

type poolShare struct {
	class      PoolClass
	percent    int32
	configured int32
}

// PlanPools splits DB_MAX_CONNS between the paths the mode of cfg runs.
//
//nolint:maintidx // One table of pool sizes by mode.
func PlanPools(cfg *config.Config) PoolPlan {
	if cfg.DBMaxConns < config.DBMinConnsForPoolSplit {
		return PoolPlan{
			Pools: []PoolSpec{{Class: PoolShared, MaxConns: cfg.DBMaxConns, MinConns: cfg.DBMinConns}},
			API:   PoolShared, Dispatch: PoolShared, Background: PoolShared, Analytics: PoolShared,
		}
	}

	plan := PoolPlan{API: PoolAPI, Dispatch: PoolDispatch, Background: PoolBackground, Analytics: PoolAnalytics}
	// Requests are what a node holds connections for under load: a trigger keeps
	// one from its first statement to its commit. A node that runs every path keeps
	// half for requests.
	apiPercent, dispatchPercent, backgroundPercent, analyticsPercent := int32(50), int32(25), int32(15), int32(10) //nolint:mnd // The shares explained above.
	api := poolShare{class: PoolAPI, percent: apiPercent, configured: cfg.DBAPIMaxConns}
	dispatch := poolShare{class: PoolDispatch, percent: dispatchPercent, configured: cfg.DBDispatchMaxConns}
	background := poolShare{class: PoolBackground, percent: backgroundPercent, configured: cfg.DBBackgroundMaxConns}
	analytics := poolShare{class: PoolAnalytics, percent: analyticsPercent, configured: cfg.DBAnalyticsMaxConns}

	shares := []poolShare{api, dispatch, background, analytics}
	switch cfg.Mode {
	case config.ModeAPI:
		// It executes nothing. Its background pool serves the statements of requests
		// that span projects and the wakes of committed runs.
		api.percent, background.percent, analytics.percent = 70, 20, 10
		shares = []poolShare{api, background, analytics}
		plan.Dispatch = PoolBackground
	case config.ModeEngine:
		dispatch.percent, background.percent = 60, 40
		shares = []poolShare{dispatch, background}
		plan.API, plan.Analytics = PoolBackground, PoolBackground
	case config.ModeGateway:
		// The rows of its streams' tasks are dispatch work.
		dispatch.percent, background.percent = 70, 30
		shares = []poolShare{dispatch, background}
		plan.API, plan.Analytics = PoolBackground, PoolBackground
	}

	remaining := cfg.DBMaxConns
	var locks int32
	if cfg.Mode == config.ModeEngine || cfg.Mode == config.ModeAll {
		plan.Locks = PoolLocks
		locks = min(max(cfg.DBMaxConns/8, minLockConns), maxLockConns)
		remaining -= locks
		if cfg.DBLockMaxConns > 0 {
			locks = cfg.DBLockMaxConns
		}
	}

	for i, size := range splitConns(remaining, shares) {
		if shares[i].configured > 0 {
			size = shares[i].configured
		}
		plan.Pools = append(plan.Pools, PoolSpec{
			Class:    shares[i].class,
			MaxConns: size,
			MinConns: int32(min(int64(cfg.DBMinConns)*int64(size)/int64(cfg.DBMaxConns), int64(size))), //nolint:gosec // At most size, an int32.
		})
	}
	if plan.Locks != "" {
		// No minimum: a lock session is only needed while a pass runs.
		plan.Pools = append(plan.Pools, PoolSpec{Class: PoolLocks, MaxConns: locks})
	}
	return plan
}

// splitConns divides total in proportion to the shares. What rounding down
// leaves over goes one connection at a time to the first shares.
func splitConns(total int32, shares []poolShare) []int32 {
	var percents int32
	for _, share := range shares {
		percents += share.percent
	}
	sizes := make([]int32, len(shares))
	left := total
	for i, share := range shares {
		sizes[i] = int32(int64(total) * int64(share.percent) / int64(percents)) //nolint:gosec // A share of total, an int32.
		left -= sizes[i]
	}
	for i := range left {
		sizes[int(i)%len(sizes)]++
	}
	return sizes
}

// NewClassPoolConfig returns the configuration of one pool of a plan: that of
// NewPoolConfig with the pool's size, an application name that tells the pools
// apart in pg_stat_activity, and the platform scope for a class that spans
// projects.
//
// The dispatch pool plans without sequential scans, and without the joins that read a whole table
// or index to find the rows of a short list. Each of its statements names the runs it works on, and
// such a plan is the cheaper one only while the tables are a few pages long. Postgres keeps the
// plan of a prepared statement until the table is analyzed again, so a connection that planned on a
// nearly empty table went on reading all of it for every claim and completion while it grew.
//
// It also keeps every plan it makes. A statement or a trigger that takes arrays looks cheaper to
// Postgres when planned for the arrays of one call, so it was planned again on every call, which
// cost several times what running it did. No plan of the pool is better for knowing the ids.
//
// Behind a transaction pooler a session setting cannot be sent, and the pool has none of these.
func NewClassPoolConfig(cfg *config.Config, spec PoolSpec) (*pgxpool.Config, error) {
	sized := *cfg
	sized.DBMaxConns, sized.DBMinConns = spec.MaxConns, spec.MinConns
	if spec.Class.SpansProjects() {
		sized = platformSessions(&sized)
	}
	poolConfig, err := NewPoolConfig(&sized)
	if err != nil {
		return nil, fmt.Errorf("%s pool: %w", spec.Class, err)
	}
	params := poolConfig.ConnConfig.RuntimeParams
	if !sized.DBPgBouncerMode && params["application_name"] == "" {
		params["application_name"] = "strait-" + string(spec.Class)
	}
	if spec.Class.SpansProjects() && cfg.DatabasePlatformURL == "" {
		params[platformSetting] = "on"
	}
	if spec.Class == PoolDispatch && !sized.DBPgBouncerMode {
		for _, name := range []string{"enable_seqscan", "enable_hashjoin", "enable_mergejoin"} {
			params[name] = "off"
		}
		params["plan_cache_mode"] = "force_generic_plan"
	}
	return poolConfig, nil
}
