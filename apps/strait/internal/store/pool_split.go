package store

import (
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/config"
)

// PoolClass names the path a connection pool serves. Each path has a pool of its
// own so that one that holds every connection cannot stall the others.
type PoolClass string

const (
	// PoolShared serves every path when there are too few connections to split.
	PoolShared PoolClass = "shared"
	// PoolAPI serves HTTP requests other than the ones PoolTrigger serves.
	PoolAPI PoolClass = "api"
	// PoolTrigger serves the requests that create runs: single, bulk and pipeline
	// triggers and event sends.
	PoolTrigger PoolClass = "trigger"
	// PoolDispatch serves claims, heartbeats and completions.
	PoolDispatch PoolClass = "dispatch"
	// PoolTimer serves what is due at a time: the timer leader, the release of
	// scheduled runs and the fires of schedules.
	PoolTimer PoolClass = "timer"
	// PoolBackground serves the other loops of the scheduler, the outbox relay and
	// the delivery workers.
	PoolBackground PoolClass = "background"
	// PoolAnalytics serves analytics reads.
	PoolAnalytics PoolClass = "analytics"
	// PoolLocks holds the sessions of the scheduler's leader locks. A pass keeps
	// its lock session while it takes background or timer connections, so they
	// cannot come out of one pool: see specs/lock-sessions.
	PoolLocks PoolClass = "locks"
)

// SpansProjects reports whether a pool of the class connects with the platform
// scope: the executor's path, the timers' and the background one. A shared pool
// serves API requests too, so it does not.
func (c PoolClass) SpansProjects() bool {
	return c == PoolDispatch || c == PoolTimer || c == PoolBackground
}

// Bounds of the lock session pool. A loop that finds it full waits for another
// loop's pass to end.
const (
	minLockConns int32 = 4
	maxLockConns int32 = 8
	// minSharedLockConns is the least a budget too small to split gives to lock sessions: the
	// loops that always hold one, and one for the passes of the others. The shared pool keeps
	// at least as many; a budget too small for that has no lock pool.
	minSharedLockConns = config.DBResidentLockSessions + 1
)

// PoolSpec is one pool a process opens.
type PoolSpec struct {
	Class    PoolClass
	MaxConns int32
	MinConns int32
}

// PoolPlan is the pools a process opens and which of them serves each path. A
// path the process has no pool for is served by the background pool.
type PoolPlan struct {
	Pools      []PoolSpec
	API        PoolClass
	Trigger    PoolClass
	Dispatch   PoolClass
	Timer      PoolClass
	Background PoolClass
	Analytics  PoolClass
	// Locks is empty when leader locks are taken on the background pool's own
	// connections: a process with no scheduler, or one with fewer than
	// 2*minSharedLockConns connections.
	Locks PoolClass
}

// Size returns the connections of the plan's pool of class, zero when it has none.
func (p PoolPlan) Size(class PoolClass) int32 {
	for _, spec := range p.Pools {
		if spec.Class == class {
			return spec.MaxConns
		}
	}
	return 0
}

type poolShare struct {
	class   PoolClass
	percent int32
}

// modePools is what one mode opens: a share of the budget for each path it runs,
// after the lock sessions took theirs.
type modePools struct {
	shares []poolShare
	// locks says the mode runs the scheduler, whose leader locks need sessions.
	locks bool
}

// poolsOfMode is the one place that turns a mode into pools.
func poolsOfMode(mode string) modePools {
	switch mode {
	case config.ModeAPI:
		return apiPools()
	case config.ModeEngine:
		return enginePools()
	case config.ModeGateway:
		return gatewayPools()
	default:
		return allPools()
	}
}

// allPools is for a process that runs every path. A run costs one trigger and several calls of
// its SDK, which the API pool serves, and a few ms to the database hold each connection longer. Of
// 50 connections with 3 ms, an API pool of 5 refused a third of the heartbeats at 300 runs a second
// and one of 12 none, while a trigger pool below 11 refused many times more triggers. Taking
// dispatch below 10 for either cost more.
func allPools() modePools {
	return modePools{locks: true, shares: []poolShare{
		{class: PoolTrigger, percent: 25},
		{class: PoolAPI, percent: 28},
		{class: PoolDispatch, percent: 22},
		{class: PoolTimer, percent: 11},
		{class: PoolBackground, percent: 7},
		{class: PoolAnalytics, percent: 7},
	}}
}

// apiPools is for a process that serves requests, executes nothing and runs no
// scheduler. Its background pool serves the statements of requests that span
// projects, the wakes of committed runs and the samplers. Triggers and the SDK calls of
// the runs they start need about as many connections each, see allPools.
func apiPools() modePools {
	return modePools{shares: []poolShare{
		{class: PoolTrigger, percent: 40},
		{class: PoolAPI, percent: 38},
		{class: PoolBackground, percent: 14},
		{class: PoolAnalytics, percent: 8},
	}}
}

// enginePools is for a process that claims and runs, with the scheduler, and
// serves no request.
func enginePools() modePools {
	return modePools{locks: true, shares: []poolShare{
		{class: PoolDispatch, percent: 62},
		{class: PoolTimer, percent: 19},
		{class: PoolBackground, percent: 19},
	}}
}

// gatewayPools is for a process that holds the streams of workers. Passing the runs of
// engines to them and storing the answers is dispatch work, and worker liveness is
// background work. It runs no scheduler, so it opens no lock sessions.
func gatewayPools() modePools {
	return modePools{shares: []poolShare{
		{class: PoolDispatch, percent: 70},
		{class: PoolBackground, percent: 30},
	}}
}

// PlanPools splits DB_MAX_CONNS between the paths the mode of cfg runs.
func PlanPools(cfg *config.Config) PoolPlan {
	mode := poolsOfMode(cfg.Mode)
	if cfg.DBMaxConns < config.DBMinConnsForPoolSplit {
		return sharedPlan(cfg, mode.locks)
	}

	plan := PoolPlan{
		API: mode.serves(PoolAPI), Trigger: mode.serves(PoolTrigger), Dispatch: mode.serves(PoolDispatch),
		Timer: mode.serves(PoolTimer), Background: PoolBackground, Analytics: mode.serves(PoolAnalytics),
	}

	remaining := cfg.DBMaxConns
	var locks int32
	if mode.locks {
		plan.Locks = PoolLocks
		locks = min(max(cfg.DBMaxConns/8, minLockConns), maxLockConns)
		remaining -= locks
		if cfg.DBLockMaxConns > 0 {
			locks = cfg.DBLockMaxConns
		}
	}

	for i, size := range splitConns(remaining, mode.shares) {
		class := mode.shares[i].class
		if configured := configuredConns(cfg, class); configured > 0 {
			size = configured
		}
		plan.Pools = append(plan.Pools, PoolSpec{
			Class:    class,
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

// sharedPlan is one pool for every path. The lock sessions of a scheduler still come out of a
// pool of their own: enough passes that start together would hold every connection of the
// shared one, each waiting for a second (LockSessionsBroken.cfg in specs/lock-sessions).
func sharedPlan(cfg *config.Config, scheduler bool) PoolPlan {
	plan := PoolPlan{
		API: PoolShared, Trigger: PoolShared, Dispatch: PoolShared, Timer: PoolShared,
		Background: PoolShared, Analytics: PoolShared,
	}
	shared := cfg.DBMaxConns
	var locks int32
	if scheduler && shared >= 2*minSharedLockConns {
		locks = min(max(shared/3, minSharedLockConns), minLockConns)
		shared -= locks
	}
	plan.Pools = append(plan.Pools, PoolSpec{Class: PoolShared, MaxConns: shared, MinConns: min(cfg.DBMinConns, shared)})
	if locks > 0 {
		plan.Locks = PoolLocks
		plan.Pools = append(plan.Pools, PoolSpec{Class: PoolLocks, MaxConns: locks})
	}
	return plan
}

// serves returns the pool that serves class in the mode.
func (m modePools) serves(class PoolClass) PoolClass {
	for _, share := range m.shares {
		if share.class == class {
			return class
		}
	}
	return PoolBackground
}

// configuredConns is the size the operator set for the pool of class, zero when it
// takes its share.
func configuredConns(cfg *config.Config, class PoolClass) int32 {
	switch class { // The shared pool is the whole budget, and the lock sessions are sized apart.
	case PoolAPI:
		return cfg.DBAPIMaxConns
	case PoolTrigger:
		return cfg.DBTriggerMaxConns
	case PoolDispatch:
		return cfg.DBDispatchMaxConns
	case PoolTimer:
		return cfg.DBTimerMaxConns
	case PoolBackground:
		return cfg.DBBackgroundMaxConns
	case PoolAnalytics:
		return cfg.DBAnalyticsMaxConns
	default:
		return 0
	}
}

// splitConns divides total in proportion to the shares. What rounding down leaves
// over goes to the shares that lost most by it, and a share too small for a
// connection takes one from the largest, so no path is left without.
func splitConns(total int32, shares []poolShare) []int32 {
	var percents int32
	for _, share := range shares {
		percents += share.percent
	}
	sizes, lost := make([]int32, len(shares)), make([]int32, len(shares))
	left := total
	for i, share := range shares {
		wanted := int64(total) * int64(share.percent)
		sizes[i] = int32(wanted / int64(percents)) //nolint:gosec // A share of total, an int32.
		lost[i] = int32(wanted % int64(percents))  //nolint:gosec // Less than percents, an int32.
		left -= sizes[i]
	}
	for range left {
		i := slices.Index(lost, slices.Max(lost))
		sizes[i]++
		lost[i] = -1
	}
	for i := range sizes {
		if sizes[i] == 0 {
			sizes[slices.Index(sizes, slices.Max(sizes))]--
			sizes[i]++
		}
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
