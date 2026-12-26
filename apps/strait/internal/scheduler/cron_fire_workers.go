package scheduler

import (
	"log/slog"

	"strait/internal/config"
	"strait/internal/store"
)

// timerPoolReserve is how many connections of the timer pool the fire workers leave:
// one for the release of scheduled runs and one for the timer leader.
const timerPoolReserve = 2

// clampCronFireWorkers returns how many fire workers the process may run for
// the configured count, and the most it allows.
//
// A fire worker holds one timer pool connection for the whole of a fire
// transaction. The poller that releases scheduled runs and the timer leader draw on
// the same pool, one connection each, and the workers leave them theirs. A process
// with one shared pool (DB_MAX_CONNS below the split size) also serves requests and
// claims from it, so workers take at most a quarter.
func clampCronFireWorkers(cfg *config.Config, configured int) (workers, limit int) {
	plan := store.PlanPools(cfg)
	conns := plan.Size(plan.Timer)
	if plan.Timer == store.PoolShared {
		limit = int(max(conns/4, 1)) //nolint:mnd // The quarter explained above.
	} else {
		limit = int(max(conns-timerPoolReserve, 1))
	}
	return min(configured, limit), limit
}

// cronFireWorkers is CRON_FIRE_WORKERS clamped to the timer pool. It logs when it
// lowers the setting, so an operator who asked for more can see why the leader runs
// fewer.
func cronFireWorkers(cfg *config.Config) int {
	workers, limit := clampCronFireWorkers(cfg, cfg.CronFireWorkers)
	if workers < cfg.CronFireWorkers {
		slog.Warn("CRON_FIRE_WORKERS is more than the timer database pool can hold; using fewer",
			"configured", cfg.CronFireWorkers, "using", workers, "limit", limit,
			"db_max_conns", cfg.DBMaxConns, "raise", "DB_MAX_CONNS or DB_TIMER_MAX_CONNS")
	}
	return workers
}
