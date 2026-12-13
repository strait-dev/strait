package scheduler

import (
	"log/slog"

	"strait/internal/config"
	"strait/internal/store"
)

// clampCronFireWorkers returns how many fire workers the process may run for
// the configured count, and the most it allows.
//
// A fire worker holds one background pool connection for the whole of a fire
// transaction, and the reaper, the delayed poller, the debounce poller, the
// outbox flusher and the delivery workers draw on the same pool. Workers take at
// most half of it, so those loops always find a connection. A process with one
// shared pool (DB_MAX_CONNS below the split size) also serves requests and
// claims from it, so workers take at most a quarter.
func clampCronFireWorkers(cfg *config.Config, configured int) (workers, limit int) {
	plan := store.PlanPools(cfg)
	share := int32(2)
	if plan.Background == store.PoolShared {
		share = 4
	}
	var conns int32
	for _, spec := range plan.Pools {
		if spec.Class == plan.Background {
			conns = spec.MaxConns
		}
	}
	limit = int(max(conns/share, 1))
	return min(configured, limit), limit
}

// cronFireWorkers is CRON_FIRE_WORKERS clamped to the background pool. It logs
// when it lowers the setting, so an operator who asked for more can see why the
// leader runs fewer.
func cronFireWorkers(cfg *config.Config) int {
	workers, limit := clampCronFireWorkers(cfg, cfg.CronFireWorkers)
	if workers < cfg.CronFireWorkers {
		slog.Warn("CRON_FIRE_WORKERS is more than the background database pool can hold; using fewer",
			"configured", cfg.CronFireWorkers, "using", workers, "limit", limit,
			"db_max_conns", cfg.DBMaxConns, "raise", "DB_MAX_CONNS or DB_BACKGROUND_MAX_CONNS")
	}
	return workers
}
