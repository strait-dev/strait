package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"

	"strait/internal/api"
	"strait/internal/config"
	"strait/internal/queue"
	"strait/internal/telemetry"
	"strait/internal/usage"
)

// usageCountTTL is how long the Redis count cache keeps a project's meter total before
// Postgres is read again. Admission never reads the cache, so a stale entry only makes a
// pre-check or a usage header a moment behind.
const usageCountTTL = 30 * time.Second

// usageReconcileInterval is how often the cached counts of the projects named in
// USAGE_LIMITS are rebuilt from usage_daily.
const usageReconcileInterval = 5 * time.Minute

// usageRuntime holds the Usage service and the project ids the reconcile loop repairs.
type usageRuntime struct {
	svc      *usage.Service
	projects []string
}

// newUsageRuntime builds the Usage service from config. Limits and the enforcement mode
// come from USAGE_LIMITS and USAGE_ENFORCEMENT; config load already validated both, so a
// failure here is a wiring bug and stops start. rdb may be nil, in which case counts are
// read from Postgres on every call.
func newUsageRuntime(cfg *config.Config, db usage.DBTX, rdb redis.Cmdable) (*usageRuntime, error) {
	limits, err := cfg.UsageLimitsConfig()
	if err != nil {
		return nil, fmt.Errorf("usage limits: %w", err)
	}
	opts := usage.Options{
		Store:  usage.PGStore{},
		DB:     db,
		Limits: limits,
		Mode:   usage.Mode(cfg.UsageEnforcement),
	}
	if rdb != nil {
		opts.Counts = usage.NewCounts(usage.NewRedisCache(rdb), usageCountTTL)
	}
	svc, err := usage.New(opts)
	if err != nil {
		return nil, fmt.Errorf("usage service: %w", err)
	}
	return &usageRuntime{svc: svc, projects: limits.Projects()}, nil
}

// startUsageReconcile repairs the count cache for the projects that have their own limits
// until ctx ends. Projects that only use the instance default are repaired by the cache TTL.
func startUsageReconcile(g *serviceGroup, rt *usageRuntime) {
	if rt == nil || len(rt.projects) == 0 {
		return
	}
	goPlatform(g, "usage reconcile", usageWork, func(ctx context.Context) error {
		ticker := time.NewTicker(usageReconcileInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
				if err := rt.svc.Reconcile(ctx, rt.projects); err != nil {
					slog.Warn("usage reconcile failed", "error", err)
				}
			}
		}
	})
}

// startUsageLeases runs this node's usage leases until ctx ends, then gives them back.
func startUsageLeases(g *serviceGroup, rt *usageRuntime) {
	if rt == nil {
		return
	}
	goPlatform(g, "usage leases", usageWork, func(ctx context.Context) error {
		if err := rt.svc.RunLeases(ctx); err != nil {
			slog.Warn("usage leases were not all returned; they expire on their own", "error", err)
		}
		return nil
	})
}

// budgetReleaseInterval is how often held runs are checked for room.
const budgetReleaseInterval = 15 * time.Second

// startBudgetRelease queues runs that cost budgets hold once the budgets have room, until
// ctx ends. Several nodes may run it at once.
func startBudgetRelease(g *serviceGroup, budgets *usage.Budgets) {
	if budgets == nil {
		return
	}
	goPlatform(g, "budget release", usageWork, func(ctx context.Context) error {
		return everyInterval(ctx, budgetReleaseInterval, func() {
			released, err := budgets.ReleaseHeld(ctx)
			if err != nil && ctx.Err() == nil {
				slog.Warn("releasing budget holds failed", "error", err)
			}
			if released > 0 {
				slog.Info("released runs held by cost budgets", "runs", released)
			}
		})
	})
}

// startGatewayLimits keeps the limits of the projects this gateway serves current, until ctx
// ends.
func startGatewayLimits(g *serviceGroup, limits *usage.GatewayLimits) {
	goPlatform(g, "gateway limits", usageWork, func(ctx context.Context) error {
		return everyInterval(ctx, usage.GatewayLimitsRefreshInterval, func() {
			telemetry.RunRecovered("gateway limits refresh", func() { limits.Refresh(ctx) })
		})
	})
}

// runCostSweepInterval is how often finished runs whose cost was not recorded are looked for.
const runCostSweepInterval = 30 * time.Second

// startRunCostSweep records the cost of runs that finished while the process that moved them
// died before it wrote the cost, until ctx ends. Several nodes may run it at once.
func startRunCostSweep(g *serviceGroup, recorder *usage.RunCostRecorder) {
	if recorder == nil {
		return
	}
	g.Go("run cost sweep", func(ctx context.Context) error {
		return everyInterval(ctx, runCostSweepInterval, func() {
			recorded, err := recorder.SweepOwed(ctx)
			if err != nil && ctx.Err() == nil {
				slog.Warn("recording owed run costs failed", "recorded", recorded, "error", err)
			}
			if recorded > 0 {
				slog.Info("recorded the cost of runs that finished without it", "runs", recorded)
			}
		})
	})
}

// everyInterval calls tick once per interval until ctx ends.
func everyInterval(ctx context.Context, interval time.Duration, tick func()) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			tick()
		}
	}
}

// The helpers below return nil interfaces when usage is not wired, so the API sees a
// nil seam instead of a typed nil that would pass its nil check.

func usageProjectLimit(rt *usageRuntime) api.ProjectCreateLimit {
	if rt == nil {
		return nil
	}
	return usage.NewAPILimits(rt.svc)
}

func usagePriorityLimit(rt *usageRuntime) api.DispatchPriorityLimit {
	if rt == nil {
		return nil
	}
	return usage.NewAPILimits(rt.svc)
}

func usageReader(rt *usageRuntime) api.UsageReader {
	if rt == nil {
		return nil
	}
	return rt.svc
}

func usageRunAdmission(rt *usageRuntime) queue.RunAdmission {
	if rt == nil {
		return nil
	}
	return queue.UsageRunAdmission(rt.svc)
}

func usageRetentionLimit(rt *usageRuntime) api.RetentionLimit {
	if rt == nil {
		return nil
	}
	return rt.svc
}

func usageRunDaysLimit(rt *usageRuntime) func(projectID string) (int, bool) {
	if rt == nil {
		return nil
	}
	return func(projectID string) (int, bool) {
		return rt.svc.RetentionDays(projectID, usage.RetentionRuns)
	}
}

// usageEventStoreLimit returns the stored_events seam of the API, or nil without a usage runtime.
func usageEventStoreLimit(rt *usageRuntime) api.EventStoreLimit {
	if rt == nil {
		return nil
	}
	return rt.svc
}

func usageResourceLimit(rt *usageRuntime) api.ResourceLimit {
	if rt == nil {
		return nil
	}
	return rt.svc
}
