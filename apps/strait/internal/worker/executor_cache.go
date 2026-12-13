package worker

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	straitcache "strait/internal/cache"
	"strait/internal/store"
)

type workerCacheDeps struct {
	Redis    redis.Cmdable
	Bus      *straitcache.Bus
	Registry *straitcache.Registry
}

const workerJobHealthCacheNamespace = "worker_job_health"

const (
	// jobHealthJitter spreads when the entries of jobs read together expire and
	// refresh.
	jobHealthJitter = 0.2
	// jobHealthLoadTimeout bounds a health read, which outlives the dispatch that
	// started it.
	jobHealthLoadTimeout = 2 * time.Second
)

// tierJobHealthCache holds each job's health in process. A job dispatched all
// the time is reloaded ahead of expiry, off the dispatch path. There is no
// shared second level: a reload would read the old value back from it, and the
// read it saves is a few index rows.
type tierJobHealthCache struct {
	tier *straitcache.Tier[string, *store.JobHealthStats]
}

func newTierJobHealthCache(ttl time.Duration) *tierJobHealthCache {
	if ttl <= 0 {
		return nil
	}
	return &tierJobHealthCache{
		tier: straitcache.NewTier(straitcache.TierConfig[string, *store.JobHealthStats]{
			Name:         workerJobHealthCacheNamespace,
			Consistency:  straitcache.BoundedStaleness,
			MaximumSize:  20_000,
			TTL:          ttl,
			RefreshAfter: ttl / 2,
			TTLJitter:    jobHealthJitter,
			DisableL2:    true,
			Clone:        cloneJobHealthStats,
		}),
	}
}

func cloneJobHealthStats(v *store.JobHealthStats) *store.JobHealthStats {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func (c *tierJobHealthCache) Load(
	ctx context.Context,
	jobID string,
	loader straitcache.LoadFunc[string, *store.JobHealthStats],
) (*store.JobHealthStats, error) {
	if c == nil || c.tier == nil {
		return loader(ctx, jobID)
	}
	return c.tier.Get(ctx, jobID, loader)
}
