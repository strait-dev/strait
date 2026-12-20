package rest

import (
	"context"
	"strconv"
	"strings"
	"time"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
)

type jobDepsCacheKey struct {
	JobID  string
	Limit  int
	Cursor string
}

type jobDependencyCache struct {
	tier *straitcache.Tier[jobDepsCacheKey, []domain.JobDependency]
	bus  *straitcache.Bus
}

const jobDependencyCacheNamespace = "api_job_dependencies"

// triggerDependencyLimit is how many dependencies of a job a trigger reads.
const triggerDependencyLimit = 1000

var jobDependencyCachedPageLimits = [...]int{defaultPageLimit + 1, triggerDependencyLimit}

func newJobDependencyCache(ttl time.Duration, deps ...apiCacheDeps) *jobDependencyCache {
	if ttl <= 0 {
		return nil
	}
	var dep apiCacheDeps
	if len(deps) > 0 {
		dep = deps[0]
	}
	l2 := newJobDependencyCacheL2(dep)
	c := &jobDependencyCache{bus: dep.Bus}
	c.tier = straitcache.NewTier[jobDepsCacheKey, []domain.JobDependency](jobDependencyTierConfig(ttl, l2))
	if dep.Registry != nil {
		dep.Registry.Register(jobDependencyCacheNamespace, straitcache.TierHandler[jobDepsCacheKey, []domain.JobDependency]{
			Tier:  c.tier,
			Parse: parseJobDepsCacheKey,
		})
	}
	return c
}

func (c *jobDependencyCache) Stop() {
	if c == nil || c.tier == nil {
		return
	}
	c.tier.Stop()
}

func newJobDependencyCacheL2(dep apiCacheDeps) straitcache.L2[jobDepsCacheKey, []domain.JobDependency] {
	if dep.Redis == nil {
		return nil
	}
	return straitcache.NewRedisL2[jobDepsCacheKey, []domain.JobDependency](
		straitcache.RedisL2Config[jobDepsCacheKey, []domain.JobDependency]{
			Client:    dep.Redis,
			Namespace: jobDependencyCacheNamespace,
			Key:       jobDepsCacheKeyString,
		},
	)
}

// jobDepsCacheMaxWeight is the most dependencies the cache holds in total.
const jobDepsCacheMaxWeight = 100_000

func jobDependencyTierConfig(
	ttl time.Duration,
	l2 straitcache.L2[jobDepsCacheKey, []domain.JobDependency],
) straitcache.TierConfig[jobDepsCacheKey, []domain.JobDependency] {
	return straitcache.TierConfig[jobDepsCacheKey, []domain.JobDependency]{
		Name:          jobDependencyCacheNamespace,
		L2:            l2,
		Consistency:   straitcache.Strong,
		MaximumWeight: jobDepsCacheMaxWeight,
		Weigher: func(_ jobDepsCacheKey, deps []domain.JobDependency) uint32 {
			if len(deps) == 0 {
				return 1
			}
			if len(deps) > jobDepsCacheMaxWeight {
				return jobDepsCacheMaxWeight
			}
			return uint32(len(deps)) // #nosec G115 -- bounded above before conversion.
		},
		TTL:       ttl,
		TTLJitter: 0.1,
		DisableL1: l2 != nil,
		DisableL2: l2 == nil,
		Clone: func(deps []domain.JobDependency) []domain.JobDependency {
			return append([]domain.JobDependency(nil), deps...)
		},
	}
}

func (c *jobDependencyCache) List(
	ctx context.Context,
	key jobDepsCacheKey,
	loader func(context.Context, jobDepsCacheKey) (straitcache.Versioned[[]domain.JobDependency], error),
) ([]domain.JobDependency, error) {
	if !c.cacheEnabled() {
		loaded, err := loader(ctx, key)
		return loaded.Value, err
	}
	return readThrough(ctx, c.tier, key, loader, prefetched[jobDepsCacheKey, []domain.JobDependency](ctx))
}

func (c *jobDependencyCache) InvalidateJob(ctx context.Context, jobID string) {
	c.InvalidateJobWithVersion(ctx, jobID, time.Now().UnixNano())
}

func (c *jobDependencyCache) InvalidateJobWithVersion(ctx context.Context, jobID string, version int64) {
	if !c.cacheEnabled() || jobID == "" {
		return
	}
	for _, limit := range jobDependencyCachedPageLimits {
		key := jobDepsCacheKey{JobID: jobID, Limit: limit}
		_ = c.tier.StrongInvalidate(
			ctx,
			strongCachePolicy(jobDependencyCacheNamespace),
			key,
			jobDepsCacheKeyString(key),
			cacheVersionBarrier(version),
			c.bus,
		)
	}
}

// RefreshJob replaces the cached dependencies of a job with what loader reads now. A caller
// in a transaction reads its own change, which the cache gets when that transaction commits
// and never when it rolls back.
func (c *jobDependencyCache) RefreshJob(
	ctx context.Context,
	jobID string,
	loader func(context.Context, jobDepsCacheKey) (straitcache.Versioned[[]domain.JobDependency], error),
) {
	if !c.cacheEnabled() || jobID == "" {
		return
	}
	for _, limit := range jobDependencyCachedPageLimits {
		key := jobDepsCacheKey{JobID: jobID, Limit: limit}
		loaded, err := loader(ctx, key)
		if err != nil {
			c.InvalidateJob(ctx, jobID)
			return
		}
		version := loaded.Version
		if version <= 0 {
			version = time.Now().UnixNano()
		}
		straitcache.KeepLoaded(ctx, func(ctx context.Context) {
			_, _ = c.tier.StrongWriteThrough(
				ctx,
				strongCachePolicy(jobDependencyCacheNamespace),
				key,
				jobDepsCacheKeyString(key),
				loaded.Value,
				version,
				c.bus,
			)
		})
	}
}

func (c *jobDependencyCache) cacheEnabled() bool {
	return c != nil && c.tier != nil
}

// triggerDependenciesKey is the entry a trigger of the job reads.
func triggerDependenciesKey(jobID string) jobDepsCacheKey {
	return jobDepsCacheKey{JobID: jobID, Limit: triggerDependencyLimit}
}

func jobDependencyCacheableLimit(limit int) bool {
	for _, cached := range jobDependencyCachedPageLimits {
		if limit == cached {
			return true
		}
	}
	return false
}

func jobDepsCacheKeyString(key jobDepsCacheKey) string {
	const maxIntDigits = 20
	const sepCount = 2
	// stackKeyBytes covers the usual key without an allocation of its own.
	const stackKeyBytes = 96
	size := len(key.JobID) + sepCount + maxIntDigits + len(key.Cursor)
	if size <= stackKeyBytes {
		var buf [stackKeyBytes]byte
		out := append(buf[:0], key.JobID...)
		out = append(out, 0)
		out = strconv.AppendInt(out, int64(key.Limit), 10)
		out = append(out, 0)
		out = append(out, key.Cursor...)
		return string(out)
	}
	out := make([]byte, 0, size)
	out = append(out, key.JobID...)
	out = append(out, 0)
	out = strconv.AppendInt(out, int64(key.Limit), 10)
	out = append(out, 0)
	out = append(out, key.Cursor...)
	return string(out)
}

func parseJobDepsCacheKey(raw string) (jobDepsCacheKey, bool) {
	jobID, rest, ok := strings.Cut(raw, "\x00")
	if !ok {
		return jobDepsCacheKey{}, false
	}
	limitRaw, cursor, ok := strings.Cut(rest, "\x00")
	if !ok || strings.Contains(cursor, "\x00") {
		return jobDepsCacheKey{}, false
	}
	limit, err := strconv.Atoi(limitRaw)
	if err != nil {
		return jobDepsCacheKey{}, false
	}
	return jobDepsCacheKey{JobID: jobID, Limit: limit, Cursor: cursor}, true
}

func jobDependenciesCacheVersion(deps []domain.JobDependency) int64 {
	var version int64
	for _, dep := range deps {
		if dep.CacheVersion > version {
			version = dep.CacheVersion
		}
	}
	return version
}
