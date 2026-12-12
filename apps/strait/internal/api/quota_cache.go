package api

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	straitcache "strait/internal/cache"
	"strait/internal/store"
)

type quotaCache struct {
	inner    *straitcache.Tier[string, *store.ProjectQuota]
	loadFn   func(ctx context.Context, projectID string) (*store.ProjectQuota, error)
	disabled bool
	bus      *straitcache.Bus

	hits      metric.Int64Counter
	misses    metric.Int64Counter
	evictions metric.Int64Counter
	entriesUp metric.Int64UpDownCounter
}

const quotaCacheNamespace = "quota"

func newQuotaCache(
	ttl time.Duration,
	loadFn func(ctx context.Context, projectID string) (*store.ProjectQuota, error),
	deps ...apiCacheDeps,
) *quotaCache {
	var dep apiCacheDeps
	if len(deps) > 0 {
		dep = deps[0]
	}
	meter := otel.Meter("strait")
	hits, _ := meter.Int64Counter("strait_quota_cache_hits_total")
	misses, _ := meter.Int64Counter("strait_quota_cache_misses_total")
	evictions, _ := meter.Int64Counter("strait_quota_cache_evictions_total")
	entriesUp, _ := meter.Int64UpDownCounter("strait_quota_cache_entries")

	var l2 straitcache.L2[string, *store.ProjectQuota]
	if dep.Redis != nil {
		l2 = straitcache.NewRedisL2[string, *store.ProjectQuota](straitcache.RedisL2Config[string, *store.ProjectQuota]{
			Client:    dep.Redis,
			Namespace: quotaCacheNamespace,
		})
	}
	c := &quotaCache{
		loadFn:    loadFn,
		disabled:  ttl <= 0,
		bus:       dep.Bus,
		hits:      hits,
		misses:    misses,
		evictions: evictions,
		entriesUp: entriesUp,
	}
	if !c.disabled {
		c.startTier(ttl, l2, dep.Registry)
	}
	return c
}

func (c *quotaCache) Stop() {
	if !c.cacheEnabled() {
		return
	}
	c.inner.Stop()
}

//nolint:contextcheck // the context only labels a counter.
func (c *quotaCache) Get(ctx context.Context, projectID string) (*store.ProjectQuota, error) {
	if c == nil {
		return nil, nil //nolint:nilnil // No cache means no quota to apply.
	}
	if !c.cacheEnabled() {
		c.misses.Add(cacheMetricsContext, 1)
		return c.loadFn(ctx, projectID)
	}
	if _, ok := c.inner.GetIfPresent(projectID); ok {
		c.hits.Add(cacheMetricsContext, 1)
		return c.inner.Get(ctx, projectID, nil)
	}
	c.misses.Add(cacheMetricsContext, 1)
	// A read made for this project in the request's first round trip answers it,
	// when the tier agrees it is current. A read made for any other project is
	// never looked at.
	quota, err := readThrough(ctx, c.inner, projectID, versionedBy(c.loadFn, loadedQuotaVersion), quotaPrefetchFrom(ctx, projectID))
	if err != nil {
		return nil, err
	}
	c.entriesUp.Add(cacheMetricsContext, 1)
	return quota, nil
}

// GetAlone is Get for a caller that holds a database connection: on a miss it reads
// for itself, on ctx. It never waits for the read another caller started, which may
// be waiting for a connection that this caller and others like it hold.
//
//nolint:contextcheck // the context only labels a counter.
func (c *quotaCache) GetAlone(ctx context.Context, projectID string) (*store.ProjectQuota, error) {
	if c == nil {
		return nil, nil //nolint:nilnil // No cache means no quota to apply.
	}
	if c.cacheEnabled() {
		if quota, ok := c.inner.GetIfPresent(projectID); ok && quota != nil {
			c.hits.Add(cacheMetricsContext, 1)
			return quota, nil
		}
	}
	c.misses.Add(cacheMetricsContext, 1)
	return c.loadFn(ctx, projectID)
}

// QueueGet adds the shared-cache read of a project's quota to pipe. It returns nil
// when the cache cannot be read in a pipeline.
func (c *quotaCache) QueueGet(ctx context.Context, pipe redis.Pipeliner, projectID string) *straitcache.Prefetch[string, *store.ProjectQuota] {
	if !c.cacheEnabled() {
		return nil
	}
	return c.inner.QueueGet(ctx, pipe, projectID)
}

type quotaPrefetchKey struct{}

type quotaPrefetch struct {
	projectID string
	read      *straitcache.Prefetch[string, *store.ProjectQuota]
}

// withQuotaPrefetch carries a quota read made for projectID to the handlers of
// the request. Get takes it only for that project.
func withQuotaPrefetch(ctx context.Context, projectID string, read *straitcache.Prefetch[string, *store.ProjectQuota]) context.Context {
	if read == nil {
		return ctx
	}
	return context.WithValue(ctx, quotaPrefetchKey{}, quotaPrefetch{projectID: projectID, read: read})
}

func quotaPrefetchFrom(ctx context.Context, projectID string) *straitcache.Prefetch[string, *store.ProjectQuota] {
	if carried, ok := ctx.Value(quotaPrefetchKey{}).(quotaPrefetch); ok && carried.projectID == projectID {
		return carried.read
	}
	return nil
}

func (c *quotaCache) Invalidate(projectID string) {
	c.InvalidateContext(cacheMetricsContext, projectID)
}

func (c *quotaCache) InvalidateContext(ctx context.Context, projectID string) {
	c.InvalidateWithVersionContext(ctx, projectID, time.Now().UnixNano())
}

func (c *quotaCache) InvalidateWithVersion(projectID string, version int64) {
	c.InvalidateWithVersionContext(cacheMetricsContext, projectID, version)
}

//nolint:contextcheck // a caller without a context still invalidates.
func (c *quotaCache) InvalidateWithVersionContext(ctx context.Context, projectID string, version int64) {
	if !c.cacheEnabled() {
		return
	}
	if ctx == nil {
		ctx = cacheMetricsContext
	}
	_ = c.inner.StrongInvalidate(
		ctx,
		strongCachePolicy(quotaCacheNamespace),
		projectID,
		projectID,
		cacheVersionBarrier(version),
		c.bus,
	)
}

func (c *quotaCache) cacheEnabled() bool {
	return c != nil && !c.disabled && c.inner != nil
}

// loadedQuotaVersion is the version of what a load found: a project with no
// quota has none.
func loadedQuotaVersion(quota *store.ProjectQuota) int64 {
	if quota == nil {
		return 0
	}
	return projectQuotaCacheVersion(quota)
}

func projectQuotaCacheVersion(quota *store.ProjectQuota) int64 {
	if quota == nil || quota.CacheVersion <= 0 {
		return 1
	}
	return quota.CacheVersion
}

// startTier builds the cache tier and takes other nodes' invalidations.
func (c *quotaCache) startTier(ttl time.Duration, l2 straitcache.L2[string, *store.ProjectQuota], registry *straitcache.Registry) {
	c.inner = straitcache.NewTier[string, *store.ProjectQuota](straitcache.TierConfig[string, *store.ProjectQuota]{
		Name:           quotaCacheNamespace,
		L2:             l2,
		Consistency:    straitcache.Strong,
		MaximumSize:    10_000,
		TTL:            ttl,
		TTLJitter:      0.1,
		DisableL1:      l2 != nil,
		DisableL2:      l2 == nil,
		EnableNegative: true,
		Clone: func(quota *store.ProjectQuota) *store.ProjectQuota {
			if quota == nil {
				return nil
			}
			clone := *quota
			return &clone
		},
		OnDelete: func(string) {
			c.evictions.Add(cacheMetricsContext, 1)
			c.entriesUp.Add(cacheMetricsContext, -1)
		},
	})
	if registry != nil {
		registry.Register(quotaCacheNamespace, straitcache.UpdatingStringTierHandler[*store.ProjectQuota]{Tier: c.inner})
	}
}
