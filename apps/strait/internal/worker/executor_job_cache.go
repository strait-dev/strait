package worker

import (
	"context"
	"time"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
)

type executorJobCache interface {
	Get(ctx context.Context, jobID string) (*domain.Job, error)
	Load(ctx context.Context, jobID string, load straitcache.LoadFunc[string, *domain.Job]) (*domain.Job, error)
	Set(ctx context.Context, jobID string, job *domain.Job) error
	Delete(ctx context.Context, jobID string) error
}

type tierJobCache struct {
	tier *straitcache.Tier[string, *cachedJob]
	bus  *straitcache.Bus
}

const workerJobCacheNamespace = "worker_job"

// jobCacheLocalTTL is how long a process uses a job without asking Redis. A change of the job reaches it over the bus
// before that; this is the longest it can miss one whose message was lost. An old job for that long is harmless: a run names
// the version it runs, and the claim statement reads from the row whether the job is paused or disabled.
const jobCacheLocalTTL = time.Second

func newTierJobCache(ttl time.Duration, depsOpt ...workerCacheDeps) *tierJobCache {
	if ttl <= 0 {
		return nil
	}
	var deps workerCacheDeps
	if len(depsOpt) > 0 {
		deps = depsOpt[0]
	}
	var l2 straitcache.L2[string, *cachedJob]
	if deps.Redis != nil {
		l2 = straitcache.NewRedisL2[string, *cachedJob](straitcache.RedisL2Config[string, *cachedJob]{
			Client:    deps.Redis,
			Namespace: workerJobCacheNamespace,
		})
	}
	localTTL := ttl
	var sanitize func(*cachedJob) *cachedJob
	if l2 != nil {
		localTTL, sanitize = min(ttl, jobCacheLocalTTL), withoutPlaintextSecret
	}
	c := &tierJobCache{bus: deps.Bus}
	c.tier = straitcache.NewTier[string, *cachedJob](straitcache.TierConfig[string, *cachedJob]{
		Name:        workerJobCacheNamespace,
		L2:          l2,
		Consistency: straitcache.Strong,
		MaximumSize: 10_000,
		TTL:         ttl,
		L1TTL:       localTTL,
		TTLJitter:   0.1,
		DisableL2:   l2 == nil,
		Clone:       cloneCachedJob,
		Sanitize:    sanitize,
	})
	if deps.Registry != nil {
		deps.Registry.Register(workerJobCacheNamespace, straitcache.UpdatingStringTierHandler[*cachedJob]{Tier: c.tier})
	}
	return c
}

func (c *tierJobCache) Get(ctx context.Context, key string) (*domain.Job, error) {
	if c == nil || c.tier == nil {
		return nil, straitcache.ErrCacheMiss
	}
	entry, err := c.tier.Get(ctx, key, nil)
	if err != nil {
		return nil, err
	}
	job := entry.job()
	if job == nil {
		return nil, straitcache.ErrCacheMiss
	}
	return job, nil
}

func (c *tierJobCache) Load(
	ctx context.Context,
	key string,
	loader straitcache.LoadFunc[string, *domain.Job],
) (*domain.Job, error) {
	if c == nil || c.tier == nil {
		return loader(ctx, key)
	}
	var loaded *domain.Job
	versionedLoader := func(loadCtx context.Context, loadKey string) (straitcache.Versioned[*cachedJob], error) {
		job, err := loader(loadCtx, loadKey)
		if err != nil {
			return straitcache.Versioned[*cachedJob]{}, err
		}
		loaded = job
		return straitcache.Versioned[*cachedJob]{Value: newCachedJob(job), Version: jobCacheVersion(job)}, nil
	}
	got, err := c.tier.GetConsistentVersioned(ctx, key, 0, versionedLoader)
	if err != nil {
		return nil, err
	}
	if job := got.Value.job(); job != nil {
		return job, nil
	}
	// The cached entry has no usable signing secret (a legacy plaintext row). It is the one this call loaded, or one that
	// was kept without it.
	if loaded != nil {
		return cloneJob(loaded), nil
	}
	return loader(ctx, key)
}

func (c *tierJobCache) Set(ctx context.Context, key string, job *domain.Job) error {
	if c == nil || c.tier == nil {
		return nil
	}
	_, err := c.tier.StrongWriteThrough(
		ctx,
		workerCachePolicy(workerJobCacheNamespace),
		key,
		key,
		newCachedJob(job),
		jobCacheVersion(job),
		c.bus,
	)
	return err
}

func (c *tierJobCache) Delete(ctx context.Context, key string) error {
	if c == nil || c.tier == nil {
		return nil
	}
	return c.tier.StrongInvalidate(
		ctx,
		workerCachePolicy(workerJobCacheNamespace),
		key,
		key,
		workerCacheBarrier(time.Now().UnixNano()),
		c.bus,
	)
}
