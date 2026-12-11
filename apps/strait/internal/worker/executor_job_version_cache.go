package worker

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
)

type jobVersionKey struct {
	JobID   string
	Version int
}

type executorVersionedJobCache interface {
	Load(ctx context.Context, key jobVersionKey, load straitcache.LoadFunc[jobVersionKey, *domain.Job]) (*domain.Job, error)
}

const workerJobVersionCacheNamespace = "worker_job_version"

type tierVersionedJobCache struct {
	tier *straitcache.Tier[jobVersionKey, *cachedJob]
}

func newTierVersionedJobCache(ttl time.Duration, depsOpt ...workerCacheDeps) *tierVersionedJobCache {
	if ttl <= 0 {
		return nil
	}
	var deps workerCacheDeps
	if len(depsOpt) > 0 {
		deps = depsOpt[0]
	}
	l2 := newWorkerJobVersionL2(deps.Redis)
	tier := straitcache.NewTier[jobVersionKey, *cachedJob](straitcache.TierConfig[jobVersionKey, *cachedJob]{
		Name:        workerJobVersionCacheNamespace,
		L2:          l2,
		Consistency: straitcache.Immutable,
		MaximumSize: 10_000,
		TTL:         ttl,
		TTLJitter:   0.1,
		DisableL2:   l2 == nil,
		Clone:       cloneCachedJob,
	})
	return &tierVersionedJobCache{tier: tier}
}

func newWorkerJobVersionL2(client redis.Cmdable) straitcache.L2[jobVersionKey, *cachedJob] {
	if client == nil {
		return nil
	}
	return straitcache.NewRedisL2[jobVersionKey, *cachedJob](
		straitcache.RedisL2Config[jobVersionKey, *cachedJob]{
			Client:    client,
			Namespace: workerJobVersionCacheNamespace,
			Key:       workerJobVersionKeyString,
		},
	)
}

// stackKeyBytes is the longest cache key built without allocating a buffer.
const stackKeyBytes = 64

func workerJobVersionKeyString(key jobVersionKey) string {
	const maxIntDigits = 20
	const sepLen = 1
	size := len(key.JobID) + sepLen + maxIntDigits
	if size <= stackKeyBytes {
		var buf [stackKeyBytes]byte
		out := append(buf[:0], key.JobID...)
		out = append(out, 0)
		out = strconv.AppendInt(out, int64(key.Version), 10)
		return string(out)
	}
	out := make([]byte, 0, size)
	out = append(out, key.JobID...)
	out = append(out, 0)
	out = strconv.AppendInt(out, int64(key.Version), 10)
	return string(out)
}

func (c *tierVersionedJobCache) Load(
	ctx context.Context,
	key jobVersionKey,
	loader straitcache.LoadFunc[jobVersionKey, *domain.Job],
) (*domain.Job, error) {
	if c == nil || c.tier == nil {
		return loader(ctx, key)
	}
	wrapped := func(loadCtx context.Context, loadKey jobVersionKey) (*cachedJob, error) {
		job, err := loader(loadCtx, loadKey)
		if err != nil {
			return nil, err
		}
		return newCachedJob(job), nil
	}
	got, err := c.tier.Get(ctx, key, wrapped)
	if err != nil {
		return nil, err
	}
	if job := got.job(); job != nil {
		return job, nil
	}
	// The cached entry has no usable signing secret (a legacy plaintext row).
	return loader(ctx, key)
}
