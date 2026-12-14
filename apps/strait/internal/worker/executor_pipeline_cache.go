package worker

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
)

// maxCachedPipelineSteps bounds the cache by the steps it holds.
const maxCachedPipelineSteps = 100_000

type pipelineStepsVersionKey struct {
	PipelineID string
	Version    int
}

type pipelineRunVersion struct {
	PipelineID string
	Version    int
}

const (
	workerPipelineRunVersionCacheNamespace = "worker_pipeline_run_version"
	workerPipelineStepsCacheNamespace      = "worker_pipeline_steps_version"
)

type tierPipelineRunVersionCache struct {
	tier *straitcache.Tier[string, pipelineRunVersion]
}

func newTierPipelineRunVersionCache(ttl time.Duration, depsOpt ...workerCacheDeps) *tierPipelineRunVersionCache {
	if ttl <= 0 {
		return nil
	}
	var deps workerCacheDeps
	if len(depsOpt) > 0 {
		deps = depsOpt[0]
	}
	var l2 straitcache.L2[string, pipelineRunVersion]
	if deps.Redis != nil {
		l2 = straitcache.NewRedisL2[string, pipelineRunVersion](straitcache.RedisL2Config[string, pipelineRunVersion]{
			Client:    deps.Redis,
			Namespace: workerPipelineRunVersionCacheNamespace,
		})
	}
	tier := straitcache.NewTier[string, pipelineRunVersion](straitcache.TierConfig[string, pipelineRunVersion]{
		Name:        workerPipelineRunVersionCacheNamespace,
		L2:          l2,
		Consistency: straitcache.Immutable,
		MaximumSize: 100_000,
		TTL:         ttl,
		TTLJitter:   0.1,
		DisableL2:   l2 == nil,
	})
	return &tierPipelineRunVersionCache{tier: tier}
}

func (c *tierPipelineRunVersionCache) Load(
	ctx context.Context,
	key string,
	loader straitcache.LoadFunc[string, pipelineRunVersion],
) (pipelineRunVersion, error) {
	if c == nil || c.tier == nil {
		return loader(ctx, key)
	}
	return c.tier.Get(ctx, key, loader)
}

type tierPipelineStepsVersionCache struct {
	tier *straitcache.Tier[pipelineStepsVersionKey, []domain.PipelineStep]
}

func newTierPipelineStepsVersionCache(ttl time.Duration, depsOpt ...workerCacheDeps) *tierPipelineStepsVersionCache {
	if ttl <= 0 {
		return nil
	}
	var deps workerCacheDeps
	if len(depsOpt) > 0 {
		deps = depsOpt[0]
	}
	l2 := newWorkerPipelineStepsL2(deps.Redis)
	tierConfig := workerPipelineStepsTierConfig(ttl, l2)
	tier := straitcache.NewTier[pipelineStepsVersionKey, []domain.PipelineStep](tierConfig)
	return &tierPipelineStepsVersionCache{tier: tier}
}

func workerPipelineStepsTierConfig(
	ttl time.Duration,
	l2 straitcache.L2[pipelineStepsVersionKey, []domain.PipelineStep],
) straitcache.TierConfig[pipelineStepsVersionKey, []domain.PipelineStep] {
	disableL2 := l2 == nil
	return straitcache.TierConfig[pipelineStepsVersionKey, []domain.PipelineStep]{
		Name:          workerPipelineStepsCacheNamespace,
		L2:            l2,
		Consistency:   straitcache.Immutable,
		MaximumWeight: maxCachedPipelineSteps,
		Weigher: func(_ pipelineStepsVersionKey, steps []domain.PipelineStep) uint32 {
			if len(steps) == 0 {
				return 1
			}
			if len(steps) > maxCachedPipelineSteps {
				return maxCachedPipelineSteps
			}
			return uint32(len(steps)) // #nosec G115 -- bounded above before conversion.
		},
		TTL:       ttl,
		TTLJitter: 0.1,
		DisableL2: disableL2,
		Clone:     domain.ClonePipelineSteps,
	}
}

func newWorkerPipelineStepsL2(client redis.Cmdable) straitcache.L2[pipelineStepsVersionKey, []domain.PipelineStep] {
	if client == nil {
		return nil
	}
	return straitcache.NewRedisL2[pipelineStepsVersionKey, []domain.PipelineStep](
		straitcache.RedisL2Config[pipelineStepsVersionKey, []domain.PipelineStep]{
			Client:    client,
			Namespace: workerPipelineStepsCacheNamespace,
			Key:       workerPipelineStepsKeyString,
		},
	)
}

func workerPipelineStepsKeyString(key pipelineStepsVersionKey) string {
	const maxIntDigits = 20
	const sepLen = 1
	size := len(key.PipelineID) + sepLen + maxIntDigits
	if size <= stackKeyBytes {
		var buf [stackKeyBytes]byte
		out := append(buf[:0], key.PipelineID...)
		out = append(out, 0)
		out = strconv.AppendInt(out, int64(key.Version), 10)
		return string(out)
	}
	out := make([]byte, 0, size)
	out = append(out, key.PipelineID...)
	out = append(out, 0)
	out = strconv.AppendInt(out, int64(key.Version), 10)
	return string(out)
}

func (c *tierPipelineStepsVersionCache) Load(
	ctx context.Context,
	key pipelineStepsVersionKey,
	loader straitcache.LoadFunc[pipelineStepsVersionKey, []domain.PipelineStep],
) ([]domain.PipelineStep, error) {
	if c == nil || c.tier == nil {
		return loader(ctx, key)
	}
	return c.tier.Get(ctx, key, loader)
}
