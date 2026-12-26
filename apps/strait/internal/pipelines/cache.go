package pipelines

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
)

const (
	pipelineStepsVersionCacheNamespace = "worker_pipeline_steps_version"
	// maxCachedPipelineSteps is the cache capacity, counted in steps.
	maxCachedPipelineSteps = 100_000
)

type PipelineDefinitionCacheConfig struct {
	Redis      redis.Cmdable
	VersionTTL time.Duration
}

type pipelineStepsVersionKey struct {
	PipelineID string
	Version    int
}

// DefinitionCache holds the steps of pipeline versions. A version never changes, so the
// engines and callbacks of a process share one, whatever store each of them reads.
type DefinitionCache struct {
	tier *straitcache.Tier[pipelineStepsVersionKey, []domain.PipelineStep]
}

// NewDefinitionCache returns a cache, or nil, which caches nothing, when cfg keeps no
// version.
func NewDefinitionCache(cfg PipelineDefinitionCacheConfig) *DefinitionCache {
	if cfg.VersionTTL <= 0 {
		return nil
	}
	l2 := newPipelineStepsVersionL2(cfg.Redis)
	tierConfig := pipelineStepsVersionTierConfig(cfg.VersionTTL, l2)
	tier := straitcache.NewTier[pipelineStepsVersionKey, []domain.PipelineStep](tierConfig)
	return &DefinitionCache{tier: tier}
}

func pipelineStepsVersionTierConfig(
	ttl time.Duration,
	l2 straitcache.L2[pipelineStepsVersionKey, []domain.PipelineStep],
) straitcache.TierConfig[pipelineStepsVersionKey, []domain.PipelineStep] {
	disableL2 := l2 == nil
	return straitcache.TierConfig[pipelineStepsVersionKey, []domain.PipelineStep]{
		Name:          pipelineStepsVersionCacheNamespace,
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

func newPipelineStepsVersionL2(client redis.Cmdable) straitcache.L2[pipelineStepsVersionKey, []domain.PipelineStep] {
	if client == nil {
		return nil
	}
	return straitcache.NewRedisL2[pipelineStepsVersionKey, []domain.PipelineStep](
		straitcache.RedisL2Config[pipelineStepsVersionKey, []domain.PipelineStep]{
			Client:    client,
			Namespace: pipelineStepsVersionCacheNamespace,
			Key:       pipelineStepsVersionKeyString,
		},
	)
}

func pipelineStepsVersionKeyString(key pipelineStepsVersionKey) string {
	const maxIntDigits = 20
	const sepLen = 1
	size := len(key.PipelineID) + sepLen + maxIntDigits
	if size <= 64 {
		var buf [64]byte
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

func (c *DefinitionCache) load(
	ctx context.Context,
	key pipelineStepsVersionKey,
	loader straitcache.LoadFunc[pipelineStepsVersionKey, []domain.PipelineStep],
) ([]domain.PipelineStep, error) {
	if c == nil || c.tier == nil {
		return loader(ctx, key)
	}
	return c.tier.Get(ctx, key, loader)
}
