package workflow

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
)

const (
	workflowStepsVersionCacheNamespace = "worker_workflow_steps_version"
	// maxCachedWorkflowSteps is the cache capacity, counted in steps.
	maxCachedWorkflowSteps = 100_000
)

type WorkflowDefinitionCacheConfig struct {
	Redis      redis.Cmdable
	VersionTTL time.Duration
}

type workflowStepsVersionKey struct {
	WorkflowID string
	Version    int
}

// DefinitionCache holds the steps of workflow versions. A version never changes, so the
// engines and callbacks of a process share one, whatever store each of them reads.
type DefinitionCache struct {
	tier *straitcache.Tier[workflowStepsVersionKey, []domain.WorkflowStep]
}

// NewDefinitionCache returns a cache, or nil, which caches nothing, when cfg keeps no
// version.
func NewDefinitionCache(cfg WorkflowDefinitionCacheConfig) *DefinitionCache {
	if cfg.VersionTTL <= 0 {
		return nil
	}
	l2 := newWorkflowStepsVersionL2(cfg.Redis)
	tierConfig := workflowStepsVersionTierConfig(cfg.VersionTTL, l2)
	tier := straitcache.NewTier[workflowStepsVersionKey, []domain.WorkflowStep](tierConfig)
	return &DefinitionCache{tier: tier}
}

func workflowStepsVersionTierConfig(
	ttl time.Duration,
	l2 straitcache.L2[workflowStepsVersionKey, []domain.WorkflowStep],
) straitcache.TierConfig[workflowStepsVersionKey, []domain.WorkflowStep] {
	disableL2 := l2 == nil
	return straitcache.TierConfig[workflowStepsVersionKey, []domain.WorkflowStep]{
		Name:          workflowStepsVersionCacheNamespace,
		L2:            l2,
		Consistency:   straitcache.Immutable,
		MaximumWeight: maxCachedWorkflowSteps,
		Weigher: func(_ workflowStepsVersionKey, steps []domain.WorkflowStep) uint32 {
			if len(steps) == 0 {
				return 1
			}
			if len(steps) > maxCachedWorkflowSteps {
				return maxCachedWorkflowSteps
			}
			return uint32(len(steps)) // #nosec G115 -- bounded above before conversion.
		},
		TTL:       ttl,
		TTLJitter: 0.1,
		DisableL2: disableL2,
		Clone:     domain.CloneWorkflowSteps,
	}
}

func newWorkflowStepsVersionL2(client redis.Cmdable) straitcache.L2[workflowStepsVersionKey, []domain.WorkflowStep] {
	if client == nil {
		return nil
	}
	return straitcache.NewRedisL2[workflowStepsVersionKey, []domain.WorkflowStep](
		straitcache.RedisL2Config[workflowStepsVersionKey, []domain.WorkflowStep]{
			Client:    client,
			Namespace: workflowStepsVersionCacheNamespace,
			Key:       workflowStepsVersionKeyString,
		},
	)
}

func workflowStepsVersionKeyString(key workflowStepsVersionKey) string {
	const maxIntDigits = 20
	const sepLen = 1
	size := len(key.WorkflowID) + sepLen + maxIntDigits
	if size <= 64 {
		var buf [64]byte
		out := append(buf[:0], key.WorkflowID...)
		out = append(out, 0)
		out = strconv.AppendInt(out, int64(key.Version), 10)
		return string(out)
	}
	out := make([]byte, 0, size)
	out = append(out, key.WorkflowID...)
	out = append(out, 0)
	out = strconv.AppendInt(out, int64(key.Version), 10)
	return string(out)
}

func (c *DefinitionCache) load(
	ctx context.Context,
	key workflowStepsVersionKey,
	loader straitcache.LoadFunc[workflowStepsVersionKey, []domain.WorkflowStep],
) ([]domain.WorkflowStep, error) {
	if c == nil || c.tier == nil {
		return loader(ctx, key)
	}
	return c.tier.Get(ctx, key, loader)
}
