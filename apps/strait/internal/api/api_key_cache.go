package api

import (
	"context"
	"time"

	"strait/internal/apikeycache"
	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/store"

	"github.com/redis/go-redis/v9"
)

const apiKeyAuthCacheNamespace = apikeycache.Namespace

type apiCacheDeps struct {
	Redis    redis.Cmdable
	Bus      *straitcache.Bus
	Registry *straitcache.Registry
}

type apiKeyCache struct {
	tier *straitcache.Tier[string, *domain.APIKey]
	bus  *straitcache.Bus
	// hints is the project each key was last seen to belong to, for the
	// speculative quota read of authPrefetch.
	hints *keyProjectHints
}

// keyProjectHintLimit bounds the hints at the size of the key cache.
const keyProjectHintLimit = 50_000

func newAPIKeyCache(ttl time.Duration, deps ...apiCacheDeps) *apiKeyCache {
	if ttl <= 0 {
		return nil
	}
	var dep apiCacheDeps
	if len(deps) > 0 {
		dep = deps[0]
	}
	var l2 straitcache.L2[string, *domain.APIKey]
	if dep.Redis != nil {
		l2 = straitcache.NewRedisL2[string, *domain.APIKey](straitcache.RedisL2Config[string, *domain.APIKey]{
			Client:    dep.Redis,
			Namespace: apiKeyAuthCacheNamespace,
		})
	}
	c := &apiKeyCache{bus: dep.Bus, hints: newKeyProjectHints(keyProjectHintLimit)}
	c.tier = straitcache.NewTier[string, *domain.APIKey](straitcache.TierConfig[string, *domain.APIKey]{
		Name:           apiKeyAuthCacheNamespace,
		L2:             l2,
		Consistency:    straitcache.Strong,
		MaximumSize:    50_000,
		TTL:            ttl,
		TTLJitter:      0.1,
		RefreshAfter:   apikeycache.RefreshAfter(ttl),
		EnableNegative: true,
		DisableL1:      l2 != nil,
		DisableL2:      l2 == nil,
		Clone:          apikeycache.Clone,
		Sanitize:       apikeycache.Sanitize,
	})
	if dep.Registry != nil {
		dep.Registry.Register(apiKeyAuthCacheNamespace, straitcache.UpdatingStringTierHandler[*domain.APIKey]{Tier: c.tier})
	}
	return c
}

func (c *apiKeyCache) Stop() {
	if c == nil || c.tier == nil {
		return
	}
	c.tier.Stop()
}

func (c *apiKeyCache) cacheEnabled() bool {
	return c != nil && c.tier != nil
}

func (c *apiKeyCache) Get(
	ctx context.Context,
	keyHash string,
	loader func(context.Context, string) (*domain.APIKey, error),
) (*domain.APIKey, error) {
	if !c.cacheEnabled() {
		return loader(ctx, keyHash)
	}
	got, err := c.tier.GetConsistentVersioned(
		ctx,
		keyHash,
		0,
		apikeycache.VersionedLoader(loader, store.ErrAPIKeyNotFound),
	)
	if err != nil {
		return nil, err
	}
	return got.Value, nil
}

func (c *apiKeyCache) keyHints() *keyProjectHints {
	if c == nil {
		return nil
	}
	return c.hints
}

// QueueGet adds the shared-cache read of a key to pipe. It returns nil when the
// cache cannot be read in a pipeline.
func (c *apiKeyCache) QueueGet(ctx context.Context, pipe redis.Pipeliner, keyHash string) *straitcache.Prefetch[string, *domain.APIKey] {
	if !c.cacheEnabled() {
		return nil
	}
	return c.tier.QueueGet(ctx, pipe, keyHash)
}

// GetPrefetched is Get with the shared-cache read made already. The read is only
// used when Get would have served what it found.
func (c *apiKeyCache) GetPrefetched(
	ctx context.Context,
	keyHash string,
	loader func(context.Context, string) (*domain.APIKey, error),
	pre *straitcache.Prefetch[string, *domain.APIKey],
) (*domain.APIKey, error) {
	if !c.cacheEnabled() {
		return loader(ctx, keyHash)
	}
	got, err := c.tier.GetConsistentVersionedPrefetched(
		ctx,
		keyHash,
		0,
		apikeycache.VersionedLoader(loader, store.ErrAPIKeyNotFound),
		pre,
	)
	if err != nil {
		return nil, err
	}
	return got.Value, nil
}

func (c *apiKeyCache) Set(ctx context.Context, key *domain.APIKey) {
	if !c.cacheEnabled() || key == nil || key.KeyHash == "" {
		return
	}
	_, _ = c.tier.StrongWriteThrough(
		ctx,
		strongCachePolicy(apiKeyAuthCacheNamespace),
		key.KeyHash,
		key.KeyHash,
		key,
		apikeycache.Version(key),
		c.bus,
	)
}

func (c *apiKeyCache) Invalidate(ctx context.Context, keyHash string) {
	_ = c.InvalidateWithVersion(ctx, keyHash, time.Now().UnixNano())
}

// InvalidateWithVersion drops the cached key behind a revocation or rotation.
// It returns an error when the shared cache may still hold the old entry, so the
// caller does not report the change as complete.
func (c *apiKeyCache) InvalidateWithVersion(ctx context.Context, keyHash string, version int64) error {
	if !c.cacheEnabled() || keyHash == "" {
		return nil
	}
	// The hint stays correct for a revoked key, since its project does not change;
	// it is dropped so a key that is gone does not keep a speculative read.
	c.hints.forget(keyHash)
	return c.tier.StrongInvalidate(
		ctx,
		strongCachePolicy(apiKeyAuthCacheNamespace),
		keyHash,
		keyHash,
		cacheVersionBarrier(version),
		c.bus,
	)
}
