package workers

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	"strait/internal/apikeycache"
	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/store"
)

const grpcAPIKeyAuthCacheNamespace = apikeycache.Namespace

type cachedAPIKeyResolver struct {
	tier     *straitcache.Tier[string, *domain.APIKey]
	fallback apiKeyResolver
}

func newCachedAPIKeyResolver(client redis.Cmdable, ttl time.Duration, fallback apiKeyResolver) apiKeyResolver {
	if client == nil || ttl <= 0 || fallback == nil {
		return fallback
	}
	return &cachedAPIKeyResolver{fallback: fallback, tier: apikeycache.NewTier(client, ttl)}
}

func (r *cachedAPIKeyResolver) LookupAPIKeyByHash(ctx context.Context, keyHash string) (*domain.APIKey, error) {
	if !r.cacheEnabled() {
		if r == nil || r.fallback == nil {
			return nil, store.ErrAPIKeyNotFound
		}
		return r.fallback.LookupAPIKeyByHash(ctx, keyHash)
	}
	loader := apikeycache.VersionedLoader(
		r.fallback.LookupAPIKeyByHash,
		store.ErrAPIKeyNotFound,
	)
	got, err := r.tier.GetConsistentVersioned(ctx, keyHash, 0, loader)
	if err != nil {
		return nil, err
	}
	return got.Value, nil
}

func (r *cachedAPIKeyResolver) cacheEnabled() bool {
	return r != nil && r.tier != nil
}
