package apikeycache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
)

const Namespace = "authn_keys" // #nosec G101 -- cache namespace, not a credential.

type Loader func(context.Context, string) (*domain.APIKey, error)

// maximumEntries bounds the keys one process holds when there is no shared cache.
const maximumEntries = 50_000

// NewTier is the cache of API keys by hash that the REST and worker planes both
// read. With a Redis client entries live there only, so the barrier a revocation
// writes reaches every reader; without one they live in the process.
func NewTier(client redis.Cmdable, ttl time.Duration) *straitcache.Tier[string, *domain.APIKey] {
	var l2 straitcache.L2[string, *domain.APIKey]
	if client != nil {
		l2 = straitcache.NewRedisL2[string, *domain.APIKey](straitcache.RedisL2Config[string, *domain.APIKey]{
			Client:    client,
			Namespace: Namespace,
		})
	}
	return straitcache.NewTier[string, *domain.APIKey](straitcache.TierConfig[string, *domain.APIKey]{
		Name:           Namespace,
		L2:             l2,
		Consistency:    straitcache.Strong,
		MaximumSize:    maximumEntries,
		TTL:            ttl,
		TTLJitter:      0.1,
		RefreshAfter:   RefreshAfter(ttl),
		EnableNegative: true,
		DisableL1:      l2 != nil,
		DisableL2:      l2 == nil,
		Clone:          Clone,
		Sanitize:       Sanitize,
	})
}

// RefreshAfter keeps refresh timing consistent across REST and worker-plane auth caches.
func RefreshAfter(ttl time.Duration) time.Duration {
	refreshAfter := ttl / 3
	if refreshAfter <= 0 {
		return ttl
	}
	return refreshAfter
}

// VersionedLoader normalizes missing keys into negative cache entries.
func VersionedLoader(
	loader Loader,
	notFound error,
) straitcache.VersionedLoadFunc[string, *domain.APIKey] {
	return func(ctx context.Context, keyHash string) (straitcache.Versioned[*domain.APIKey], error) {
		key, err := loader(ctx, keyHash)
		if notFound != nil && errors.Is(err, notFound) {
			return straitcache.Versioned[*domain.APIKey]{Value: nil, Version: 0}, nil
		}
		if err != nil {
			return straitcache.Versioned[*domain.APIKey]{}, err
		}
		return straitcache.Versioned[*domain.APIKey]{
			Value:   key,
			Version: Version(key),
		}, nil
	}
}

// Sanitize removes fields that should never be persisted to shared cache storage.
func Sanitize(key *domain.APIKey) *domain.APIKey {
	if key == nil {
		return nil
	}
	cp := Clone(key)
	cp.RotationWebhookSecret = nil
	return cp
}

// Clone copies mutable fields so cache readers cannot mutate stored entries.
func Clone(key *domain.APIKey) *domain.APIKey {
	if key == nil {
		return nil
	}
	cp := *key
	cp.Scopes = append([]string(nil), key.Scopes...)
	cp.RotationWebhookSecret = append([]byte(nil), key.RotationWebhookSecret...)
	return &cp
}

// Version returns the storage version used to reject stale cache writes.
func Version(key *domain.APIKey) int64 {
	if key == nil || key.CacheVersion <= 0 {
		return 1
	}
	return key.CacheVersion
}
