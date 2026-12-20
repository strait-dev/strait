package rest

import (
	"context"

	straitcache "strait/internal/cache"
)

// Otter eviction callbacks do not carry request context, but metric records
// still need a stable context for OpenTelemetry.
var cacheMetricsContext = context.Background()

func strongCachePolicy(namespace string) straitcache.StrongNamespacePolicy {
	return straitcache.StrongNamespacePolicy{Namespace: namespace}
}

func cacheVersionBarrier(version int64) straitcache.VersionBarrier {
	return straitcache.VersionBarrier{Version: version}
}

// readThrough serves key from tier, loading it when the tier has no current
// value. pre is a shared-cache read made already, or nil.
func readThrough[K comparable, V any](
	ctx context.Context,
	tier *straitcache.Tier[K, V],
	key K,
	load straitcache.VersionedLoadFunc[K, V],
	pre *straitcache.Prefetch[K, V],
) (V, error) {
	got, err := tier.GetConsistentVersionedPrefetched(ctx, key, 0, load, pre)
	if err != nil {
		var zero V
		return zero, err
	}
	return got.Value, nil
}

// versionedBy loads with load and orders what it returns by version.
func versionedBy[K comparable, V any](
	load func(context.Context, K) (V, error),
	version func(V) int64,
) straitcache.VersionedLoadFunc[K, V] {
	return func(ctx context.Context, key K) (straitcache.Versioned[V], error) {
		value, err := load(ctx, key)
		if err != nil {
			return straitcache.Versioned[V]{}, err
		}
		return straitcache.Versioned[V]{Value: value, Version: version(value)}, nil
	}
}
