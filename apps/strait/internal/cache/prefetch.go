package cache

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// Prefetch is the L2 read of one key, queued on a pipeline the caller sends. The
// tier decides what the answer means when it is handed back to
// GetConsistentVersionedPrefetched: nothing here is served by itself.
type Prefetch[K comparable, V any] struct {
	tier *Tier[K, V]
	l2   *redisL2[K, V]
	key  K
	cmd  *redis.StringCmd
	// since is the flush count before the read was queued, the same bound a load
	// holds, so what the answer stores is dropped if the tier was flushed.
	since uint64
}

// QueueGet adds the L2 read of key to pipe and returns the handle to answer it
// with. It returns nil, and queues nothing, when the tier has no L2 that can be
// pipelined; the read is then made as usual.
func (t *Tier[K, V]) QueueGet(ctx context.Context, pipe redis.Pipeliner, key K) *Prefetch[K, V] {
	if t == nil || pipe == nil || t.disableL2 || t.l2 == nil {
		return nil
	}
	l2, ok := t.l2.(*redisL2[K, V])
	if !ok || l2 == nil {
		return nil
	}
	since := t.flushes.Load()
	return &Prefetch[K, V]{tier: t, l2: l2, key: key, cmd: l2.queueGet(ctx, pipe, key), since: since}
}

// GetConsistentVersionedPrefetched is GetConsistentVersioned with the L2 read
// already made. It serves the answer only when GetConsistentVersioned would have
// served the entry it read: not a barrier, and not older than minVersion or a
// floor this process holds. Every other answer, and a prefetch that was queued
// for another tier or key, a pipeline that failed or none at all, is dropped and
// the read is made the ordinary way, so a prefetch can only save the round trip.
func (t *Tier[K, V]) GetConsistentVersionedPrefetched(
	ctx context.Context,
	key K,
	minVersion int64,
	loader VersionedLoadFunc[K, V],
	pre *Prefetch[K, V],
) (Versioned[V], error) {
	if entry, ok := t.servePrefetched(ctx, key, minVersion, pre); ok {
		if entry.Negative {
			var zero V
			return Versioned[V]{Value: zero, Version: entry.Version}, nil
		}
		return Versioned[V]{Value: t.clone(entry.Value), Version: entry.Version}, nil
	}
	return t.GetConsistentVersioned(ctx, key, minVersion, loader)
}

// Prefetched returns the value of a read made already, under the rule of
// GetConsistentVersionedPrefetched, for a cache that does not load through its tier. False means
// the caller reads as usual.
func (t *Tier[K, V]) Prefetched(ctx context.Context, key K, pre *Prefetch[K, V]) (V, bool) {
	entry, ok := t.servePrefetched(ctx, key, 0, pre)
	if !ok || entry.Negative {
		var zero V
		return zero, false
	}
	return t.clone(entry.Value), true
}

func (t *Tier[K, V]) servePrefetched(ctx context.Context, key K, minVersion int64, pre *Prefetch[K, V]) (cacheEntry[V], bool) {
	if t == nil || pre == nil || pre.tier != t || pre.key != key {
		return cacheEntry[V]{}, false
	}
	entry, err := pre.l2.decodeGet(pre.cmd)
	if err != nil || entry.Barrier || entry.Version < max(minVersion, t.floors.get(key)) {
		return cacheEntry[V]{}, false
	}
	recordCacheOperation(ctx, t.name, "hit")
	t.storeLoaded(key, entry, pre.since)
	if t.cfg.OnL2Hit != nil {
		t.cfg.OnL2Hit()
	}
	return entry, true
}
