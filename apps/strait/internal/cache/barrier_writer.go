package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// BarrierWriter writes the barrier of a cache key into the shared L2 without a
// Tier, for a process that holds no cache of its own: the outbox relay, which
// has to be sure a revoked key or a removed permission is refused by every API
// node. The barrier is the entry Tier.applyBarrier writes, under the same keys.
type BarrierWriter struct {
	l2 map[string]L2[string, json.RawMessage]
	// ttl is how long each barrier lives: as long as the entry it replaces can.
	ttl map[string]time.Duration
}

// NewBarrierWriter returns a writer for the namespaces in ttls. The TTL of a
// namespace must be at least the TTL of its tier, so a barrier outlives every
// entry it stands for. A nil client returns a writer that holds no namespace.
func NewBarrierWriter(client redis.Cmdable, ttls map[string]time.Duration) *BarrierWriter {
	w := &BarrierWriter{l2: make(map[string]L2[string, json.RawMessage]), ttl: make(map[string]time.Duration)}
	for namespace, ttl := range ttls {
		l2 := NewRedisL2[string, json.RawMessage](RedisL2Config[string, json.RawMessage]{
			Client:    client,
			Namespace: namespace,
		})
		if l2 == nil || ttl <= 0 {
			continue
		}
		w.l2[namespace] = l2
		w.ttl[namespace] = ttl
	}
	return w
}

// WriteBarrier makes the L2 of namespace refuse an entry for key older than
// version. A namespace the writer does not hold is not an error. A barrier that
// loses to a newer entry or barrier is not one either: that one already covers
// the change. Writing the same barrier again changes nothing.
func (w *BarrierWriter) WriteBarrier(ctx context.Context, namespace, key string, version int64) error {
	if w == nil {
		return nil
	}
	l2, ok := w.l2[namespace]
	if !ok {
		return nil
	}
	if _, err := l2.CompareAndSet(ctx, key, cacheEntry[json.RawMessage]{Version: version, Barrier: true}, w.ttl[namespace]); err != nil {
		return fmt.Errorf("write cache barrier %s: %w", namespace, err)
	}
	return nil
}
