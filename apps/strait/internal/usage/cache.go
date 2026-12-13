package usage

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"strait/internal/redisadapter"
)

// CacheBackend is the seam under the count cache: a counter store with expiry. MemoryCache
// and RedisCache are the adapters. Postgres stays the source of truth (USE-Q12); a backend
// only answers faster and may be empty or wrong at any time.
type CacheBackend interface {
	// Get returns the cached count. The second result is false on a miss.
	Get(ctx context.Context, key string) (int64, bool, error)
	// Set stores a count with a time to live.
	Set(ctx context.Context, key string, value int64, ttl time.Duration) error
	// AddIfPresent adds delta to the count when the key exists and leaves a miss a miss.
	AddIfPresent(ctx context.Context, key string, delta int64) error
	// Delete removes the keys.
	Delete(ctx context.Context, keys ...string) error
}

// DefaultCountTTL bounds how long a cached count can be wrong when a process that
// recorded usage dies before it updates the cache.
const DefaultCountTTL = 30 * time.Second

// countLoadTimeout bounds one shared load, which does not end with its first caller.
const countLoadTimeout = 5 * time.Second

// Counts caches per-window usage counts for the cheap pre-check and for the usage headers.
// It never decides a limit: admission always reads Postgres under a lock. It has three
// guards: one load per key for many callers (singleflight), a short TTL, and a mark on the
// loads in flight so one that started before a write cannot store its stale answer afterwards
// (USE-115).
type Counts struct {
	backend CacheBackend
	ttl     time.Duration
	group   singleflight.Group

	mu sync.Mutex
	// loading are the loads that run now, by project. A write in the meantime
	// marks them, so a project that is not read takes no memory.
	loading map[string]map[*countLoad]struct{}
}

// countLoad is one load in flight.
type countLoad struct {
	// overtaken is set once usage was written after the load began.
	overtaken bool
}

// NewCounts returns a count cache over backend. A zero ttl uses DefaultCountTTL.
func NewCounts(backend CacheBackend, ttl time.Duration) *Counts {
	if ttl <= 0 {
		ttl = DefaultCountTTL
	}
	return &Counts{backend: backend, ttl: ttl, loading: make(map[string]map[*countLoad]struct{})}
}

func countKey(projectID string, meter Meter, w Window) string {
	return fmt.Sprintf("usage:count:%s:%s:%s:%s", projectID, meter, w.Period, w.Start.Format("20060102"))
}

// Used returns the cached count for the window, or loads it once for every concurrent
// caller and caches it. A cache backend error is not an error for the caller: the load
// runs and the answer is not cached.
func (c *Counts) Used(ctx context.Context, projectID string, meter Meter, w Window, load func(context.Context) (int64, error)) (int64, error) {
	key := countKey(projectID, meter, w)
	if v, ok, err := c.backend.Get(ctx, key); err == nil && ok {
		return v, nil
	}

	res, err, _ := c.group.Do(key, func() (any, error) {
		// Other callers wait for this load, so the first one giving up must not end it.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), countLoadTimeout)
		defer cancel()
		running := c.begin(projectID)
		defer c.end(projectID, running)
		v, err := load(ctx)
		if err != nil {
			return nil, err
		}
		if !c.overtaken(running) {
			// A failed cache write only costs a later reload.
			_ = c.backend.Set(ctx, key, v, c.ttl)
		}
		return v, nil
	})
	if err != nil {
		return 0, err
	}
	v, ok := res.(int64)
	if !ok {
		return 0, fmt.Errorf("usage count cache: unexpected load result %T", res)
	}
	return v, nil
}

// Applied tells the cache that amount was committed for meter at time at. Cached day and
// month counts move by amount, and any load already in flight is barred from storing.
func (c *Counts) Applied(ctx context.Context, projectID string, meter Meter, amount int64, at time.Time) {
	c.overtake(projectID)
	for _, p := range []Period{PeriodDay, PeriodMonth} {
		key := countKey(projectID, meter, WindowAt(p, at))
		if err := c.backend.AddIfPresent(ctx, key, amount); err != nil {
			// The count may now be low. Drop it so the next read reloads from Postgres.
			_ = c.backend.Delete(ctx, key)
		}
	}
}

// Invalidate drops the cached counts of one meter for the windows that contain at.
func (c *Counts) Invalidate(ctx context.Context, projectID string, meter Meter, at time.Time) error {
	c.overtake(projectID)
	keys := make([]string, 0, 2)
	for _, p := range []Period{PeriodDay, PeriodMonth} {
		keys = append(keys, countKey(projectID, meter, WindowAt(p, at)))
	}
	if err := c.backend.Delete(context.WithoutCancel(ctx), keys...); err != nil {
		return fmt.Errorf("invalidate usage counts: %w", err)
	}
	return nil
}

// Set stores a count read from Postgres. Reconcile uses it to repair the cache.
func (c *Counts) Set(ctx context.Context, projectID string, meter Meter, w Window, value int64) error {
	if err := c.backend.Set(ctx, countKey(projectID, meter, w), value, c.ttl); err != nil {
		return fmt.Errorf("set usage count: %w", err)
	}
	return nil
}

func (c *Counts) begin(projectID string) *countLoad {
	load := &countLoad{}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.loading[projectID] == nil {
		c.loading[projectID] = make(map[*countLoad]struct{})
	}
	c.loading[projectID][load] = struct{}{}
	return load
}

func (c *Counts) end(projectID string, load *countLoad) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.loading[projectID], load)
	if len(c.loading[projectID]) == 0 {
		delete(c.loading, projectID)
	}
}

func (c *Counts) overtaken(load *countLoad) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return load.overtaken
}

// overtake bars the project's loads in flight from storing what they read.
func (c *Counts) overtake(projectID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for load := range c.loading[projectID] {
		load.overtaken = true
	}
}

// MemoryCache is the in-process CacheBackend.
type MemoryCache struct {
	mu      sync.Mutex
	now     func() time.Time
	entries map[string]memoryEntry
}

type memoryEntry struct {
	value   int64
	expires time.Time
}

var _ CacheBackend = (*MemoryCache)(nil)

// NewMemoryCache returns an empty cache. A nil now uses time.Now.
func NewMemoryCache(now func() time.Time) *MemoryCache {
	if now == nil {
		now = time.Now
	}
	return &MemoryCache{now: now, entries: make(map[string]memoryEntry)}
}

// Get returns an unexpired entry.
func (m *MemoryCache) Get(_ context.Context, key string) (value int64, found bool, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[key]
	if !ok {
		return 0, false, nil
	}
	if !m.now().Before(e.expires) {
		delete(m.entries, key)
		return 0, false, nil
	}
	return e.value, true, nil
}

// Set stores value until ttl passes.
func (m *MemoryCache) Set(_ context.Context, key string, value int64, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries[key] = memoryEntry{value: value, expires: m.now().Add(ttl)}
	return nil
}

// AddIfPresent adds delta to a live entry and keeps its expiry.
func (m *MemoryCache) AddIfPresent(_ context.Context, key string, delta int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[key]
	if !ok || !m.now().Before(e.expires) {
		delete(m.entries, key)
		return nil
	}
	e.value += delta
	m.entries[key] = e
	return nil
}

// Delete removes keys.
func (m *MemoryCache) Delete(_ context.Context, keys ...string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range keys {
		delete(m.entries, k)
	}
	return nil
}

// RedisCache is the shared CacheBackend, so every API process sees one count.
//
// Its commands carry redisadapter.Cache: requests wait for them and nothing but a
// reload depends on them. Delete too, because a count that stays wrong expires
// with its ttl and never decides admission.
type RedisCache struct {
	rdb redis.Cmdable
}

var _ CacheBackend = (*RedisCache)(nil)

// NewRedisCache returns a Redis backend.
func NewRedisCache(rdb redis.Cmdable) *RedisCache { return &RedisCache{rdb: rdb} }

// addIfPresent adds ARGV[1] to KEYS[1] only when the key exists. INCRBY alone would
// create a key holding just the delta, which reads as a full count.
var addIfPresent = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.call('INCRBY', KEYS[1], ARGV[1])
end
return false
`)

// Get returns the cached count.
func (r *RedisCache) Get(ctx context.Context, key string) (value int64, found bool, err error) {
	raw, err := r.rdb.Get(redisadapter.With(ctx, redisadapter.Cache), key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("redis get %s: %w", key, err)
	}
	v, parseErr := strconv.ParseInt(raw, 10, 64)
	if parseErr != nil {
		// A malformed value is a miss: the caller reloads and overwrites it.
		return 0, false, nil //nolint:nilerr // a corrupt cached count is treated as absent.
	}
	return v, true, nil
}

// Set stores value with a ttl.
func (r *RedisCache) Set(ctx context.Context, key string, value int64, ttl time.Duration) error {
	if err := r.rdb.Set(redisadapter.With(ctx, redisadapter.Cache), key, value, ttl).Err(); err != nil {
		return fmt.Errorf("redis set %s: %w", key, err)
	}
	return nil
}

// AddIfPresent adds delta to an existing key.
func (r *RedisCache) AddIfPresent(ctx context.Context, key string, delta int64) error {
	err := addIfPresent.Run(redisadapter.With(ctx, redisadapter.Cache), r.rdb, []string{key}, delta).Err()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redis add %s: %w", key, err)
	}
	return nil
}

// Delete removes keys.
func (r *RedisCache) Delete(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	if err := r.rdb.Del(redisadapter.With(ctx, redisadapter.Cache), keys...).Err(); err != nil {
		return fmt.Errorf("redis del: %w", err)
	}
	return nil
}
