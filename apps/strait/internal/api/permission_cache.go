package api

import (
	"context"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	straitcache "strait/internal/cache"
)

// The bus namespaces of permission changes. A message on one of the first two
// asks every server to remove the entry from Redis, because its sender could not.
// A message on a "cleared" one says that the sender, a server or the outbox
// relay, has removed it, so a server only forgets its own copy.
const (
	permissionCacheNamespace          = "permission"
	permissionProjectCacheNamespace   = "permission_project"
	permissionClearedNamespace        = "permission_cleared"
	permissionProjectClearedNamespace = "permission_project_cleared"
)

const (
	// permissionClearAttempts and permissionClearBackoff bound how long the
	// server that made a change tries to clear Redis before it asks the others.
	permissionClearAttempts = 3
	permissionClearBackoff  = 20 * time.Millisecond
)

type permissionCache struct {
	inner    *straitcache.Tier[string, []string]
	disabled bool
	bus      *straitcache.Bus
	redis    redis.Cmdable
	// barriers writes barriers to Redis and, unlike the tier, says whether one
	// was written.
	barriers *straitcache.BarrierWriter
	// projects clears a whole project from Redis. It is nil without Redis.
	projects  *straitcache.ProjectEntries
	mu        sync.Mutex
	byProject map[string]map[string]struct{}

	hits      metric.Int64Counter
	misses    metric.Int64Counter
	evictions metric.Int64Counter
	entriesUp metric.Int64UpDownCounter
}

func newPermissionCache(ttl time.Duration, deps ...apiCacheDeps) *permissionCache {
	var dep apiCacheDeps
	if len(deps) > 0 {
		dep = deps[0]
	}
	meter := otel.Meter("strait")
	hits, _ := meter.Int64Counter("strait_permission_cache_hits_total")
	misses, _ := meter.Int64Counter("strait_permission_cache_misses_total")
	evictions, _ := meter.Int64Counter("strait_permission_cache_evictions_total")
	entriesUp, _ := meter.Int64UpDownCounter("strait_permission_cache_entries")

	var l2 straitcache.L2[string, []string]
	if dep.Redis != nil {
		l2 = straitcache.NewRedisL2[string, []string](straitcache.RedisL2Config[string, []string]{
			Client:    dep.Redis,
			Namespace: permissionCacheNamespace,
		})
	}
	// A barrier outlives an entry, and a request that read the old permissions.
	barrierTTL := max(2*ttl, time.Minute)
	c := &permissionCache{
		disabled:  ttl <= 0,
		bus:       dep.Bus,
		redis:     dep.Redis,
		barriers:  straitcache.NewBarrierWriter(dep.Redis, map[string]time.Duration{permissionCacheNamespace: barrierTTL}),
		projects:  straitcache.NewProjectEntries(dep.Redis, permissionCacheNamespace, barrierTTL),
		byProject: make(map[string]map[string]struct{}),
		hits:      hits,
		misses:    misses,
		evictions: evictions,
		entriesUp: entriesUp,
	}
	if !c.disabled {
		c.startTier(ttl, l2, dep.Registry)
	}
	return c
}

func (c *permissionCache) Stop() {
	if c == nil || c.inner == nil {
		return
	}
	c.inner.Stop()
}

func (c *permissionCache) Get(projectID, userID string) ([]string, bool) {
	return c.GetContext(cacheMetricsContext, projectID, userID)
}

//nolint:contextcheck // a caller without a context still reads.
func (c *permissionCache) GetContext(ctx context.Context, projectID, userID string) ([]string, bool) {
	if ctx == nil {
		ctx = cacheMetricsContext
	}
	if !c.cacheEnabled() {
		if c != nil {
			c.misses.Add(ctx, 1)
		}
		return nil, false
	}
	perms, err := c.inner.Get(ctx, c.key(projectID, userID), nil)
	if err != nil {
		c.misses.Add(ctx, 1)
		return nil, false
	}
	c.hits.Add(ctx, 1)
	return perms, true
}

func (c *permissionCache) Set(projectID, userID string, permissions []string) {
	c.SetContext(cacheMetricsContext, projectID, userID, permissions)
}

func (c *permissionCache) SetContext(ctx context.Context, projectID, userID string, permissions []string) {
	c.SetWithVersionContext(ctx, projectID, userID, permissions, time.Now().UnixNano())
}

func (c *permissionCache) SetWithVersion(projectID, userID string, permissions []string, version int64) {
	c.SetWithVersionContext(cacheMetricsContext, projectID, userID, permissions, version)
}

//nolint:contextcheck // a caller without a context still writes.
func (c *permissionCache) SetWithVersionContext(
	ctx context.Context,
	projectID string,
	userID string,
	permissions []string,
	version int64,
) {
	if !c.cacheEnabled() {
		return
	}
	if ctx == nil {
		ctx = cacheMetricsContext
	}
	if version <= 0 {
		version = 1
	}
	key := c.key(projectID, userID)
	_, existed := c.inner.GetIfPresent(key)
	stored, _ := c.inner.StrongWriteThrough(
		ctx,
		strongCachePolicy(permissionCacheNamespace),
		key,
		key,
		permissions,
		version,
		c.bus,
	)
	if !c.trackProjectKey(ctx, projectID, key) && stored {
		// The permissions may have been read before the project was cleared. A
		// barrier takes the entry's place, so it cannot remove a newer barrier.
		if err := c.barShared(ctx, key, time.Now().UnixNano()); err != nil {
			slog.Warn("permission cache: entry that may be stale stays until it expires",
				fieldProjectID, projectID, fieldUserID, userID, fieldError, err)
		}
		return
	}
	if !existed {
		c.entriesUp.Add(ctx, 1)
	}
}

func (c *permissionCache) Invalidate(projectID, userID string) {
	c.InvalidateContext(cacheMetricsContext, projectID, userID)
}

func (c *permissionCache) InvalidateContext(ctx context.Context, projectID, userID string) {
	c.InvalidateWithVersionContext(ctx, projectID, userID, time.Now().UnixNano())
}

func (c *permissionCache) InvalidateWithVersion(projectID, userID string, version int64) {
	c.InvalidateWithVersionContext(cacheMetricsContext, projectID, userID, version)
}

//nolint:contextcheck // a caller without a context still invalidates.
func (c *permissionCache) InvalidateWithVersionContext(ctx context.Context, projectID, userID string, version int64) {
	if !c.cacheEnabled() {
		return
	}
	if ctx == nil {
		ctx = cacheMetricsContext
	}
	if version <= 0 {
		version = time.Now().UnixNano()
	}
	key := c.key(projectID, userID)
	if c.shared() && c.barShared(ctx, key, version) == nil {
		_ = c.bus.PublishInvalidate(ctx, permissionClearedNamespace, key, version)
		c.untrackProjectKey(ctx, projectID, key)
		return
	}
	// The tier tries again, and its message makes every other server try too.
	if err := c.inner.StrongInvalidate(
		ctx,
		strongCachePolicy(permissionCacheNamespace),
		key,
		key,
		cacheVersionBarrier(version),
		c.bus,
	); err != nil {
		// This process refuses the old entry (the tier keeps a floor). Another
		// replica may serve it from the shared cache until the outbox relay writes
		// the barrier of the change's cache event, or the TTL ends.
		slog.Error("permission cache: invalidation incomplete",
			fieldProjectID, projectID,
			fieldUserID, userID,
			fieldError, err,
		)
	}
	c.untrackProjectKey(ctx, projectID, key)
}

// InvalidateProject removes the cached permissions of every user of a project.
// This server clears Redis, and the others clear it only if it could not.
//
//nolint:contextcheck // a caller without a context still invalidates.
func (c *permissionCache) InvalidateProject(ctx context.Context, projectID string, version int64) {
	if !c.cacheEnabled() {
		return
	}
	if projectID == "" {
		return
	}
	if ctx == nil {
		ctx = cacheMetricsContext
	}
	// The change is made, so the caller going away does not stop the clearing.
	ctx = context.WithoutCancel(ctx)
	namespace := permissionProjectCacheNamespace
	if c.shared() {
		if err := c.clearChangedProject(ctx, projectID); err != nil {
			slog.Error("permission cache: project not cleared; the other servers are asked to",
				fieldProjectID, projectID, fieldError, err)
		} else {
			namespace = permissionProjectClearedNamespace
		}
	}
	c.forgetProject(ctx, projectID)
	_ = c.bus.PublishInvalidate(ctx, namespace, projectID, version)
}

func (c *permissionCache) cacheEnabled() bool {
	return c != nil && !c.disabled && c.inner != nil
}

func (c *permissionCache) key(projectID, userID string) string {
	return projectID + "\x00" + userID
}

// shared reports whether the entries live in Redis. The tier then keeps none in
// this process.
func (c *permissionCache) shared() bool {
	return redisCmdableReady(c.redis)
}

// barShared makes Redis refuse an entry for key older than version.
func (c *permissionCache) barShared(ctx context.Context, key string, version int64) error {
	return c.barriers.WriteBarrier(ctx, permissionCacheNamespace, key, version)
}

// clearForPeer is what a server does for a message whose sender did not clear
// Redis.
func (c *permissionCache) clearForPeer(ctx context.Context, projectID string) {
	if err := c.projects.ClearProjectKeys(ctx, projectID, c.projectKeys(projectID)); err != nil {
		slog.Warn("permission cache: project not cleared for another server", fieldProjectID, projectID, fieldError, err)
	}
	c.forgetProject(ctx, projectID)
}

// clearChangedProject clears a project this server changed, trying again when
// Redis fails.
func (c *permissionCache) clearChangedProject(ctx context.Context, projectID string) error {
	var err error
	for attempt := range permissionClearAttempts {
		if attempt > 0 {
			time.Sleep(permissionClearBackoff << (attempt - 1))
		}
		if err = c.projects.ClearProjectKeys(ctx, projectID, c.projectKeys(projectID)); err == nil {
			return nil
		}
	}
	return err
}

// forgetProject drops what this process holds for a project. Redis is left
// alone.
func (c *permissionCache) forgetProject(ctx context.Context, projectID string) {
	if !c.shared() {
		for _, key := range c.projectKeys(projectID) {
			c.inner.Invalidate(ctx, key)
		}
	}
	c.clearProjectKeys(projectID)
}

// forgetKey drops what this process holds for one user. Redis is left alone.
func (c *permissionCache) forgetKey(ctx context.Context, key string) {
	if !c.shared() {
		c.inner.Invalidate(ctx, key)
	}
	projectID, _, _ := strings.Cut(key, "\x00")
	c.dropProjectKey(projectID, key)
}

// trackProjectKey indexes a stored entry by its project and reports whether the
// entry may stay.
func (c *permissionCache) trackProjectKey(ctx context.Context, projectID, key string) bool {
	if !c.canIndexProjectKey(projectID, key) {
		return true
	}
	c.mu.Lock()
	keys := c.byProject[projectID]
	if keys == nil {
		keys = make(map[string]struct{})
		c.byProject[projectID] = keys
	}
	keys[key] = struct{}{}
	c.mu.Unlock()

	return c.projects.Index(ctx, projectID, key)
}

func (c *permissionCache) untrackProjectKey(ctx context.Context, projectID, key string) {
	if !c.canIndexProjectKey(projectID, key) {
		return
	}
	if c.dropProjectKey(projectID, key) {
		c.projects.Unindex(ctx, projectID, key)
	}
}

// dropProjectKey removes key from this process's index and reports whether the
// project had one.
func (c *permissionCache) dropProjectKey(projectID, key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := c.byProject[projectID]
	if keys == nil {
		return false
	}
	delete(keys, key)
	if len(keys) == 0 {
		delete(c.byProject, projectID)
	}
	return true
}

func (c *permissionCache) clearProjectKeys(projectID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.byProject, projectID)
}

func (c *permissionCache) projectKeys(projectID string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := c.byProject[projectID]
	out := make([]string, 0, len(keys))
	for key := range keys {
		out = append(out, key)
	}
	return out
}

func (c *permissionCache) canIndexProjectKey(projectID, key string) bool {
	if c == nil {
		return false
	}
	if projectID == "" {
		return false
	}
	return key != ""
}

func redisCmdableReady(client redis.Cmdable) bool {
	if client == nil {
		return false
	}
	value := reflect.ValueOf(client)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return !value.IsNil()
	default:
		return true
	}
}

// startTier builds the cache tier and takes other nodes' invalidations.
func (c *permissionCache) startTier(ttl time.Duration, l2 straitcache.L2[string, []string], registry *straitcache.Registry) {
	c.inner = straitcache.NewTier[string, []string](straitcache.TierConfig[string, []string]{
		Name:        permissionCacheNamespace,
		L2:          l2,
		Consistency: straitcache.Strong,
		MaximumSize: 10_000,
		TTL:         ttl,
		TTLJitter:   0.1,
		DisableL1:   l2 != nil,
		DisableL2:   l2 == nil,
		Clone: func(perms []string) []string {
			if perms == nil {
				return nil
			}
			clone := make([]string, len(perms))
			copy(clone, perms)
			return clone
		},
		OnDelete: func(string) {
			c.evictions.Add(cacheMetricsContext, 1)
			c.entriesUp.Add(cacheMetricsContext, -1)
		},
	})
	if registry != nil {
		users := straitcache.UpdatingStringTierHandler[[]string]{Tier: c.inner}
		update := users.ApplyCacheUpdate
		if c.shared() {
			// The sender of an update stored it in Redis. Storing it again could put
			// back permissions that were cleared while the message was on its way.
			update = nil
		}
		registry.Register(permissionCacheNamespace, straitcache.NamespaceHandlerFuncs{
			Invalidate: users.InvalidateCacheKey,
			Update:     update,
			Flush:      users.FlushLocal,
		})
		registry.Register(permissionProjectCacheNamespace, straitcache.NamespaceHandlerFuncs{
			Invalidate: func(ctx context.Context, projectID string, _ int64) { c.clearForPeer(ctx, projectID) },
		})
		registry.Register(permissionClearedNamespace, straitcache.NamespaceHandlerFuncs{
			Invalidate: func(ctx context.Context, key string, _ int64) { c.forgetKey(ctx, key) },
		})
		registry.Register(permissionProjectClearedNamespace, straitcache.NamespaceHandlerFuncs{
			Invalidate: func(ctx context.Context, projectID string, _ int64) { c.forgetProject(ctx, projectID) },
		})
	}
}
