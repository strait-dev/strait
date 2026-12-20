package rest

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/singleflight"

	straitcache "strait/internal/cache"
	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// projectStateMaxAge bounds how long after a suspension or a delete a node
	// can still admit a write from what it had read before. Invalidations make
	// that immediate; the bound holds when none arrives.
	projectStateMaxAge     = 2 * time.Second
	maxCachedProjectStates = 10_000
	// projectStatePublishTimeout bounds telling the other nodes, which a
	// request waits for after its commit.
	projectStatePublishTimeout = time.Second
)

// projectStateCache answers the project state gate from memory. An answer is
// used for at most projectStateMaxAge after the read that produced it began. An
// invalidation drops the answer and keeps a read that was in flight from putting
// the old state back (specs/project-state). Requests that miss at the same time
// share one read, unless they hold a connection (straitcache.LoadOnce).
type projectStateCache struct {
	load func(context.Context, store.ProjectScope) (store.ProjectState, error)
	now  func() time.Time

	reads   singleflight.Group
	mu      sync.RWMutex
	entries map[string]projectStateEntry
	// generation counts invalidations of any project. They are rare, so one
	// counter costs at most a read that is not kept.
	generation uint64

	hits          metric.Int64Counter
	misses        metric.Int64Counter
	invalidations metric.Int64Counter
}

type projectStateEntry struct {
	state     store.ProjectState
	expiresAt time.Time
}

func newProjectStateCache(load func(context.Context, store.ProjectScope) (store.ProjectState, error)) *projectStateCache {
	meter := otel.Meter("strait")
	hits, _ := meter.Int64Counter("strait_project_state_cache_hits_total",
		metric.WithDescription("Project state lookups that the cache answered"))
	misses, _ := meter.Int64Counter("strait_project_state_cache_misses_total",
		metric.WithDescription("Project state lookups that the cache did not answer"))
	invalidations, _ := meter.Int64Counter("strait_project_state_cache_invalidations_total",
		metric.WithDescription("Invalidations of the project state cache"))
	return &projectStateCache{
		load:          load,
		now:           time.Now,
		entries:       map[string]projectStateEntry{},
		hits:          hits,
		misses:        misses,
		invalidations: invalidations,
	}
}

// get returns the state of the scope's project, reading it when the node holds
// no fresh answer.
//
//nolint:contextcheck // the context only labels a counter.
func (c *projectStateCache) get(ctx context.Context, scope store.ProjectScope) (store.ProjectState, error) {
	projectID, began := scope.ProjectID(), c.now()
	c.mu.RLock()
	entry, ok := c.entries[projectID]
	generation := c.generation
	c.mu.RUnlock()
	if ok && began.Before(entry.expiresAt) {
		c.hits.Add(cacheMetricsContext, 1)
		return entry.state, nil
	}

	c.misses.Add(cacheMetricsContext, 1)
	read := func(ctx context.Context) (projectStateEntry, error) {
		readBegan := c.now()
		state, err := c.load(ctx, scope)
		if err != nil {
			return projectStateEntry{}, err
		}
		entry := projectStateEntry{state: state, expiresAt: readBegan.Add(projectStateMaxAge)}
		straitcache.KeepLoaded(ctx, func(context.Context) { c.put(projectID, entry, generation) })
		return entry, nil
	}
	// The generation in the key keeps a request that came after an invalidation
	// from joining a read that began before it.
	flight := projectID + "\x00" + strconv.FormatUint(generation, 10)
	entry, err := straitcache.LoadOnce(ctx, &c.reads, flight, read)
	if err == nil && !c.now().Before(entry.expiresAt) && began.After(entry.expiresAt.Add(-projectStateMaxAge)) {
		// The request joined a read that was already running, and the answer is
		// now older than the bound.
		entry, err = read(ctx)
	}
	return entry.state, err
}

// put keeps an answer unless a project was invalidated since its read began.
func (c *projectStateCache) put(projectID string, entry projectStateEntry, generation uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != generation {
		return
	}
	if _, ok := c.entries[projectID]; !ok && len(c.entries) >= maxCachedProjectStates {
		for evicted := range c.entries {
			delete(c.entries, evicted)
			break
		}
	}
	c.entries[projectID] = entry
}

//nolint:contextcheck,nolintlint // the context only labels a counter.
func (c *projectStateCache) invalidate(projectID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	delete(c.entries, projectID)
	c.invalidations.Add(cacheMetricsContext, 1)
}

// register lets the cache bus, which carries other nodes' changes and the outbox
// relay's broadcast of them, invalidate this node.
func (c *projectStateCache) register(registry *straitcache.Registry) {
	if registry == nil {
		return
	}
	registry.Register(domain.ProjectStateCacheNamespace, straitcache.NamespaceHandlerFuncs{
		Invalidate: func(_ context.Context, projectID string, _ int64) { c.invalidate(projectID) },
	})
}

// projectStateChanged tells this node and the others that a project was
// suspended, resumed, deleted or revived, once the change has committed.
func (s *Server) projectStateChanged(ctx context.Context, projectID string) {
	announce := func(ctx context.Context) {
		s.projectStates.invalidate(projectID)
		publishCtx, cancel := context.WithTimeout(ctx, projectStatePublishTimeout)
		defer cancel()
		if err := s.cacheBus.PublishInvalidate(publishCtx, domain.ProjectStateCacheNamespace, projectID, 0); err != nil {
			slog.Warn("publish project state invalidation", fieldProjectID, projectID, fieldError, err)
		}
	}
	// Inside a request transaction another request still reads the old state
	// until the commit, so the announcement waits for it.
	if !registerTxCompletionHooks(ctx, announce, nil) {
		announce(context.WithoutCancel(ctx))
	}
}
