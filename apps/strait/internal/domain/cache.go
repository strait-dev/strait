package domain

// ProjectStateCacheNamespace names the API's cache of whether a project takes
// writes on the cache bus. The cache bounds its own freshness; an invalidation,
// from the node that made the change or from the outbox relay, only ends the
// wait early.
const ProjectStateCacheNamespace = "project_state"

// CacheInvalidation names a cached value that a change made stale.
type CacheInvalidation struct {
	Namespace, Key string
	// Version is the version of the change: an entry at least as new stays.
	Version int64
}
