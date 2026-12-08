package dispatch

import (
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"strait/internal/domain"
)

// Defaults for the endpoint circuit the worker keeps in the database, keyed by EndpointKey.
const (
	DefaultCircuitFailureThreshold = 5
	DefaultCircuitOpenDuration     = time.Minute
)

// EndpointKey is the key of an endpoint's circuit and health state. It is scoped
// by project so one tenant's failures never open another's circuit, and it
// hashes the URL so tokens in it are not stored.
func EndpointKey(projectID, endpointURL string) string {
	if projectID == "" {
		return endpointURL
	}
	sum := sha256.Sum256([]byte(endpointURL))
	const prefix = "project:"
	const separator = ":endpoint:"
	out := make([]byte, len(prefix)+len(projectID)+len(separator)+sha256.Size*2)
	n := copy(out, prefix)
	n += copy(out[n:], projectID)
	n += copy(out[n:], separator)
	hex.Encode(out[n:], sum[:])
	return string(out)
}

// GuardState is the circuit and health answer for one endpoint.
type GuardState struct {
	CircuitAllowed bool
	CircuitRetryAt *time.Time
	HealthScore    *domain.EndpointHealthScore
	HealthAllowed  bool
}

// maxGuardCacheEntries bounds how many endpoints the cache holds. Endpoints are chosen by tenants,
// so the count cannot be left to grow with them.
const maxGuardCacheEntries = 10_000

// GuardCache keeps "this endpoint may be called" for a short time. It never
// keeps a refusal, so a recovered endpoint is not held back by the cache. A nil
// cache caches nothing.
type GuardCache struct {
	ttl     time.Duration
	mu      sync.Mutex
	entries map[string]guardEntry
	// swept is when expired entries were last dropped, so a cache full of live entries does not
	// scan itself on every write.
	swept time.Time
}

type guardEntry struct {
	expiresAt time.Time
	state     GuardState
}

// NewGuardCache returns nil, which disables caching, when ttl is not positive.
func NewGuardCache(ttl time.Duration) *GuardCache {
	if ttl <= 0 {
		return nil
	}
	return &GuardCache{ttl: ttl, entries: make(map[string]guardEntry)}
}

// Get returns a copy of the cached state while it is fresh.
func (c *GuardCache) Get(endpointKey string, now time.Time) (GuardState, bool) {
	if c == nil || endpointKey == "" {
		return GuardState{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[endpointKey]
	if !ok {
		return GuardState{}, false
	}
	if !now.Before(entry.expiresAt) {
		delete(c.entries, endpointKey)
		return GuardState{}, false
	}
	return cloneGuardState(entry.state), true
}

// SetAllowed stores state when both guards allow the call.
func (c *GuardCache) SetAllowed(endpointKey string, now time.Time, state GuardState) {
	if c == nil || endpointKey == "" || !state.CircuitAllowed || !state.HealthAllowed {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, held := c.entries[endpointKey]; !held && len(c.entries) >= maxGuardCacheEntries {
		c.dropExpiredLocked(now)
		if len(c.entries) >= maxGuardCacheEntries {
			// Every entry is live: a refused entry only costs this endpoint a read of its state.
			return
		}
	}
	c.entries[endpointKey] = guardEntry{expiresAt: now.Add(c.ttl), state: cloneGuardState(state)}
}

// dropExpiredLocked removes the entries that have expired, at most once per ttl.
func (c *GuardCache) dropExpiredLocked(now time.Time) {
	if now.Sub(c.swept) < c.ttl {
		return
	}
	c.swept = now
	for key, entry := range c.entries {
		if !now.Before(entry.expiresAt) {
			delete(c.entries, key)
		}
	}
}

// Invalidate drops what is cached for the endpoint.
func (c *GuardCache) Invalidate(endpointKey string) {
	if c == nil || endpointKey == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, endpointKey)
}

func cloneGuardState(state GuardState) GuardState {
	if state.CircuitRetryAt != nil {
		retryAt := *state.CircuitRetryAt
		state.CircuitRetryAt = &retryAt
	}
	if state.HealthScore != nil {
		score := *state.HealthScore
		state.HealthScore = &score
	}
	return state
}
