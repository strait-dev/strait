package dispatch

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"
	"time"

	straitcrypto "strait/internal/crypto"
	"strait/internal/domain"
)

// Defaults for the endpoint circuit the worker keeps in the database, keyed by EndpointKey.
const (
	DefaultCircuitFailureThreshold = 5
	DefaultCircuitOpenDuration     = time.Minute
)

// EndpointKey is the key of an endpoint's circuit and health state, and of the
// gate that holds its runs. It is scoped by project, and by environment for a job
// that has one, so the failures of one never close the endpoint of another. It
// hashes the URL, always, so tokens in it are not stored. The database computes
// the project and the environment of a health score from this form, and
// store.ListBusyJobWindows builds it in SQL.
func EndpointKey(projectID, environmentID, endpointURL string) string {
	sum := straitcrypto.SHA256String(endpointURL)
	const prefix = "project:"
	const environment = ":environment:"
	const separator = ":endpoint:"
	var digest [sha256.Size * 2]byte
	hex.Encode(digest[:], sum[:])
	var out strings.Builder
	out.Grow(len(prefix) + len(projectID) + len(environment) + len(environmentID) + len(separator) + len(digest))
	out.WriteString(prefix)
	out.WriteString(projectID)
	if environmentID != "" {
		out.WriteString(environment)
		out.WriteString(environmentID)
	}
	out.WriteString(separator)
	out.Write(digest[:])
	return out.String()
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

// Invalidate drops what is cached for the endpoint.
func (c *GuardCache) Invalidate(endpointKey string) {
	if c == nil || endpointKey == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, endpointKey)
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
