package dispatch

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestEndpointKey(t *testing.T) {
	t.Parallel()
	const url = "https://api.example.com/hook?token=url-secret"

	t.Run("INS-047 a project and an environment have keys of their own", func(t *testing.T) {
		t.Parallel()
		keys := []string{
			EndpointKey("proj-a", "", url), EndpointKey("proj-b", "", url),
			EndpointKey("proj-a", "env-1", url), EndpointKey("proj-a", "env-2", url),
		}
		slices.Sort(keys)
		assert.Len(t, slices.Compact(keys), 4)
	})

	t.Run("INS-049 a key holds a hash and never the URL, also with no project", func(t *testing.T) {
		t.Parallel()
		for _, key := range []string{EndpointKey("proj-a", "", url), EndpointKey("proj-a", "env-1", url), EndpointKey("", "", url)} {
			assert.NotContains(t, key, "url-secret")
			assert.NotContains(t, key, "example.com")
		}
	})
}

func TestGuardCache(t *testing.T) {
	t.Parallel()
	now := time.Now()

	t.Run("only an allowed endpoint is cached, and only until it expires", func(t *testing.T) {
		t.Parallel()
		cache := NewGuardCache(time.Minute)
		cache.SetAllowed("blocked", now, GuardState{CircuitAllowed: false, HealthAllowed: true})
		cache.SetAllowed("open", now, GuardState{CircuitAllowed: true, HealthAllowed: true})

		_, hitBlocked := cache.Get("blocked", now)
		_, hitOpen := cache.Get("open", now)
		_, hitLater := cache.Get("open", now.Add(time.Minute))

		assert.False(t, hitBlocked)
		assert.True(t, hitOpen)
		assert.False(t, hitLater)
	})

	t.Run("a caller cannot change what is cached", func(t *testing.T) {
		t.Parallel()
		cache := NewGuardCache(time.Minute)
		score := &domain.EndpointHealthScore{HealthScore: 90}
		cache.SetAllowed("e", now, GuardState{CircuitAllowed: true, HealthAllowed: true, HealthScore: score})
		score.HealthScore = 1

		first, ok := cache.Get("e", now)
		require.True(t, ok)
		first.HealthScore.HealthScore = 2
		second, ok := cache.Get("e", now)
		require.True(t, ok)

		assert.InDelta(t, 90, second.HealthScore.HealthScore, 0)
	})

	t.Run("a cache with no lifetime caches nothing", func(t *testing.T) {
		t.Parallel()
		cache := NewGuardCache(0)
		cache.SetAllowed("e", now, GuardState{CircuitAllowed: true, HealthAllowed: true})
		cache.Invalidate("e")

		_, ok := cache.Get("e", now)
		assert.False(t, ok)
	})
}

// TestDUR332_TheGuardCacheKeepsAtMostAFixedNumberOfEndpoints pins that the cache cannot grow with
// the endpoints a node has ever called. An entry used to leave only when the same endpoint was read
// again after it expired, so an endpoint called once stayed for the life of the process, and
// endpoints are chosen by tenants.
func TestDUR332_TheGuardCacheKeepsAtMostAFixedNumberOfEndpoints(t *testing.T) {
	t.Parallel()
	cache := NewGuardCache(time.Second)
	allowed := GuardState{CircuitAllowed: true, HealthAllowed: true}
	now := time.Unix(1_000, 0)

	for wave := range 3 {
		for i := range maxGuardCacheEntries {
			cache.SetAllowed(fmt.Sprintf("endpoint-%d-%d", wave, i), now, allowed)
		}
		now = now.Add(2 * time.Second) // every entry of the wave has expired
	}
	cache.mu.Lock()
	size := len(cache.entries)
	cache.mu.Unlock()
	if size > maxGuardCacheEntries {
		t.Fatalf("DUR-332 the cache holds %d endpoints, want at most %d", size, maxGuardCacheEntries)
	}

	t.Run("DUR-332 a full cache of live entries refuses a new one instead of growing", func(t *testing.T) {
		t.Parallel()
		live := NewGuardCache(time.Hour)
		for i := range maxGuardCacheEntries + 50 {
			live.SetAllowed(fmt.Sprintf("live-%d", i), now, allowed)
		}
		live.mu.Lock()
		defer live.mu.Unlock()
		if len(live.entries) > maxGuardCacheEntries {
			t.Fatalf("DUR-332 the cache holds %d live endpoints, want at most %d", len(live.entries), maxGuardCacheEntries)
		}
	})
}
