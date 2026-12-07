package dispatch

import (
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEndpointKey(t *testing.T) {
	t.Parallel()
	const url = "https://api.example.com/hook?token=url-secret"

	assert.NotEqual(t, EndpointKey("proj-a", url), EndpointKey("proj-b", url))
	assert.NotContains(t, EndpointKey("proj-a", url), "url-secret")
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
