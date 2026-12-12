package cache

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lifetimes writes entries together and reports the shortest and longest time
// the in-process cache gave one to expire and to become refreshable.
func lifetimes(t *testing.T, jitter float64) (expiry, refresh [2]time.Duration) {
	t.Helper()
	tier := NewTier(TierConfig[string, int]{
		Name: "jitter", TTL: time.Hour, RefreshAfter: 30 * time.Minute, TTLJitter: jitter, DisableL2: true,
	})
	t.Cleanup(tier.Close)
	expiry = [2]time.Duration{time.Duration(1<<63 - 1), 0}
	refresh = expiry
	for i := range 200 {
		key := strconv.Itoa(i)
		require.NoError(t, tier.Set(context.Background(), key, i, 0))
		entry, ok := tier.l1.GetEntryQuietly(key)
		require.True(t, ok)
		expiry = [2]time.Duration{min(expiry[0], entry.ExpiresAfter()), max(expiry[1], entry.ExpiresAfter())}
		refresh = [2]time.Duration{min(refresh[0], entry.RefreshableAfter()), max(refresh[1], entry.RefreshableAfter())}
	}
	return expiry, refresh
}

func TestTierJittersEachEntry(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-133 entries written together expire apart and none outlives the TTL", func(t *testing.T) {
		t.Parallel()
		expiry, refresh := lifetimes(t, 0.2)

		assert.GreaterOrEqual(t, expiry[0], 47*time.Minute)
		assert.LessOrEqual(t, expiry[1], time.Hour)
		assert.Greater(t, expiry[1]-expiry[0], 6*time.Minute)
		assert.GreaterOrEqual(t, refresh[0], 23*time.Minute)
		assert.LessOrEqual(t, refresh[1], 30*time.Minute)
		assert.Greater(t, refresh[1]-refresh[0], 3*time.Minute)
	})

	t.Run("RUNS-133 without jitter every entry gets the TTL", func(t *testing.T) {
		t.Parallel()
		expiry, refresh := lifetimes(t, 0)

		assert.InDelta(t, float64(time.Hour), float64(expiry[0]), float64(time.Second))
		assert.InDelta(t, float64(30*time.Minute), float64(refresh[0]), float64(time.Second))
	})
}
