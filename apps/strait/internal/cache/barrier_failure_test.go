package cache

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// flakyBarrierL2 fails the first casFailures CompareAndSet calls, as a Redis
// that times out on a write while still answering reads.
type flakyBarrierL2 struct {
	*fakeL2[string, string]

	casFailures atomic.Int32
}

func (f *flakyBarrierL2) CompareAndSet(ctx context.Context, key string, entry cacheEntry[string], ttl time.Duration) (bool, error) {
	if f.casFailures.Add(-1) >= 0 {
		return false, errors.New("write timed out")
	}
	return f.fakeL2.CompareAndSet(ctx, key, entry, ttl)
}

func newBarrierTier(t *testing.T, l2 L2[string, string]) *Tier[string, string] {
	t.Helper()
	return NewTier[string, string](TierConfig[string, string]{
		Name:        "barrier_failure_" + t.Name(),
		L2:          l2,
		DisableL1:   true,
		Consistency: Strong,
		TTL:         time.Minute,
	})
}

func seedStale(t *testing.T, l2 *fakeL2[string, string]) {
	t.Helper()
	l2.mu.Lock()
	defer l2.mu.Unlock()
	l2.values["k"] = cacheEntry[string]{Version: 5, Value: "valid-key"}
}

func load(t *testing.T, tier *Tier[string, string], fromDB string, dbVersion int64) string {
	t.Helper()
	got, err := tier.GetConsistentVersioned(t.Context(), "k", 0, func(context.Context, string) (Versioned[string], error) {
		return Versioned[string]{Value: fromDB, Version: dbVersion}, nil
	})
	require.NoError(t, err)
	return got.Value
}

// FAILOPEN-BARRIER: a revocation whose barrier write fails must not leave the
// old entry readable.
func TestTier_BarrierWriteFailure_DoesNotServeTheOldEntry(t *testing.T) {
	t.Parallel()
	policy := StrongNamespacePolicy{Namespace: "barrier_failure"}

	t.Run("FAILOPEN-BARRIER-1 a transient write failure is retried", func(t *testing.T) {
		t.Parallel()
		inner := newFakeL2[string, string]()
		seedStale(t, inner)
		l2 := &flakyBarrierL2{fakeL2: inner}
		l2.casFailures.Store(1)
		tier := newBarrierTier(t, l2)

		require.NoError(t, tier.StrongInvalidate(t.Context(), policy, "k", "k", VersionBarrier{Version: 6}, nil))

		assert.Equal(t, "revoked", load(t, tier, "revoked", 6))
	})

	t.Run("FAILOPEN-BARRIER-2 a write that keeps failing falls back to deleting the entry", func(t *testing.T) {
		t.Parallel()
		inner := newFakeL2[string, string]()
		seedStale(t, inner)
		l2 := &flakyBarrierL2{fakeL2: inner}
		l2.casFailures.Store(100)
		tier := newBarrierTier(t, l2)

		require.NoError(t, tier.StrongInvalidate(t.Context(), policy, "k", "k", VersionBarrier{Version: 6}, nil))

		inner.mu.Lock()
		_, stillThere := inner.values["k"]
		inner.mu.Unlock()
		assert.False(t, stillThere, "the old entry was removed")
		assert.Equal(t, "revoked", load(t, tier, "revoked", 6))
	})

	t.Run("FAILOPEN-BARRIER-3 when nothing can be written, the error is reported and this process refuses the entry", func(t *testing.T) {
		t.Parallel()
		inner := newFakeL2[string, string]()
		seedStale(t, inner)
		inner.delErr = errors.New("delete timed out")
		l2 := &flakyBarrierL2{fakeL2: inner}
		l2.casFailures.Store(100)
		tier := newBarrierTier(t, l2)

		err := tier.StrongInvalidate(t.Context(), policy, "k", "k", VersionBarrier{Version: 6}, nil)
		require.Error(t, err, "the caller must be told the old entry may still be served elsewhere")

		assert.Equal(t, "revoked", load(t, tier, "revoked", 6),
			"this process must not serve the pre-barrier entry from L2")
	})
}

// FAILOPEN-BARRIER-4: the unversioned read path, used by the permission cache,
// honours the same floor.
func TestTier_BarrierFloor_AppliesToUnversionedReads(t *testing.T) {
	t.Parallel()
	inner := newFakeL2[string, string]()
	seedStale(t, inner)
	inner.delErr = errors.New("delete timed out")
	l2 := &flakyBarrierL2{fakeL2: inner}
	l2.casFailures.Store(100)
	tier := newBarrierTier(t, l2)

	require.Error(t, tier.StrongInvalidate(t.Context(),
		StrongNamespacePolicy{Namespace: "barrier_failure"}, "k", "k", VersionBarrier{Version: 6}, nil))

	got, err := tier.Get(t.Context(), "k", func(context.Context, string) (string, error) { return "from-db", nil })
	require.NoError(t, err)
	assert.Equal(t, "from-db", got)
}

// FAILOPEN-BARRIER-5: a floor ends with the entry it stands for and is bounded.
func TestFloorSet_ExpiryAndBound(t *testing.T) {
	t.Parallel()

	t.Run("FAILOPEN-BARRIER-5 a floor expires", func(t *testing.T) {
		t.Parallel()
		var s floorSet[string]
		s.raise("k", 9, 20*time.Millisecond)
		assert.Equal(t, int64(9), s.get("k"))
		time.Sleep(40 * time.Millisecond)
		assert.Zero(t, s.get("k"))
	})

	t.Run("FAILOPEN-BARRIER-6 a lower version never lowers a floor", func(t *testing.T) {
		t.Parallel()
		var s floorSet[string]
		s.raise("k", 9, time.Minute)
		s.raise("k", 4, time.Minute)
		assert.Equal(t, int64(9), s.get("k"))
	})

	t.Run("FAILOPEN-BARRIER-7 the set stays bounded", func(t *testing.T) {
		t.Parallel()
		var s floorSet[int]
		for i := range maxFloors + 50 {
			s.raise(i, 1, time.Minute)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		assert.LessOrEqual(t, len(s.floors), maxFloors)
	})
}
