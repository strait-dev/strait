package grpc

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReserveWorkerForQueue_AtomicDecrement verifies that picking + slot
// decrement happens under a single critical section. With N concurrent
// reservers racing on a 1-slot worker, exactly one wins; the others see
// SlotsAvailable=0 and miss. The non-atomic Pick+Decrement form would let
// multiple reservers see SlotsAvailable=1 and all decrement, driving the
// counter negative (or to 0 with N tasks routed to a 1-slot worker).
func TestReserveWorkerForQueue_AtomicDecrement(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()
	const racers = 100
	r := NewConnectionRegistry()
	w := makeWorker("solo", "proj-a", "key", []string{"q"}, 1)
	require.NoError(t, r.Register(w))

	var wins atomic.Int32
	var wg sync.WaitGroup
	wg.Add(racers)
	start := make(chan struct{})
	for range racers {
		concWG.Go(func() {
			defer wg.Done()
			<-start
			id, sendCh, ok := r.ReserveWorkerForQueue("proj-a", "q", "")
			if ok {
				wins.Add(1)
				assert.Equal(t, "solo", id)
				assert.NotNil(t, sendCh)
			}
		})
	}
	close(start)
	wg.Wait()
	require.EqualValues(t, 1, wins.Load())

	snap := r.Snapshot()
	require.Len(t, snap, 1)
	require.EqualValues(t, 0, snap[0].SlotsAvailable)
}

// TestReserveWorkerForQueue_NoneAvailable_WRK051 verifies the negative path: no
// matching worker → ok=false, no slot mutation.
func TestReserveWorkerForQueue_NoneAvailable_WRK051(t *testing.T) {
	t.Parallel()
	r := NewConnectionRegistry()
	w := makeWorker("a", "proj-a", "key", []string{"other"}, 4)
	require.NoError(t, r.Register(w))

	id, sendCh, ok := r.ReserveWorkerForQueue("proj-a", "q-none", "")
	require.False(t, ok)
	require.False(t, id != "" ||
		sendCh !=

			nil)

	// Different project: also a miss.
	if _, _, ok := r.ReserveWorkerForQueue("proj-other", "other", ""); ok {
		require.Fail(t,

			"expected ok=false for cross-project pick")
	}
}

// TestReserveWorkerForQueue_PicksLeastLoaded verifies that the reserver
// picks the worker with the most available slots (least loaded). With two
// workers offering 2 and 4 slots respectively, the 4-slot worker is picked.
func TestReserveWorkerForQueue_PicksLeastLoaded(t *testing.T) {
	t.Parallel()
	r := NewConnectionRegistry()
	require.NoError(t, r.Register(makeWorker("loaded", "proj-a", "key1",
		[]string{"q"}, 2)))
	require.NoError(t, r.Register(makeWorker("idle", "proj-a", "key2", []string{"q"}, 4)))

	id, _, ok := r.ReserveWorkerForQueue("proj-a", "q", "")
	require.True(t, ok)
	require.Equal(t, "idle", id)
}

// TestReserveWorkerForQueue_DrainingExcluded_WRK054 verifies that draining workers
// are not picked, even when they have slots available.
func TestReserveWorkerForQueue_DrainingExcluded_WRK054(t *testing.T) {
	t.Parallel()
	r := NewConnectionRegistry()
	require.NoError(t, r.Register(makeWorker("draining", "proj-a", "key",
		[]string{"q"}, 4)))

	r.MarkDraining("draining")

	if _, _, ok := r.ReserveWorkerForQueue("proj-a", "q", ""); ok {
		require.Fail(t,

			"expected draining worker to be excluded from reservations")
	}
}

func TestReserveWorkerForQueue_EnvironmentScopedWorkerOnlyMatchesSameEnvironment(t *testing.T) {
	t.Parallel()

	r := NewConnectionRegistry()
	prod := makeWorker("prod", "proj-a", "key-prod", []string{"q"}, 2)
	prod.EnvironmentID = "env-prod"
	staging := makeWorker("staging", "proj-a", "key-staging", []string{"q"}, 2)
	staging.EnvironmentID = "env-staging"
	projectWide := makeWorker("wide", "proj-a", "key-wide", []string{"q"}, 2)
	require.NoError(t, r.Register(prod))
	require.NoError(t, r.Register(staging))
	require.NoError(t, r.Register(projectWide))

	id, _, ok := r.ReserveWorkerForQueue("proj-a", "q", "env-prod")
	require.True(t, ok)
	require.NotEqual(t, "staging",
		id)

	id, _, ok = r.ReserveWorkerForQueue("proj-a", "q", "env-dev")
	require.True(t, ok)
	require.Equal(t, "wide", id)
}

func TestReserveWorkerForQueueFollowsRegistrations(t *testing.T) {
	t.Parallel()

	reserve := func(r *ConnectionRegistry, projectID, queue string) string {
		id, _, ok := r.ReserveWorkerForQueue(projectID, queue, "")
		if !ok {
			return ""
		}
		r.IncrementProjectSlots(projectID, id)
		return id
	}

	t.Run("WRK-053 a worker is picked for each of its queues and for no other project", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		require.NoError(t, r.Register(makeWorker("w1", "proj-a", "key-a", []string{"q1", "q2", "q2"}, 1)))
		require.NoError(t, r.Register(makeWorker("w1", "proj-b", "key-b", []string{"q3"}, 1)))

		assert.Equal(t, "w1", reserve(r, "proj-a", "q1"))
		assert.Equal(t, "w1", reserve(r, "proj-a", "q2"))
		assert.Empty(t, reserve(r, "proj-a", "q3"))
		assert.Empty(t, reserve(r, "proj-b", "q1"))
	})

	t.Run("WRK-053 a reconnect with other queues is picked only for the new ones", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		old := makeWorker("w1", "proj-a", "key-a", []string{"old"}, 1)
		require.NoError(t, r.Register(old))
		require.NoError(t, r.Register(makeWorker("w1", "proj-a", "key-a", []string{"new"}, 1)))

		assert.Empty(t, reserve(r, "proj-a", "old"))
		assert.Equal(t, "w1", reserve(r, "proj-a", "new"))
		assert.False(t, r.Deregister("w1", old.regToken), "the replaced stream removes nothing")
		assert.Equal(t, "w1", reserve(r, "proj-a", "new"))
	})

	t.Run("WRK-052 a deregistered worker is no longer picked and frees its quota", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		r.maxStreamsPerProject = 1
		first := makeWorker("w1", "proj-a", "key-a", []string{"q"}, 1)
		require.NoError(t, r.Register(first))
		require.ErrorIs(t, r.Register(makeWorker("w2", "proj-a", "key-b", []string{"q"}, 1)), ErrWorkerStreamQuotaExceeded)

		require.True(t, r.Deregister("w1", first.regToken))

		assert.Empty(t, reserve(r, "proj-a", "q"))
		require.NoError(t, r.Register(makeWorker("w2", "proj-a", "key-b", []string{"q"}, 1)))
		assert.Equal(t, "w2", reserve(r, "proj-a", "q"))
	})
}
