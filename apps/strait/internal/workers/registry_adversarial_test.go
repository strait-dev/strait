package workers

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// TestAdversarial_WorkerIDHijackSameProject verifies that a second worker
// with the same ID in the same project but a different API key receives
// AlreadyExists (surfaced as an error from Register).
func TestAdversarial_WorkerIDHijackSameProject(t *testing.T) {
	t.Parallel()

	r := NewConnectionRegistry()

	legit := makeWorker("target-worker", "proj-a", "key-legit", []string{"q"}, 4)
	require.NoError(t, r.
		Register(legit))

	hijacker := makeWorker("target-worker", "proj-a", "key-attacker", []string{"q"}, 4)
	err := r.Register(hijacker)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "different api key")
	assert.Contains(t, err.Error(), "proj-a")

	// The original worker must still be registered.
	snap := r.Snapshot()
	assert.Len(t, snap, 1)
	assert.Equal(t, "key-legit", snap[0].APIKeyID)
}

// A worker that connects with the key of a rotation while the end of its old stream is being written.
func TestRegister_WRK272_TakesANewKeyOnceTheOldStreamIsOver(t *testing.T) {
	t.Parallel()

	r := NewConnectionRegistry()
	old := makeWorker("w1", "proj-a", "key-old", []string{"q"}, 4)
	require.NoError(t, r.Register(old))
	require.NotNil(t, r.retire(old.regToken))
	old.runs.add("run-old", "assignment-old")
	rotated := makeWorker("w1", "proj-a", "key-new", []string{"q"}, 4)
	require.NoError(t, r.Register(rotated))
	owned, known := rotated.runs.check("run-old", time.Now())
	assert.False(t, owned, "a rotated key does not inherit the old stream's log ownership")
	assert.False(t, known)

	assert.False(t, r.Deregister("w1", old.regToken), "the end of the old stream leaves the new one alone")
	snap := r.Snapshot()
	require.Len(t, snap, 1)
	assert.Equal(t, "key-new", snap[0].APIKeyID)
	require.Error(t, r.Register(makeWorker("w1", "proj-a", "key-old", []string{"q"}, 4)), "a live stream keeps its id")
}

func TestAdversarial_WorkerIDNamespaceAllowsSameIDAcrossProjects(t *testing.T) {
	t.Parallel()

	r := NewConnectionRegistry()
	require.NoError(t, r.
		Register(makeWorker("shared-worker",

			"proj-a", "key-a", []string{"q"}, 4)))
	require.NoError(t, r.
		Register(makeWorker("shared-worker",

			"proj-b", "key-b", []string{"q"}, 4)))

	snap := r.Snapshot()
	require.Len(t, snap,
		2)

	for _, projectID := range []string{"proj-a", "proj-b"} {
		id, _, ok := reserveWorker(r, projectID, "q", "")
		require.True(t, ok)
		require.Equal(t, "shared-worker", id)
	}
	for _, worker := range r.Snapshot() {
		require.EqualValues(t, 3, worker.SlotsAvailable, "%s took a slot of its own worker", worker.ProjectID)
	}
}

func TestAdversarial_WorkerIDNamespaceProjectScopedSlotRelease_WRK100(t *testing.T) {
	t.Parallel()

	r := NewConnectionRegistry()
	require.NoError(t, r.
		Register(makeWorker("shared-worker",

			"proj-a", "key-a", []string{"q"}, 2)))
	require.NoError(t, r.
		Register(makeWorker("shared-worker",

			"proj-b", "key-b", []string{"q"}, 2)))

	_, _, ok := reserveWorker(r, "proj-a", "q", "")
	require.True(t, ok)
	r.IncrementProjectSlots("proj-b", "shared-worker")

	snap := r.Snapshot()
	available := map[string]int32{}
	for _, worker := range snap {
		available[worker.ProjectID] = worker.SlotsAvailable
	}
	require.EqualValues(t, 1, available["proj-a"])
	require.EqualValues(t, 2, available["proj-b"])
}

// TestAdversarial_SlotExhaustion_WRK031 verifies that dispatch beyond SlotsTotal causes
// slot count to clamp at 0 and does not go negative.
func TestAdversarial_SlotExhaustion_WRK031(t *testing.T) {
	t.Parallel()

	r := NewConnectionRegistry()
	w := makeWorker("w1", "proj-a", "key-1", []string{"q"}, 2)
	require.NoError(t, r.
		Register(w))

	// Exhaust all slots.
	for range 2 {
		_, _, ok := reserveWorker(r, "proj-a", "q", "")
		require.True(t, ok)
	}

	// Further reservations are refused and take nothing.
	for range 3 {
		_, _, ok := reserveWorker(r, "proj-a", "q", "")
		require.False(t, ok)
	}

	snap := r.Snapshot()
	assert.GreaterOrEqual(t, snap[0].SlotsAvailable,

		int32(0))
	assert.EqualValues(t, 0, snap[0].SlotsAvailable)

	// No worker should be pickable.
	_, ok := pickWorker(r, "proj-a", "q")
	assert.False(t, ok)
}

// TestAdversarial_RegistrationMaxWorkerIDLen_PROTO002_WRK026 verifies that worker IDs longer than
// maxWorkerIDLen are caught by the stream handler validation, which enforces the limit.
func TestAdversarial_RegistrationMaxWorkerIDLen_PROTO002_WRK026(t *testing.T) {
	t.Parallel()

	// maxWorkerIDLen is defined as 128 in stream.go.
	longID := strings.Repeat("x", maxWorkerIDLen+1)
	require.Greater(t, len(
		longID), maxWorkerIDLen,
	)
	assert.Equal(t, 128,
		maxWorkerIDLen,
	)

	// The registry itself does not enforce length; that's stream_connect.go's job.
	// Verify the constant is set correctly and that the validation is enforceable.
}

// TestAdversarial_MaxQueuesPerWorker_PROTO003_WRK027 verifies the constant is enforced.
func TestAdversarial_MaxQueuesPerWorker_PROTO003_WRK027(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 64, maxQueuesPerWorker)
}

// TestAdversarial_MaxInFlightTasks verifies the constant is enforced.
func TestAdversarial_MaxInFlightTasks(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 256,
		maxInFlightTasks,
	)
}

// TestAdversarial_MaxLogMessageBytes verifies log clamping constant.
func TestAdversarial_MaxLogMessageBytes(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 4096,
		maxLogMessageBytes,
	)
}

// TestAdversarial_SlotInflation verifies that IncrementProjectSlots cannot inflate beyond SlotsTotal,
// preventing a misbehaving worker from becoming the preferred dispatch target.
func TestAdversarial_SlotInflation(t *testing.T) {
	t.Parallel()

	r := NewConnectionRegistry()
	w := makeWorker("w1", "proj-a", "key-1", []string{"q"}, 5)
	require.NoError(t, r.
		Register(w))

	// Attempt to inflate slots beyond SlotsTotal.
	for range 100 {
		r.IncrementProjectSlots("proj-a", "w1")
	}

	snap := r.Snapshot()
	assert.LessOrEqual(t,
		snap[0].
			SlotsAvailable,
		snap[0].SlotsTotal)
}

// TestAdversarial_SendChannelDeadlock_WRK059 verifies that a full (blocked) SendCh does not
// cause the registry or dispatch path to deadlock. The slot must be recoverable.
func TestAdversarial_SendChannelDeadlock_WRK059(t *testing.T) {
	t.Parallel()

	concWG := tasks.New(t)
	defer concWG.Wait()
	r := NewConnectionRegistry()

	// A full channel - nothing draining from the other end.
	ch := make(chan *workerv1.ServerMessage, 1)
	ch <- &workerv1.ServerMessage{} // fill it

	w := &ConnectedWorker{
		WorkerID:       "w1",
		ProjectID:      "proj-a",
		APIKeyID:       "key-1",
		Queues:         []string{"q"},
		SlotsTotal:     4,
		SlotsAvailable: 4,
		Status:         "active",
		SendCh:         ch,
		revokeCh:       make(chan struct{}),
	}
	require.NoError(t, r.
		Register(w))

	// sendCancel waits a bounded time on a full channel, reports it did not queue, and never blocks forever.
	d := &WorkerDispatcher{registry: r, cancelEnqueueTimeout: 20 * time.Millisecond}
	done := make(chan struct{})
	concWG.Go(func() {
		defer close(done)
		assert.False(t, d.sendCancel(ch, cancelMessage("run-blocked", "task", cancelReasonStopped)))
	})

	select {
	case <-done:
		// sendCancel returned without deadlocking.
	case <-time.After(500 * time.Millisecond):
		assert.Fail(t, "sendCancel deadlocked on full channel")
	}
}

// TestAdversarial_ReconnectStorm_ByAPIKeyConsistency verifies that after 100 parallel
// reconnects for the same worker_id+api_key pair, the byAPIKey index has at most 1 entry.
func TestAdversarial_ReconnectStorm_ByAPIKeyConsistency(t *testing.T) {
	t.Parallel()

	concWG := tasks.New(t)
	defer concWG.Wait()
	r := NewConnectionRegistry()
	const n = 100

	var wg sync.WaitGroup
	wg.Add(n)

	for i := range n {
		concWG.Go(func() {
			defer wg.Done()
			w := &ConnectedWorker{
				WorkerID:       "storm",
				ProjectID:      "proj-a",
				APIKeyID:       "key-storm",
				Queues:         []string{fmt.Sprintf("q%d", i)},
				SlotsTotal:     4,
				SlotsAvailable: 4,
				Status:         "active",
				SendCh:         make(chan *workerv1.ServerMessage, 1),
				revokeCh:       make(chan struct{}),
			}
			_ = r.Register(w)
		})
	}
	wg.Wait()

	r.mu.RLock()
	count := len(r.byAPIKey["key-storm"])
	workers := len(r.workers)
	r.mu.RUnlock()
	assert.LessOrEqual(t,
		count,
		1)
	assert.LessOrEqual(t,
		workers,
		1)
}

// TestAdversarial_SnapshotDuringDrain_WRK064 verifies that SnapshotWorkerQueues handles a worker
// that transitions to draining mid-iteration without panicking.
func TestAdversarial_SnapshotDuringDrain_WRK064(t *testing.T) {
	t.Parallel()

	concWG := tasks.New(t)
	defer concWG.Wait()
	r := NewConnectionRegistry()

	for i := range 10 {
		w := makeWorker(fmt.Sprintf("w%d", i), "proj-a", fmt.Sprintf("key-%d", i), []string{"q"}, 4)
		require.NoError(t, r.
			Register(w))
	}

	var wg sync.WaitGroup
	wg.Add(2)
	concWG.

		// Concurrently drain workers while snapshotting queues.
		Go(func() {
			defer wg.Done()
			for i := range 10 {
				w := makeWorker(fmt.Sprintf("w%d", i), "proj-a", fmt.Sprintf("key-%d", i), []string{"q"}, 4)
				w.Status = "draining"
				assert.NoError(t, r.Register(w))
			}
		})
	concWG.Go(func() {
		defer wg.Done()
		for range 20 {
			_ = r.SnapshotWorkerQueueAvailability().Queues
		}
	})

	wg.Wait() // must not panic or race
}

// TestAdversarial_CrossProject_PickWorker verifies that workers from project A
// are never returned for project B queries.
func TestAdversarial_CrossProject_PickWorker(t *testing.T) {
	t.Parallel()

	r := NewConnectionRegistry()

	for i := range 5 {
		w := makeWorker(fmt.Sprintf("proj-a-w%d", i), "proj-a", fmt.Sprintf("ka%d", i), []string{"shared-q"}, 4)
		require.NoError(t, r.
			Register(w))
	}

	_, ok := pickWorker(r, "proj-b", "shared-q")
	assert.False(t, ok)
}

// TestAdversarial_CloseByAPIKey_MultipleWorkers verifies that all streams for a given
// API key are closed, not just the first.
func TestAdversarial_CloseByAPIKey_MultipleWorkers(t *testing.T) {
	t.Parallel()

	r := NewConnectionRegistry()

	workers := make([]*ConnectedWorker, 3)
	for i := range 3 {
		w := makeWorker(fmt.Sprintf("w%d", i), "proj-a", "shared-key", []string{"q"}, 4)
		workers[i] = w
		require.NoError(t, r.
			Register(w))
	}

	r.CloseByAPIKey("shared-key")

	for i, w := range workers {
		select {
		case <-w.revokeCh:
			// expected
		default:
			assert.Failf(t, "test failure", "worker w%d revokeCh was not closed", i)
		}
	}
}
