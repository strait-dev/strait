package workers

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// heldWorkers is a process with two workers of one queue: "stuck" with 2 slots and "other" with 1.
func heldWorkers(t *testing.T) *workerService {
	t.Helper()
	r := NewConnectionRegistry()
	for id, slots := range map[string]int32{"stuck": 2, "other": 1} {
		require.NoError(t, r.Register(&ConnectedWorker{
			WorkerID: id, ProjectID: taskProject, APIKeyID: "key", Queues: []string{"default"}, SlotsTotal: slots, SlotsAvailable: slots,
			Status: string(domain.WorkerStatusActive), SendCh: make(chan *workerv1.ServerMessage, 8), revokeCh: make(chan struct{}),
		}))
	}
	return &workerService{registry: r}
}

func (s *workerService) beatWith(worker string, free int32) {
	s.handleHeartbeat(worker, taskProject, &workerv1.Heartbeat{SlotsAvailable: free})
}

func pick(t *testing.T, s *workerService) string {
	t.Helper()
	got, err := s.registry.reserveStream(taskProject, "default", "", "job")
	require.NoError(t, err)
	return got.workerID
}

// WRK-296: a call that was canceled or ran out of time is over for the server, but its code may go on and hold a
// slot of the worker. A new call goes to a worker with room and does not wait behind that code.
func TestHeldSlots_WRK296_ACallDoesNotWaitBehindCodeThatWentOn(t *testing.T) {
	t.Parallel()

	t.Run("the slots a heartbeat says are taken get no call", func(t *testing.T) {
		t.Parallel()
		s := heldWorkers(t)
		s.beatWith("stuck", 2)
		s.beatWith("stuck", 0)
		assert.Equal(t, "other", pick(t, s), "the worker with more slots on paper has none")
		_, err := s.registry.reserveStream(taskProject, "default", "", "job")
		require.Error(t, err, "a full fleet says so, and the run waits in the queue")
		assert.Zero(t, s.registry.SnapshotWorkerQueueAvailability().SlotsAvailable, "an engine claims no run for them")
	})

	t.Run("they are free again when the code has returned", func(t *testing.T) {
		t.Parallel()
		s := heldWorkers(t)
		s.beatWith("stuck", 2)
		s.beatWith("stuck", 0)
		s.beatWith("stuck", 2)
		assert.Equal(t, "stuck", pick(t, s))
		assert.Equal(t, 2, s.registry.SnapshotWorkerQueueAvailability().SlotsAvailable)
	})

	t.Run("a call the server knows of is not counted twice", func(t *testing.T) {
		t.Parallel()
		s := heldWorkers(t)
		s.beatWith("stuck", 2)
		require.Equal(t, "stuck", pick(t, s))
		s.beatWith("stuck", 1)
		s.beatWith("other", 0)
		assert.Equal(t, 2, s.registry.SnapshotWorkerQueueAvailability().SlotsAvailable, "one slot of each worker")
	})

	t.Run("a call on its way does not make room", func(t *testing.T) {
		t.Parallel()
		s := heldWorkers(t)
		require.Equal(t, "stuck", pick(t, s))
		s.beatWith("stuck", 2)
		assert.Equal(t, 2, s.registry.SnapshotWorkerQueueAvailability().SlotsAvailable, "the worker has not read its call yet")
	})

	t.Run("a worker that was full before its first heartbeat", func(t *testing.T) {
		t.Parallel()
		s := heldWorkers(t)
		s.handleHeartbeat("stuck", taskProject, &workerv1.Heartbeat{SentAt: timestamppb.Now()})
		assert.Equal(t, "other", pick(t, s), "a heartbeat of protocol 1.0 means its 0")
	})

	t.Run("an older worker that never counts its slots keeps getting calls", func(t *testing.T) {
		t.Parallel()
		s := heldWorkers(t)
		s.beatWith("stuck", 0)
		s.beatWith("stuck", 0)
		assert.Equal(t, 3, s.registry.SnapshotWorkerQueueAvailability().SlotsAvailable, "0 is also a field that is not set")
	})

	t.Run("the row says that they are taken, for engines in other processes", func(t *testing.T) {
		t.Parallel()
		s := heldWorkers(t)
		s.beatWith("stuck", 2)
		s.beatWith("stuck", 1)
		for _, w := range s.registry.Snapshot() {
			assert.Equal(t, map[string]int32{"stuck": 1, "other": 0}[w.WorkerID], (&w).slotsCarried(), w.WorkerID)
		}
	})
}
