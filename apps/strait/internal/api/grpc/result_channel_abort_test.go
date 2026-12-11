package grpc

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
)

func TestResultChannelRegistryAbortWorker(t *testing.T) {
	t.Parallel()

	t.Run("DUR-045 a disconnect releases the dispatcher waiting on the worker and frees the run for another dispatch", func(t *testing.T) {
		t.Parallel()
		r := NewResultChannelRegistry()
		ch, ok := r.TryRegister("run-1", "proj-1", "worker-1", "assign-1", 1)
		require.True(t, ok)
		_, ok = r.TryRegister("run-2", "proj-1", "worker-2", "assign-2", 1)
		require.True(t, ok)

		assert.Equal(t, []string{"run-1"}, r.AbortWorker("proj-1", "worker-1"))

		_, open := <-ch
		assert.False(t, open, "the waiting dispatcher must see the channel close")
		_, ok = r.TryRegister("run-1", "proj-1", "worker-3", "assign-3", 2)
		assert.True(t, ok, "the requeued run can be dispatched again")
		_, ok = r.TryRegister("run-2", "proj-1", "worker-2", "assign-4", 2)
		assert.False(t, ok, "another worker's waiter is left alone")
	})

	t.Run("DUR-045 an abort aborts every run of the worker and none that already ended", func(t *testing.T) {
		t.Parallel()
		r := NewResultChannelRegistry()
		for _, run := range []string{"run-1", "run-2", "run-3", "run-4"} {
			_, ok := r.TryRegister(run, "proj-1", "worker-1", "assign-"+run, 1)
			require.True(t, ok)
		}
		_, ok := r.TryRegister("run-other", "proj-2", "worker-1", "assign-other", 1)
		require.True(t, ok)
		r.DeregisterAssignment("run-1", "assign-run-1")
		r.DeregisterAssignment("run-2", "assign-run-2")

		assert.ElementsMatch(t, []string{"run-3", "run-4"}, r.AbortWorker("proj-1", "worker-1"))
		assert.Empty(t, r.AbortWorker("proj-1", "worker-1"))
		assert.Equal(t, []string{"run-other"}, r.AbortWorker("proj-2", "worker-1"))
	})

	t.Run("DUR-045 a result already delivered is read before the close", func(t *testing.T) {
		t.Parallel()
		r := NewResultChannelRegistry()
		ch, ok := r.TryRegister("run-1", "proj-1", "worker-1", "assign-1", 1)
		require.True(t, ok)
		require.True(t, deliverResult(r, "run-1", "proj-1", "worker-1", &workerv1.TaskResult{RunId: "run-1", AssignmentId: "assign-1", Attempt: 1, Status: "success"}))

		r.AbortWorker("proj-1", "worker-1")

		got, open := <-ch
		require.True(t, open)
		assert.Equal(t, "success", got.GetStatus())
	})

	t.Run("DUR-045 an aborted dispatcher does not remove the channel of the dispatch that replaced it", func(t *testing.T) {
		t.Parallel()
		r := NewResultChannelRegistry()
		_, ok := r.TryRegister("run-1", "proj-1", "worker-1", "assign-1", 1)
		require.True(t, ok)
		r.AbortWorker("proj-1", "worker-1")
		_, ok = r.TryRegister("run-1", "proj-1", "worker-2", "assign-2", 2)
		require.True(t, ok)

		r.DeregisterAssignment("run-1", "assign-1")

		_, ok = r.TryRegister("run-1", "proj-1", "worker-3", "assign-3", 3)
		assert.False(t, ok, "the replacement dispatch must still own the run")
		r.DeregisterAssignment("run-1", "assign-2")
		_, ok = r.TryRegister("run-1", "proj-1", "worker-3", "assign-3", 3)
		assert.True(t, ok)
	})
}
