package workers

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/workers/proto/workerv1"
)

func TestSecurityWorkerTenantIsolation(t *testing.T) {
	t.Parallel()

	t.Run("SEC-012 a worker of tenant A is never offered tenant B's run", func(t *testing.T) {
		t.Parallel()

		r := NewConnectionRegistry()
		wa := makeWorker("worker-a", "proj-a", "key-a", []string{"shared-q"}, 4)
		require.NoError(t, r.Register(wa))

		_, ok := pickWorker(r, "proj-b", "shared-q")
		assert.False(t, ok, "tenant B's run must not find tenant A's worker")

		id, ch, ok := reserveWorker(r, "proj-b", "shared-q", "")
		assert.False(t, ok)
		assert.Empty(t, id)
		assert.Nil(t, ch)
		assert.Equal(t, int32(4), wa.SlotsAvailable, "a refused reservation must not take a slot from tenant A's worker")

		id, _, ok = reserveWorker(r, "proj-a", "shared-q", "")
		require.True(t, ok, "tenant A's own run is still offered to tenant A's worker")
		assert.Equal(t, "worker-a", id)
	})

	t.Run("SEC-012 a forged run id in a result is refused", func(t *testing.T) {
		t.Parallel()

		r := NewResultChannelRegistry()
		ch, _ := r.TryRegister("run-of-b", "proj-b", "worker-b", "task-b", 1)

		forged := &workerv1.TaskResult{RunId: "run-of-b", Status: "success", AssignmentId: "task-b", Attempt: 1}
		handoffs := 0
		handoff := func() (bool, error) {
			handoffs++
			return true, nil
		}

		// A worker of tenant A names tenant B's run id and even its assignment.
		sent, err := r.SendAfterHandoff("run-of-b", "proj-a", "worker-a", forged, handoff)
		require.NoError(t, err)
		assert.False(t, sent)
		assert.Zero(t, handoffs, "a forged result must not reach the durable handoff")

		// A run id nobody registered is refused the same way.
		sent, err = r.SendAfterHandoff("run-nobody-registered", "proj-a", "worker-a", forged, handoff)
		require.NoError(t, err)
		assert.False(t, sent)
		assert.Zero(t, handoffs)
		assert.Empty(t, ch, "nothing may be delivered to tenant B's dispatcher")

		sent, err = r.SendAfterHandoff("run-of-b", "proj-b", "worker-b", forged, handoff)
		require.NoError(t, err)
		assert.True(t, sent, "the assigned worker of tenant B still delivers")
		assert.Equal(t, 1, handoffs)
		assert.Len(t, ch, 1)
	})
}
