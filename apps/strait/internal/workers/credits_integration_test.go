//go:build integration

package workers

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreditsReachEngines(t *testing.T) {
	t.Run("SDK-075 an engine of another process follows the credits of a worker", func(t *testing.T) {
		r := newDeliveryRouting(t)
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 1})
		engine := r.engine(r.q, r.q)
		asks := func(total int32) {
			t.Helper()
			require.NoError(t, w.stream.Send(creditsMessage(total)))
			require.Eventually(t, func() bool { return r.workerRow("w1").Slots == int(total) }, 10*time.Second, 5*time.Millisecond)
			engine.selector.Forget()
		}
		asks(0)
		run := r.run()
		_, err := engine.WorkerDispatch(within(t), run, r.job)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
		assert.Empty(t, r.tasks(run.ID), "a paused worker costs a run nothing")
		asks(2)
		_, err = engine.WorkerDispatch(within(t), r.run(), r.job)
		require.NoError(t, err)
		assert.Len(t, w.taskIDs(), 1)
		assert.Empty(t, w.refusals())
	})

	t.Run("SDK-164 an engine of another process sends no job to a worker that runs none", func(t *testing.T) {
		r := newDeliveryRouting(t)
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 1, noJobs: true})
		run := r.run()
		_, err := r.engine(r.q, r.q).WorkerDispatch(within(t), run, r.job)
		require.ErrorIs(t, err, ErrNoWorkerForJob)
		assert.Empty(t, r.tasks(run.ID))
		assert.Empty(t, w.taskIDs())
	})
}
