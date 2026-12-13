//go:build integration

package workers

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// confirmations returns, for each confirmation the worker got, how many assignments came before it.
func (w *fakeWorker) confirmations() []int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]int(nil), w.confirmed...)
}

func (w *fakeWorker) waitConfirmed(n int) {
	w.t.Helper()
	require.Eventually(w.t, func() bool { return len(w.confirmations()) >= n }, 10*time.Second, time.Millisecond,
		"the gateway did not confirm")
}

func TestDrainConfirmation(t *testing.T) {
	for name, start := range planes {
		t.Run("WRK-113 no call follows the confirmation while runs keep coming, "+name, func(t *testing.T) {
			p := start(t)
			w := p.gateway.connect("w1", workerOptions{slots: 8, work: time.Millisecond})
			const runs = 200
			claimed := make([]*domain.JobRun, runs)
			for i := range claimed {
				claimed[i] = p.run()
			}
			ctx := within(t)
			var next atomic.Int64
			var senders conc.WaitGroup
			for range 6 {
				senders.Go(func() {
					for {
						i := int(next.Add(1)) - 1
						if i >= runs {
							return
						}
						got, err := p.send(ctx, claimed[i], p.job)
						if err != nil {
							// Either says that the worker did not get the call, so no attempt is spent.
							assert.True(t, errors.Is(err, ErrNoWorkerForQueue) || errors.Is(err, ErrWorkerTaskRequeued), "%v", err)
							return
						}
						assert.True(t, got.Succeeded())
					}
				})
			}
			w.waitFor(20)
			w.askToDrain()
			w.waitConfirmed(1)
			senders.Wait()
			require.Less(t, int(next.Load()), runs, "runs were still coming when the worker asked")

			if p.gateway.id != "" {
				late := p.addressed(1, "w1", p.gateway.id, "e")[0]
				p.notify(GatewayChannel(p.gateway.id))
				require.Eventually(t, func() bool { return p.tasks(late.RunID)[0].Declined }, 10*time.Second, time.Millisecond)
			}
			w.askToDrain()
			w.waitConfirmed(2)
			sent := len(w.assignments())
			assert.Equal(t, []int{sent, sent}, w.confirmations(), "an assignment came after the confirmation")
		})

		t.Run("WRK-113 the confirmation does not wait for the calls the worker has, "+name, func(t *testing.T) {
			p := start(t)
			got := p.dispatch(func(a *workerv1.TaskAssignment) {
				p.worker.askToDrain()
				p.worker.waitConfirmed(1)
				p.worker.sendResult(result(a, []byte(`{"ok":true}`)))
			})
			assert.True(t, got.Succeeded())
			assert.Equal(t, []int{1}, p.worker.confirmations())
		})

		t.Run("WRK-113 a worker that leaves while its server shuts down is confirmed too, "+name, func(t *testing.T) {
			p := start(t)
			got := p.dispatch(func(a *workerv1.TaskAssignment) {
				p.gateway.server.registry.startDrain()
				p.worker.askToDrain()
				p.worker.waitConfirmed(1)
				p.worker.sendResult(result(a, []byte(`{"ok":true}`)))
			})
			assert.True(t, got.Succeeded())
		})
	}

	t.Run("WRK-113 a stream that ends during a claim spends no attempt of the task that was claimed", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		w := g.connect("w1", workerOptions{slots: 1, work: neverAnswers})

		// The claim of a pass, made here so that the stream ends before the task is queued or declined.
		g.server.delivery.claiming.Lock()
		task := r.addressed(1, "w1", "g1", "e")[0]
		claimed, err := r.q.ClaimGatewayTasks(within(t), taskRoutingScope, "g1", deliveryBatch)
		if err == nil {
			w.leave()
			require.Eventually(t, func() bool { return len(g.server.registry.Snapshot()) == 0 }, 10*time.Second, time.Millisecond)
			time.Sleep(300 * time.Millisecond)
			g.server.delivery.decline(within(t), []string{task.ID})
		}
		g.server.delivery.claiming.Unlock()
		require.NoError(t, err)
		require.Len(t, claimed, 1)

		require.Eventually(t, func() bool { return r.workerRow("w1").Status == "offline" }, 10*time.Second, time.Millisecond)
		assert.True(t, r.tasks(task.RunID)[0].Declined, "the engine would take the task for one the worker lost")
	})
}
