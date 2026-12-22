package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// A stream whose worker reads nothing keeps its send queue full. The dispatches that wait for room must end
// with the stream: their runs were sent to no worker, so they spend no attempt and wait for no timeout.
func TestWorkerDispatchFullSendQueue(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		end  func(r *ConnectionRegistry, results *ResultChannelRegistry, w *ConnectedWorker)
		// closedFirst is a cleanup of the ended stream that closed the task and moved the run.
		closedFirst bool
		want        error
		withdrawn   int
		// slots is what the stream has free of its 4. One that has ended is owed nothing.
		slots int32
	}{
		{
			name: "WRK-059 a stream that is lost", want: ErrCallNotSent, withdrawn: 1, slots: 3,
			end: func(_ *ConnectionRegistry, _ *ResultChannelRegistry, w *ConnectedWorker) { w.handoff.lose() },
		},
		{
			name: "WRK-059 a stream that drains", want: ErrNoWorkerForQueue, withdrawn: 1, slots: 4,
			end: func(_ *ConnectionRegistry, _ *ResultChannelRegistry, w *ConnectedWorker) { w.handoff.drain() },
		},
		{
			name: "WRK-059 a stream whose cleanup requeued the run", want: ErrWorkerTaskRequeued, closedFirst: true, withdrawn: 1, slots: 3,
			end: func(_ *ConnectionRegistry, results *ResultChannelRegistry, _ *ConnectedWorker) {
				results.AbortWorker("proj-a", "w1")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			registry, results := NewConnectionRegistry(), NewResultChannelRegistry()
			queries := &supersedeDispatchQueries{fakeWorkerDispatchQueries: newFakeWorkerDispatchQueries(), requeued: make(chan string, 1)}
			queries.closedFirst = tc.closedFirst
			registerDispatchTestWorker(t, registry, make(chan *workerv1.ServerMessage))
			registry.mu.RLock()
			worker := registry.workers[workerRegistryKey("proj-a", "w1")]
			registry.mu.RUnlock()
			dispatcher := &WorkerDispatcher{registry: registry, queries: queries, jwtSigningKey: "test-jwt-key", resultChannels: results}

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			ended := make(chan error, 1)
			wg := tasks.New(t)
			defer wg.Wait()
			wg.Go(func() {
				_, err := dispatcher.WorkerDispatch(ctx,
					&domain.JobRun{ID: "run-1", ProjectID: "proj-a", Attempt: 1},
					&domain.Job{ID: "job-1", ProjectID: "proj-a", Slug: "job", Queue: "q"})
				ended <- err
			})
			require.Eventually(t, func() bool { return results.waits("proj-a", "w1") }, 5*time.Second, time.Millisecond)

			tc.end(registry, results, worker)

			select {
			case err := <-ended:
				require.ErrorIs(t, err, tc.want)
			case <-time.After(3 * time.Second):
				cancel()
				require.FailNow(t, "the dispatch waits for room on a stream that has ended")
			}
			queries.mu.Lock()
			assert.Len(t, queries.withdrawn, tc.withdrawn, "the run is not charged for the call")
			queries.mu.Unlock()
			registry.mu.RLock()
			assert.Equal(t, tc.slots, worker.SlotsAvailable)
			registry.mu.RUnlock()
		})
	}
}
