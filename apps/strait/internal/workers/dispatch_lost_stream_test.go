package workers

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/workers/proto/workerv1"
)

// flakyRequeues fails the first requeue.
type flakyRequeues struct {
	*supersedeDispatchQueries

	failed bool
}

func (q *flakyRequeues) RequeueOpenWorkerTask(ctx context.Context, workerID, projectID, taskID, reason string) (int64, error) {
	if !q.failed {
		q.failed = true
		return 0, errors.New("the database is away")
	}
	return q.supersedeDispatchQueries.RequeueOpenWorkerTask(ctx, workerID, projectID, taskID, reason)
}

// A stream closed because a result could not be stored leaves its assignments
// open: the worker has a while to report them before they run again.
func TestWorkerDispatchLostStream(t *testing.T) {
	t.Parallel()

	outcome := func(t *testing.T, call supersedeCall) supersedeOutcome {
		t.Helper()
		select {
		case got := <-call.outcome:
			return got
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the dispatch kept waiting on the lost stream")
			return supersedeOutcome{}
		}
	}

	t.Run("WRK-198 a sent assignment is answered by the worker that came back", func(t *testing.T) {
		t.Parallel()
		call := startSupersedeDispatch(t)
		require.True(t, call.handoff.claim(call.message))

		call.handoff.lose()
		require.True(t, deliverResult(call.results, "run-1", "proj-a", "w1", &workerv1.TaskResult{
			RunId: "run-1", Status: "success", AssignmentId: call.assignment.GetAssignmentId(), Attempt: 1,
		}))

		got := outcome(t, call)
		require.NoError(t, got.err)
		assert.Equal(t, call.assignment.GetAssignmentId(), got.result.AssignmentID)
		assert.Empty(t, call.queries.requeued)
	})

	t.Run("WRK-198 a sent assignment nobody answers goes back to the queue", func(t *testing.T) {
		t.Parallel()
		call := startSupersedeDispatch(t, func(d *WorkerDispatcher) {
			d.lostStreamGrace = 20 * time.Millisecond
			queries, ok := d.queries.(*supersedeDispatchQueries)
			require.True(t, ok)
			d.queries = &flakyRequeues{supersedeDispatchQueries: queries}
		})
		require.True(t, call.handoff.claim(call.message))

		call.handoff.lose()

		require.ErrorIs(t, outcome(t, call).err, ErrWorkerTaskRequeued)
		assert.Equal(t, call.assignment.GetAssignmentId(), <-call.queries.requeued)
		assert.Equal(t, "run-1", <-call.ready.enqueued)
	})

	t.Run("WRK-264 a call its worker came back with and still runs stays with it", func(t *testing.T) {
		t.Parallel()
		call := startSupersedeDispatch(t, func(d *WorkerDispatcher) { d.lostStreamGrace = 100 * time.Millisecond })
		require.True(t, call.handoff.claim(call.message))
		call.handoff.lose()
		back := &ConnectedWorker{
			WorkerID: "w1", ProjectID: "proj-a", APIKeyID: "key-1", Queues: []string{"q"}, SlotsTotal: 1,
			SendCh:   make(chan *workerv1.ServerMessage, 1),
			reported: map[string]struct{}{call.assignment.GetAssignmentId(): {}},
		}
		require.NoError(t, call.registry.Register(back))

		select {
		case got := <-call.outcome:
			require.Fail(t, "the call was taken from the worker that runs it", "error: %v", got.err)
		case <-time.After(400 * time.Millisecond):
		}
		assert.Empty(t, call.queries.requeued)

		require.True(t, call.registry.Deregister(back.WorkerID, back.regToken))
		require.ErrorIs(t, outcome(t, call).err, ErrWorkerTaskRequeued, "the worker went away again")
	})

	t.Run("WRK-198 an unsent assignment goes back at once", func(t *testing.T) {
		t.Parallel()
		call := startSupersedeDispatch(t)

		call.handoff.lose()

		require.ErrorIs(t, outcome(t, call).err, ErrWorkerTaskRequeued)
		assert.False(t, call.handoff.claim(call.message), "the lost stream must not send it")
	})
}
