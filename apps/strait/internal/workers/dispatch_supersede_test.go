package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

type supersedeDispatchQueries struct {
	*fakeWorkerDispatchQueries

	requeued chan string
}

func (q *supersedeDispatchQueries) RequeueOpenWorkerTask(_ context.Context, _, _, taskID, _ string) (int64, error) {
	q.requeued <- taskID
	return 1, nil
}

func (q *supersedeDispatchQueries) GetRunsByIDs(_ context.Context, ids []string) (map[string]*domain.JobRun, error) {
	runs := make(map[string]*domain.JobRun, len(ids))
	for _, id := range ids {
		runs[id] = &domain.JobRun{ID: id, ProjectID: "proj-a", Status: domain.RunStateQueued}
	}
	return runs, nil
}

type supersedeReadyRuns struct{ enqueued chan string }

func (r supersedeReadyRuns) EnqueueExisting(_ context.Context, run *domain.JobRun) error {
	r.enqueued <- run.ID
	return nil
}

type supersedeOutcome struct {
	result *workertask.Result
	err    error
}

type supersedeCall struct {
	registry   *ConnectionRegistry
	results    *ResultChannelRegistry
	queries    *supersedeDispatchQueries
	ready      supersedeReadyRuns
	handoff    *streamHandoff
	message    *workerv1.ServerMessage
	assignment *workerv1.TaskAssignment
	outcome    <-chan supersedeOutcome
}

// startSupersedeDispatch dispatches one run and returns once its assignment is
// queued on the worker's stream, before the stream has sent it.
func startSupersedeDispatch(t *testing.T, opts ...func(*WorkerDispatcher)) supersedeCall {
	t.Helper()
	registry := NewConnectionRegistry()
	results := NewResultChannelRegistry()
	queries := &supersedeDispatchQueries{
		fakeWorkerDispatchQueries: newFakeWorkerDispatchQueries(),
		requeued:                  make(chan string, 1),
	}
	ready := supersedeReadyRuns{enqueued: make(chan string, 1)}
	sendCh := make(chan *workerv1.ServerMessage, 1)
	registerDispatchTestWorker(t, registry, sendCh)
	reserved, err := registry.reserveStream("proj-a", "q", "", "")
	require.NoError(t, err)
	handoff := reserved.handoff

	dispatcher := &WorkerDispatcher{
		registry:       registry,
		queries:        queries,
		jwtSigningKey:  "test-jwt-key",
		resultChannels: results,
		readyRunQueue:  ready,
	}
	for _, opt := range opts {
		opt(dispatcher)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	outcome := make(chan supersedeOutcome, 1)
	wg := tasks.New(t)
	wg.Go(func() {
		result, err := dispatcher.WorkerDispatch(ctx,
			&domain.JobRun{ID: "run-1", ProjectID: "proj-a", Attempt: 1},
			&domain.Job{ID: "job-1", ProjectID: "proj-a", Slug: "job", Queue: "q"},
		)
		outcome <- supersedeOutcome{result: result, err: err}
	})
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	var message *workerv1.ServerMessage
	select {
	case message = <-sendCh:
	case <-ctx.Done():
		require.FailNow(t, "the assignment was never queued")
	}
	return supersedeCall{
		registry:   registry,
		results:    results,
		queries:    queries,
		ready:      ready,
		handoff:    handoff,
		message:    message,
		assignment: message.GetTaskAssignment(),
		outcome:    outcome,
	}
}

func reconnectSupersedeWorker(t *testing.T, registry *ConnectionRegistry) chan *workerv1.ServerMessage {
	t.Helper()
	sendCh := make(chan *workerv1.ServerMessage, 1)
	registerDispatchTestWorker(t, registry, sendCh)
	return sendCh
}

// A reconnect replaces the worker's stream. Calls go to the newest stream only,
// and a call the replaced stream never sent goes back to the queue instead of
// waiting out its timeout.
func TestWorkerDispatchReplacedStream(t *testing.T) {
	t.Parallel()

	t.Run("DUR-046 an unsent assignment is requeued and never sent", func(t *testing.T) {
		t.Parallel()

		call := startSupersedeDispatch(t)

		reconnectSupersedeWorker(t, call.registry)

		select {
		case got := <-call.outcome:
			require.ErrorIs(t, got.err, ErrWorkerTaskRequeued)
			assert.Nil(t, got.result)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the dispatch kept waiting on the replaced stream")
		}
		assert.Equal(t, call.assignment.GetAssignmentId(), <-call.queries.requeued)
		assert.Equal(t, "run-1", <-call.ready.enqueued)
		assert.False(t, call.handoff.claim(call.message), "the replaced stream must not send it")
	})

	t.Run("DUR-046 a sent assignment stays open for its result", func(t *testing.T) {
		t.Parallel()

		call := startSupersedeDispatch(t)
		require.True(t, call.handoff.claim(call.message))

		reconnectSupersedeWorker(t, call.registry)
		require.True(t, deliverResult(call.results, "run-1", "proj-a", "w1", &workerv1.TaskResult{
			RunId:        "run-1",
			Status:       "success",
			AssignmentId: call.assignment.GetAssignmentId(),
			Attempt:      1,
		}))

		select {
		case got := <-call.outcome:
			require.NoError(t, got.err)
			require.Equal(t, call.assignment.GetAssignmentId(), got.result.AssignmentID)
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the sent assignment was not answered")
		}
		assert.Empty(t, call.queries.requeued)
	})

	t.Run("DUR-046 new calls go to the newest stream only", func(t *testing.T) {
		t.Parallel()

		registry := NewConnectionRegistry()
		stale := make(chan *workerv1.ServerMessage, 1)
		registerDispatchTestWorker(t, registry, stale)
		fresh := reconnectSupersedeWorker(t, registry)

		for range 4 {
			reserved, err := registry.reserveStream("proj-a", "q", "", "")
			require.NoError(t, err)
			sendCh := reserved.sendCh
			var want chan<- *workerv1.ServerMessage = fresh
			assert.Equal(t, want, sendCh)
		}
	})
}
