package grpc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	workerv1 "strait/internal/api/grpc/proto/workerv1"
	"strait/internal/domain"
)

// dispatchOneRun hands one run to a registered worker, delivers its result with deliver, and
// returns what the dispatcher answered and how many times it marked the result received.
func dispatchOneRun(t *testing.T, deliver func(rc *ResultChannelRegistry, result *workerv1.TaskResult)) (*WorkerTaskResult, int) {
	t.Helper()
	registry := NewConnectionRegistry()
	sendCh := make(chan *workerv1.ServerMessage, 32)
	registerDispatchTestWorker(t, registry, sendCh)
	resultChannels := NewResultChannelRegistry()
	queries := newFakeWorkerDispatchQueries()
	d := &WorkerDispatcher{jwtSigningKey: "test-jwt-key", registry: registry, queries: queries, resultChannels: resultChannels}

	run := &domain.JobRun{ID: "run-1", ProjectID: "proj-a", JobID: "job-1", Payload: []byte(`{"ok":true}`)}
	job := &domain.Job{ID: "job-1", Queue: "q", Slug: "my-job", TimeoutSecs: 30}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type outcome struct {
		out any
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		out, err := d.WorkerDispatch(ctx, run, job)
		done <- outcome{out: out, err: err}
	}()

	var assignment *workerv1.TaskAssignment
	select {
	case msg := <-sendCh:
		assignment = msg.GetPayload().(*workerv1.ServerMessage_TaskAssignment).TaskAssignment
	case <-ctx.Done():
		require.Fail(t, "timed out waiting for the task assignment")
	}
	deliver(resultChannels, &workerv1.TaskResult{
		RunId: "run-1", Status: "success", OutputJson: []byte(`{"ok":true}`),
		AssignmentId: assignment.GetAssignmentId(), Attempt: assignment.GetAttempt(),
	})

	select {
	case got := <-done:
		require.NoError(t, got.err)
		wrapped, ok := got.out.(*WorkerTaskResult)
		require.True(t, ok)
		queries.mu.Lock()
		defer queries.mu.Unlock()
		return wrapped, queries.markCalls
	case <-ctx.Done():
		require.Fail(t, "timed out waiting for the dispatch")
	}
	return nil, 0
}

// A result that the stream handler stored durably with the assignment is not marked a second time
// by the dispatcher: the handoff already set result_received in the same statement that checked
// the assignment, so a second statement per run only repeated it.
func TestWorkerDispatch_AResultHandedOffDurablyIsNotMarkedAgain(t *testing.T) {
	t.Parallel()
	var handedOff int
	wrapped, marks := dispatchOneRun(t, func(rc *ResultChannelRegistry, result *workerv1.TaskResult) {
		sent, err := rc.SendAfterHandoff("run-1", "proj-a", "w1", result, func() (bool, error) {
			handedOff++
			return true, nil
		})
		require.NoError(t, err)
		require.True(t, sent)
	})
	assert.Equal(t, 1, handedOff)
	assert.Equal(t, 0, marks, "the dispatcher repeated a write the handoff made")
	assert.Equal(t, "success", wrapped.Result.GetStatus())
}

// A result that reached the channel without the durable handoff is still marked by the dispatcher,
// so the executor never finalizes a run whose assignment is not recorded as answered.
func TestWorkerDispatch_AResultWithoutAHandoffIsMarkedByTheDispatcher(t *testing.T) {
	t.Parallel()
	wrapped, marks := dispatchOneRun(t, func(rc *ResultChannelRegistry, result *workerv1.TaskResult) {
		require.True(t, rc.Send("run-1", "proj-a", "w1", result))
	})
	assert.Equal(t, 1, marks)
	assert.Equal(t, "success", wrapped.Result.GetStatus())
}

// A handoff that did not store the result delivers nothing, so nothing is skipped.
func TestWorkerDispatch_AHandoffThatStoredNothingDeliversNothing(t *testing.T) {
	t.Parallel()
	registry := NewResultChannelRegistry()
	ch, ok := registry.TryRegister("run-1", "proj-a", "w1", "assignment-1", 1)
	require.True(t, ok)
	result := &workerv1.TaskResult{RunId: "run-1", AssignmentId: "assignment-1", Attempt: 1}
	sent, err := registry.SendAfterHandoff("run-1", "proj-a", "w1", result, func() (bool, error) { return false, nil })
	require.NoError(t, err)
	assert.False(t, sent)
	assert.Empty(t, ch)
	assert.False(t, registry.resultIsDurable("run-1", "assignment-1"))
}
