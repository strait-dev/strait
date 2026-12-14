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

// The handoff stores a result with its assignment before the waiting dispatch sees
// it, and it is the only way in. So the dispatcher writes nothing for a result it
// receives: the assignment closes only when the executor completes it.
func TestWorkerDispatch_ReturnsTheHandedOffResult(t *testing.T) {
	t.Parallel()

	t.Run("WRK-186 a dispatch answered through the handoff writes nothing of its own", func(t *testing.T) {
		t.Parallel()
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

		wg := tasks.New(t)
		defer wg.Wait()
		wg.Go(func() {
			select {
			case msg := <-sendCh:
				assignment := msg.GetTaskAssignment()
				assert.True(t, deliverResult(resultChannels, "run-1", "proj-a", "w1", &workerv1.TaskResult{
					RunId: "run-1", Status: "success", AssignmentId: assignment.GetAssignmentId(), Attempt: assignment.GetAttempt(),
				}))
			case <-ctx.Done():
				assert.Fail(t, "timed out waiting for the task assignment")
			}
		})

		got, err := d.WorkerDispatch(ctx, run, job)

		require.NoError(t, err)
		stored := queries.snapshotTasks()
		require.Len(t, stored, 1)
		assert.Equal(t, stored[0].ID, got.AssignmentID)
		assert.Equal(t, domain.WorkerTaskStatusAssigned, stored[0].Status)
	})
}

// A handoff that did not store the result delivers nothing.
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
}
