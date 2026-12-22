package workers

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// The assignment of a workflow call carries what every assignment carries: the idempotency key of the run, which
// is the same on a retry, the absolute deadline (the earlier of the call and the run), and the trace context and
// nothing else of the run's metadata (WRK-096).
func TestWorkflowAssignmentCarriesKeyDeadlineAndTrace_WRK096(t *testing.T) {
	t.Parallel()
	const runID = "0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	now := time.Now()
	call, err := proto.Marshal(&workerv1.WorkflowCall{Workflow: "checkout", CodeVersion: "v2", BudgetMs: 1000})
	require.NoError(t, err)

	assign := func(t *testing.T, attempt int, runDeadline *time.Time) *workerv1.TaskAssignment {
		t.Helper()
		run := &domain.JobRun{
			ID: runID, ProjectID: "proj-a", QueueName: "default", Attempt: attempt, ClaimGeneration: 9, DeadlineAt: runDeadline,
			Metadata: map[string]string{domain.RunMetadataTraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "customer": "private"},
		}
		wf, err := newWorkflowTask(&workertask.WorkflowCall{
			Run: run, EnvironmentID: "env", Workflow: "checkout", CodeVersion: "v2", IdempotencyKey: "ik_run",
			Timeout: time.Minute, MaxSteps: 500, Call: call,
		})
		require.NoError(t, err)
		ctx := wf.context(t.Context())
		key, ok := IdempotencyKeyFromContext(ctx)
		require.True(t, ok)
		task := store.GatewayTask{
			ID: "task-1", WorkerID: "w1", RunID: runID, ProjectID: "proj-a", Attempt: attempt,
			Call: withWorkflow(callOf(ctx, wf.run, wf.job, key, now), wf.workflow),
		}
		a, err := assignmentSigner{jwtSigningKey: "key"}.assignment(task, now)
		require.NoError(t, err)
		return a
	}

	t.Run("WRK-096 the key and the trace context are on the call, and no other metadata", func(t *testing.T) {
		t.Parallel()
		a := assign(t, 1, nil)
		assert.Equal(t, "ik_run", a.GetIdempotencyKey())
		assert.Equal(t, map[string]string{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}, a.GetMetadata())
		require.NotNil(t, a.GetDeadline())
		assert.WithinDuration(t, time.Now().Add(time.Minute), a.GetDeadline().AsTime(), 5*time.Second)
	})

	t.Run("WRK-096 the deadline is the earlier of the call and the run", func(t *testing.T) {
		t.Parallel()
		earlier := time.Now().Add(10 * time.Second).UTC().Truncate(time.Millisecond)
		a := assign(t, 1, &earlier)
		assert.True(t, earlier.Equal(a.GetDeadline().AsTime()), "run deadline %s, assignment %s", earlier, a.GetDeadline().AsTime())
	})

	t.Run("WRK-096 a retry carries the same key", func(t *testing.T) {
		t.Parallel()
		first, retry := assign(t, 1, nil), assign(t, 2, nil)
		assert.Equal(t, first.GetIdempotencyKey(), retry.GetIdempotencyKey())
		assert.Equal(t, int32(2), retry.GetAttempt())
	})
}

// A result that arrives while a save of its run is in flight is not handled until that save ends, and is handled
// once it has (WRK-278): the slot the result holds for its write is given back only after its handler ran.
func TestResultHandledAfterTheLastSaveEnds_WRK278(t *testing.T) {
	t.Parallel()
	registry := NewConnectionRegistry()
	w := makeWorker("w1", "proj-a", "key-a", []string{"default"}, 2)
	w.SendCh = make(chan *workerv1.ServerMessage, 8)
	require.NoError(t, registry.Register(w))
	saver := &blockingSaver{started: make(chan int64, 4), release: make(chan struct{})}
	svc := &workerService{
		registry: registry, stepSaver: saver,
		stepSaveWrites: make(chan struct{}, 4), resultWrites: make(chan struct{}, 1),
	}
	ctx := t.Context()
	stream := newUnitWorkerStream(ctx)
	streamErr := make(chan error, 2)
	loops := tasks.New(t)
	svc.startWorkerRecvLoop(ctx, &streamHandlerGate{}, loops, streamErr, stream, "w1", "proj-a", newWorkerStreamGuard(nil))

	const run = "run_0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"
	stream.recvCh <- &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_StepSave{StepSave: &workerv1.StepSave{RunId: run, SaveId: 1}}}
	assert.Equal(t, int64(1), <-saver.started)
	stream.recvCh <- &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{RunId: run, AssignmentId: "a1", Attempt: 1, Status: string(workertask.StatusSuccess)}}}

	require.Eventually(t, func() bool { return len(svc.resultWrites) == 1 }, 5*time.Second, time.Millisecond, "the result is taken and parked")
	assert.Never(t, func() bool { return len(svc.resultWrites) == 0 }, 100*time.Millisecond, time.Millisecond,
		"the result is not handled while the save of its run is in flight")

	close(saver.release)
	require.Eventually(t, func() bool { return len(svc.resultWrites) == 0 }, 5*time.Second, time.Millisecond,
		"the result is handled once the last save of its run has ended")
	close(stream.recvCh)
}
