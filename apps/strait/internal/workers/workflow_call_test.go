package workers

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func servingWorker(id, codeVersion string, workflows ...string) *ConnectedWorker {
	w := makeWorker(id, "proj-a", "key-a", []string{"default"}, 2)
	w.CodeVersion = codeVersion
	w.Workflows = make(map[string]struct{}, len(workflows))
	for _, slug := range workflows {
		w.Workflows[slug] = struct{}{}
	}
	return w
}

func workflowRoute(workflow, codeVersion string) Route {
	return Route{
		ProjectID: "proj-a", Queue: "default",
		Workflow: workflow, CodeVersion: codeVersion,
	}
}

// DISP-008: the call of a workflow run is reserved only on a worker that serves the workflow in the code
// version of the run. A queue with room only on other workers answers ErrNoWorkerForJob, which costs the run
// no attempt.
func TestReserveRoute_WorkflowNeedsItsCodeVersion_DISP008(t *testing.T) {
	t.Parallel()
	r := NewConnectionRegistry()
	require.NoError(t, r.Register(servingWorker("old", "v1", "checkout")))
	require.NoError(t, r.Register(servingWorker("new", "v2", "checkout", "refund")))
	require.NoError(t, r.Register(servingWorker("jobs", "")))

	for range 3 {
		reserved, err := r.reserveRoute(workflowRoute("checkout", "v2"))
		require.NoError(t, err)
		assert.Equal(t, "new", reserved.workerID)
		r.IncrementProjectSlots("proj-a", reserved.workerID)
	}
	reserved, err := r.reserveRoute(workflowRoute("checkout", "v1"))
	require.NoError(t, err)
	assert.Equal(t, "old", reserved.workerID)
	r.IncrementProjectSlots("proj-a", reserved.workerID)

	_, err = r.reserveRoute(workflowRoute("checkout", "v3"))
	require.ErrorIs(t, err, ErrNoWorkerForJob)
	_, err = r.reserveRoute(workflowRoute("refund", "v1"))
	require.ErrorIs(t, err, ErrNoWorkerForJob)
	_, err = r.reserveRoute(workflowRoute("unknown", "v2"))
	require.ErrorIs(t, err, ErrNoWorkerForJob)
}

// The selector of a node with no stream of the worker reads the worker's row: the same rule holds there.
func TestRouteTakesRow_WorkflowNeedsItsCodeVersion(t *testing.T) {
	t.Parallel()
	row := &store.RoutableWorker{CodeVersion: "v2", WorkflowSlugs: []string{"checkout", "refund"}}
	assert.True(t, workflowRoute("checkout", "v2").takesRow(row))
	assert.False(t, workflowRoute("checkout", "v1").takesRow(row))
	assert.False(t, workflowRoute("invoice", "v2").takesRow(row))
	assert.False(t, workflowRoute("checkout", "v2").takesRow(&store.RoutableWorker{JobSlugs: []string{"checkout"}}),
		"a job of the same slug is not the workflow")
	assert.True(t, Route{JobSlug: "send"}.takesRow(&store.RoutableWorker{JobSlugs: []string{"send"}}))
}

// blockingSaver holds every save until release closes.
type blockingSaver struct {
	started chan int64
	release chan struct{}
}

func (b *blockingSaver) SaveStreamSteps(_ context.Context, _, _, _, _ string, msg *workerv1.StepSave) *workerv1.StepSaveReply {
	b.started <- msg.GetSaveId()
	<-b.release
	return &workerv1.StepSaveReply{RunId: msg.GetRunId(), SaveId: msg.GetSaveId()}
}

func stepSaveReply(t *testing.T, sent <-chan *workerv1.ServerMessage) *workerv1.StepSaveReply {
	t.Helper()
	select {
	case msg := <-sent:
		reply := msg.GetStepSaveReply()
		require.NotNil(t, reply)
		return reply
	case <-time.After(5 * time.Second):
		require.FailNow(t, "no step save reply")
		return nil
	}
}

// A step save is written beside the receive loop: the loop goes on while the save waits for its locks,
// a save that finds no room on the node is answered rate_limited with retry_after_ms and nothing is written,
// and a result of the run waits for the saves of its run before it is handled.
func TestStartStepSave_OffTheReceiveLoop_WRK278(t *testing.T) {
	t.Parallel()
	registry := NewConnectionRegistry()
	w := makeWorker("w1", "proj-a", "key-a", []string{"default"}, 2)
	sent := make(chan *workerv1.ServerMessage, 8)
	w.SendCh = sent
	require.NoError(t, registry.Register(w))
	saver := &blockingSaver{started: make(chan int64, 4), release: make(chan struct{})}
	svc := &workerService{registry: registry, stepSaver: saver, stepSaveWrites: make(chan struct{}, 1)}
	saves := newStreamSaves()
	loops := tasks.New(t)
	streamErr := make(chan error, 1)
	const runID = "run_0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59"

	// The first save is taken and blocks in the saver; startStepSave has returned, so the loop reads on.
	svc.startStepSave(t.Context(), nil, loops, saves, streamErr, "w1", "proj-a", &workerv1.StepSave{RunId: runID, SaveId: 1})
	assert.Equal(t, int64(1), <-saver.started)

	// The node has one write and it is taken: the second save is refused, not queued.
	svc.startStepSave(t.Context(), nil, loops, saves, streamErr, "w1", "proj-a", &workerv1.StepSave{RunId: runID, SaveId: 2})
	busy := stepSaveReply(t, sent)
	assert.Equal(t, int64(2), busy.GetSaveId())
	assert.Equal(t, stepSaveCodeRateLimited, busy.GetError().GetCode())
	assert.GreaterOrEqual(t, busy.GetError().GetRetryAfterMs(), int64(stepSaveBusyRetryMs))
	assert.Less(t, busy.GetError().GetRetryAfterMs(), int64(2*stepSaveBusyRetryMs), "the delay has a random part of at most as much again")

	// A result of the run waits for the save that is being written.
	waited := make(chan struct{})
	loops.Go(func() {
		saves.wait(internalRunID(runID))
		close(waited)
	})
	select {
	case <-waited:
		require.FailNow(t, "the result did not wait for the save of its run")
	case <-time.After(50 * time.Millisecond):
	}
	close(saver.release)
	done := stepSaveReply(t, sent)
	assert.Equal(t, int64(1), done.GetSaveId())
	assert.Nil(t, done.GetError())
	<-waited
	loops.Wait()
	assert.Empty(t, streamErr)
}

// A result of a run whose save is being written is parked in its own handler until the save ends, and the receive
// loop reads on meanwhile: a save of another run that comes after the result starts while the first save still
// holds. Before, the loop itself waited for the save, up to stepSaveWaitLimit, and read nothing else.
func TestRecvLoop_ResultParkedBehindSaveOfItsRun_WRK278(t *testing.T) {
	t.Parallel()
	registry := NewConnectionRegistry()
	w := makeWorker("w1", "proj-a", "key-a", []string{"default"}, 2)
	sent := make(chan *workerv1.ServerMessage, 8)
	w.SendCh = sent
	require.NoError(t, registry.Register(w))
	saver := &blockingSaver{started: make(chan int64, 4), release: make(chan struct{})}
	svc := &workerService{
		registry: registry, stepSaver: saver,
		stepSaveWrites: make(chan struct{}, 4), resultWrites: make(chan struct{}, 1),
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream := newUnitWorkerStream(ctx)
	streamErr := make(chan error, 2)
	loops := tasks.New(t)
	svc.startWorkerRecvLoop(ctx, &streamHandlerGate{}, loops, streamErr, stream, "w1", "proj-a", newWorkerStreamGuard(nil))

	const run, other = "run_0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a59", "run_0190f4d4-7c2a-7b7e-9a4e-6f1d2c3b4a60"
	stream.recvCh <- &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_StepSave{StepSave: &workerv1.StepSave{RunId: run, SaveId: 1}}}
	assert.Equal(t, int64(1), <-saver.started)
	stream.recvCh <- &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{RunId: run}}}
	stream.recvCh <- &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_StepSave{StepSave: &workerv1.StepSave{RunId: other, SaveId: 2}}}
	select {
	case id := <-saver.started:
		assert.Equal(t, int64(2), id, "the loop read past the parked result")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the receive loop waited for the save of the result's run")
	}
	close(saver.release)
	close(stream.recvCh)
	require.ErrorIs(t, requireLoopErr(t, streamErr), io.EOF)
	loops.Wait()
}

// A stream writes at most maxStreamStepSaves saves at once, as many as one call may have without an answer.
func TestStreamSaves_BoundedPerStream(t *testing.T) {
	t.Parallel()
	saves := newStreamSaves()
	ends := make([]func(), 0, maxStreamStepSaves)
	for range maxStreamStepSaves {
		end, ok := saves.begin("run")
		require.True(t, ok)
		ends = append(ends, end)
	}
	_, ok := saves.begin("other")
	assert.False(t, ok, "every slot of the stream is taken")

	ends[0]()
	ends[0]() // ending a save twice gives back one slot
	end, ok := saves.begin("other")
	require.True(t, ok)
	_, ok = saves.begin("other")
	assert.False(t, ok)

	end()
	saves.wait("other") // no save of the run is left: wait returns at once
	for _, end := range ends[1:] {
		end()
	}
	saves.wait("run")
}
