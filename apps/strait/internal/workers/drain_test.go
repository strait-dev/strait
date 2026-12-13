package workers

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func drainingServer(t *testing.T, s *scriptedDeliveries) (*Server, taskStream) {
	t.Helper()
	d, stream, _ := newScriptedDelivery(t, s, 3, 8)
	return &Server{
		registry: d.registry, delivery: d, streams: newStreamCount(), resultChannels: NewResultChannelRegistry(),
		liveness: newWorkerLiveness(d.registry, &recordingLivenessStore{}, nil, time.Minute, time.Second),
	}, stream
}

func isFinished(w *ConnectedWorker) bool {
	select {
	case <-w.ending.finished():
		return true
	default:
		return false
	}
}

func TestDrainStopsNewCalls(t *testing.T) {
	t.Parallel()

	t.Run("WRK-109 a queued task is given back only once engines know that the workers are out of service", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{
			claims:   [][]store.GatewayTask{{gatewayTask("sent"), gatewayTask("queued")}},
			markErrs: []error{errors.New("connection reset")},
		}
		srv, stream := drainingServer(t, s)
		srv.delivery.pass(t.Context(), false)
		assert.Equal(t, "sent", stream.send(t))

		srv.takeOutOfService(t.Context())
		assert.Equal(t, []string{"mark", "decline", "give back"}, s.steps, "a mark that failed is made again first")
		assert.Equal(t, []string{"queued"}, s.declined)
		assert.False(t, stream.handoff.claim(<-stream.sent), "the task that was given back is never sent")
		assert.True(t, stream.handoff.claim(cancelMessage("r", "sent", cancelReasonStopped)), "a cancel still goes out")
	})

	t.Run("WRK-109 a draining gateway claims nothing and gives back what is addressed to it", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{claims: [][]store.GatewayTask{{gatewayTask("late")}}}
		srv, stream := drainingServer(t, s)
		srv.registry.startDrain()
		srv.delivery.pass(t.Context(), true)
		assert.Empty(t, s.steps, "before the mark the engine would choose this gateway again")
		srv.delivery.startGivingBack()
		srv.delivery.pass(t.Context(), false)
		assert.Equal(t, []string{"give back"}, s.steps)
		assert.Len(t, s.claims, 1, "no claim")
		assert.Empty(t, stream.sent)
	})

	t.Run("WRK-109 a cancel reaches the worker of a draining gateway", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{
			claims:  [][]store.GatewayTask{{gatewayTask("a")}},
			cancels: []store.GatewayCancel{{TaskID: "a", RunID: "r", WorkerID: "w1", ProjectID: taskProject}},
		}
		srv, stream := drainingServer(t, s)
		srv.delivery.pass(t.Context(), false)
		stream.send(t)
		srv.takeOutOfService(t.Context())
		srv.delivery.pass(t.Context(), false)
		assert.Equal(t, "a", (<-stream.sent).GetCancelTask().GetAssignmentId())
		assert.Equal(t, []string{"a"}, s.finished)
	})

	t.Run("WRK-109 the workers are marked after the writes of their rows that began before the drain", func(t *testing.T) {
		t.Parallel()
		s := &scriptedDeliveries{}
		srv, _ := drainingServer(t, s)
		registering, written := make(chan struct{}), make(chan struct{})
		var wg conc.WaitGroup
		wg.Go(func() {
			_ = srv.registry.writeRow(func() error {
				close(registering)
				<-written
				return nil
			})
		})
		<-registering
		flushing := &recordingLivenessStore{flushing: make(chan struct{}), release: make(chan struct{})}
		srv.liveness.store = flushing
		wg.Go(func() { srv.liveness.flush(t.Context(), time.Now().Add(time.Hour)) })
		<-flushing.flushing

		done := make(chan struct{})
		wg.Go(func() {
			srv.takeOutOfService(t.Context())
			close(done)
		})
		require.Eventually(t, srv.registry.isDraining, 5*time.Second, time.Millisecond)
		close(written)
		select {
		case <-done:
			require.Fail(t, "the workers were marked while a flush was writing")
		case <-time.After(50 * time.Millisecond):
		}
		close(flushing.release)
		<-done
		wg.Wait()
		assert.Equal(t, []string{"mark", "give back"}, s.steps[:2])
	})

	t.Run("WRK-109 no worker registers and no stream opens in a drain", func(t *testing.T) {
		t.Parallel()
		srv, _ := drainingServer(t, &scriptedDeliveries{})
		srv.registry.startDrain()
		err := srv.registry.Register(makeWorker("w2", taskProject, "key", []string{"default"}, 1))
		require.ErrorIs(t, err, errGatewayDraining)
		assert.Equal(t, codes.Unavailable, status.Code(err))
		assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_DRAINING, refusalOf(t, err).GetCode())

		srv.streams.close()
		require.ErrorIs(t, srv.newWorkerService().StreamTasks(newUnitWorkerStream(t.Context())), errGatewayDraining)

		_, err = recvWorkerRegistrationMessage(t.Context(), newUnitWorkerStream(t.Context()), nil, "key", time.Time{}, false,
			defaultRegistrationTimeout, srv.registry.draining)
		require.ErrorIs(t, err, errGatewayDraining, "a stream that has not registered yet does not hold up the drain")
	})

	t.Run("WRK-113 only the worker that asked is taken out of service", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		leaving := connectTasks(t, r, 2, 2, 4)
		other := makeWorker("w2", taskProject, "key", []string{"default"}, 1)
		require.NoError(t, r.Register(other))
		require.NoError(t, deliverTask(r, "a"))
		require.True(t, r.drainStream(leaving.ConnectedWorker))
		assert.False(t, r.drainStream(leaving.ConnectedWorker), "asking again changes nothing")
		require.ErrorIs(t, deliverTask(r, "b"), errNoFreeSlot)
		assert.Equal(t, []string{"a"}, r.takeUnsentOf(leaving.ConnectedWorker))
		id, ok := pickWorker(r, taskProject, "default")
		assert.True(t, ok)
		assert.Equal(t, "w2", id)
	})

	t.Run("WRK-113 a request on a stream the worker has left does not touch its new one", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		old := connectTasks(t, r, 2, 2, 4)
		next := connectTasks(t, r, 2, 2, 4)
		assert.False(t, r.drainStream(old.ConnectedWorker))
		assert.Equal(t, string(domain.WorkerStatusActive), next.Status)
	})
}

// confirmed reports whether the stream owes its worker a confirmation.
func confirmed(w *ConnectedWorker) bool {
	select {
	case <-w.confirm:
		return true
	default:
		return false
	}
}

func TestDrainIsConfirmed(t *testing.T) {
	t.Parallel()
	service := func(t *testing.T) (*workerService, taskStream) {
		t.Helper()
		srv, stream := drainingServer(t, &scriptedDeliveries{})
		return srv.newWorkerService(), stream
	}

	t.Run("WRK-113 a full queue does not hold up the confirmation, and what it holds is not sent", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		worker := connectTasks(t, r, 4, 4, 4)
		for _, id := range []string{"a", "b", "c", "d"} {
			require.NoError(t, deliverTask(r, id))
		}
		require.Equal(t, "a", worker.send(t))
		require.True(t, r.drainStream(worker.ConnectedWorker))
		worker.confirmDrain()
		worker.confirmDrain()

		stream := newUnitWorkerStream(t.Context())
		stream.sentCh = make(chan *workerv1.ServerMessage, 8)
		streamErr := make(chan error, 1)
		var wg conc.WaitGroup
		startWorkerSendLoop(t.Context(), &wg, streamErr, worker.sent, stream, withSendHandoff(worker.handoff),
			withSendFinish(worker.ending.finished()), withSendConfirm(worker.confirm))
		assert.NotNil(t, (<-stream.sentCh).GetDrainConfirmed())
		worker.ending.finish()
		require.ErrorIs(t, requireLoopErr(t, streamErr), errGatewayDraining)
		wg.Wait()
		assert.Empty(t, stream.sentCh, "no assignment, and one confirmation for two requests that came together")
	})

	t.Run("WRK-113 the confirmation is due only once the stream sends no new call", func(t *testing.T) {
		t.Parallel()
		svc, stream := service(t)
		var wg conc.WaitGroup
		svc.registry.mu.Lock() // A call is being handed to the stream.
		wg.Go(func() { svc.drainStream(t.Context(), stream.ConnectedWorker, "deploy") })
		time.Sleep(50 * time.Millisecond)
		early := confirmed(stream.ConnectedWorker)
		svc.registry.mu.Unlock()
		assert.False(t, early)
		require.Eventually(t, func() bool { return confirmed(stream.ConnectedWorker) }, 5*time.Second, time.Millisecond)
		assert.False(t, stream.handoff.claim(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: &workerv1.TaskAssignment{AssignmentId: "a"}}}))
		wg.Wait()
	})

	t.Run("WRK-113 a worker that asks in the drain of its server is confirmed", func(t *testing.T) {
		t.Parallel()
		svc, stream := service(t)
		svc.registry.startDrain()
		svc.drainStream(t.Context(), stream.ConnectedWorker, "deploy")
		assert.True(t, confirmed(stream.ConnectedWorker))
	})

	t.Run("WRK-113 a worker that asks on a stream it has left is confirmed there", func(t *testing.T) {
		t.Parallel()
		svc, old := service(t)
		next := connectTasks(t, svc.registry, 2, 2, 4)
		svc.drainStream(t.Context(), old.ConnectedWorker, "deploy")
		assert.True(t, confirmed(old.ConnectedWorker), "a replaced stream sends no call")
		assert.False(t, confirmed(next.ConnectedWorker))
	})
}

func TestDrainFinishesStreams(t *testing.T) {
	t.Parallel()

	t.Run("WRK-109 a gateway ends a stream once its last answer is stored", func(t *testing.T) {
		t.Parallel()
		srv, stream := drainingServer(t, &scriptedDeliveries{})
		require.NoError(t, deliverTask(srv.registry, "a"))
		stream.send(t)
		srv.registry.startDrain()
		srv.registry.finishStreams(srv.streamIdle)
		assert.False(t, isFinished(stream.ConnectedWorker))
		srv.registry.tellDraining(&workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Drain{Drain: &workerv1.DrainNotice{GraceMs: 7}}})
		srv.registry.tellDraining(&workerv1.ServerMessage{})
		srv.registry.finishStreams(srv.streamIdle)
		assert.False(t, isFinished(stream.ConnectedWorker), "a task is open")
		srv.registry.answered(taskProject, "w1", "a")
		srv.registry.finishStreams(srv.streamIdle)
		assert.True(t, isFinished(stream.ConnectedWorker))
		require.Len(t, stream.sent, 1, "one notice")
		assert.Equal(t, int64(7), (<-stream.sent).GetDrain().GetGraceMs())
	})

	t.Run("WRK-109 a worker that does not read gets the notice when its queue has room", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		stream := connectTasks(t, r, 1, 1, 1)
		require.NoError(t, deliverTask(r, "a"))
		notice := &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Drain{Drain: &workerv1.DrainNotice{}}}
		r.tellDraining(notice)
		assert.False(t, stream.toldDraining)
		<-stream.sent
		r.tellDraining(notice)
		assert.NotNil(t, (<-stream.sent).GetDrain())
	})

	t.Run("WRK-109 an all process waits for the dispatches of its own", func(t *testing.T) {
		t.Parallel()
		srv, stream := drainingServer(t, &scriptedDeliveries{})
		srv.delivery = nil
		stream.toldDraining = true
		_, err := srv.registry.reserveStream(taskProject, "default", "", "")
		require.NoError(t, err)
		assert.False(t, srv.streamIdle(stream.ConnectedWorker), "a dispatch took a slot")
		srv.registry.IncrementProjectSlots(taskProject, "w1")
		_, ok := srv.resultChannels.TryRegister("run", taskProject, "w1", "a", 1)
		require.True(t, ok)
		assert.False(t, srv.streamIdle(stream.ConnectedWorker), "a dispatch waits for an answer")
		srv.resultChannels.DeregisterAssignment("run", "a")
		assert.True(t, srv.streamIdle(stream.ConnectedWorker))
	})

	t.Run("WRK-110 a stream that is ended sends what was queued first", func(t *testing.T) {
		t.Parallel()
		stream := newUnitWorkerStream(t.Context())
		stream.sentCh = make(chan *workerv1.ServerMessage, 4)
		sendCh := make(chan *workerv1.ServerMessage, 4)
		ending := newStreamFinish()
		handoff := newStreamHandoff()
		handoff.drain()
		sendCh <- cancelMessage("r", "a", cancelReasonStopped)
		sendCh <- &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: &workerv1.TaskAssignment{AssignmentId: "b"}}}
		sendCh <- &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_Drain{Drain: &workerv1.DrainNotice{}}}
		ending.finish()
		streamErr := make(chan error, 1)
		var wg conc.WaitGroup
		startWorkerSendLoop(t.Context(), &wg, streamErr, sendCh, stream, withSendHandoff(handoff), withSendFinish(ending.finished()))
		require.ErrorIs(t, requireLoopErr(t, streamErr), errGatewayDraining)
		wg.Wait()
		require.Len(t, stream.sentCh, 2)
		assert.NotNil(t, (<-stream.sentCh).GetCancelTask())
		assert.NotNil(t, (<-stream.sentCh).GetDrain())
	})

	t.Run("WRK-113 a confirmation that is due when the stream is ended is still sent", func(t *testing.T) {
		t.Parallel()
		stream := newUnitWorkerStream(t.Context())
		stream.sentCh = make(chan *workerv1.ServerMessage, 4)
		sendCh := make(chan *workerv1.ServerMessage, 4)
		confirm := make(chan struct{}, 1)
		ending := newStreamFinish()
		sendCh <- cancelMessage("r", "a", cancelReasonStopped)
		confirm <- struct{}{}
		ending.finish()
		streamErr := make(chan error, 1)
		var wg conc.WaitGroup
		startWorkerSendLoop(t.Context(), &wg, streamErr, sendCh, stream, withSendFinish(ending.finished()), withSendConfirm(confirm))
		require.ErrorIs(t, requireLoopErr(t, streamErr), errGatewayDraining)
		wg.Wait()
		require.Len(t, stream.sentCh, 2)
	})

	t.Run("WRK-110 a worker that does not read cannot hold up the end of its stream", func(t *testing.T) {
		t.Parallel()
		ending := newStreamFinish()
		ending.finish()
		start := time.Now()
		require.ErrorIs(t, streamEnd(make(chan error), ending.finished()), errGatewayDraining)
		assert.Less(t, time.Since(start), 2*streamFlushTimeout)
	})

	t.Run("WRK-110 the end of a stream waits for what the receive loop has still to read", func(t *testing.T) {
		t.Parallel()
		gate := &streamHandlerGate{}
		var mu sync.Mutex
		var read time.Time
		var wg conc.WaitGroup
		wg.Go(func() {
			time.Sleep(60 * time.Millisecond) // a message is being handled
			mu.Lock()
			read = time.Now()
			mu.Unlock()
			gate.receiving(true)
		})
		gate.awaitRecvIdle(20*time.Millisecond, 5*time.Second)
		mu.Lock()
		assert.GreaterOrEqual(t, time.Since(read), 20*time.Millisecond)
		mu.Unlock()
		wg.Wait()

		gate.receiving(false)
		start := time.Now()
		gate.awaitRecvIdle(time.Second, 30*time.Millisecond)
		assert.Less(t, time.Since(start), time.Second, "a worker that never stops sending is cut off")
	})
}

func TestDrainEndsWithItsHandlers(t *testing.T) {
	t.Parallel()

	t.Run("WRK-110 the count ends when the last handler returns, and none starts after it is closed", func(t *testing.T) {
		t.Parallel()
		c := newStreamCount()
		require.True(t, c.enter())
		c.close()
		c.close()
		assert.False(t, c.enter())
		select {
		case <-c.ended:
			require.Fail(t, "a handler is running")
		default:
		}
		c.leave()
		<-c.ended
	})
}

func TestDispatchOnADrainingStream(t *testing.T) {
	t.Parallel()

	t.Run("WRK-109 an assignment an all process has not sent goes back to the queue", func(t *testing.T) {
		t.Parallel()
		call := startSupersedeDispatch(t)
		call.registry.startDrain()
		select {
		case got := <-call.outcome:
			require.ErrorIs(t, got.err, ErrNoWorkerForQueue, "which spends no attempt")
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the dispatch kept waiting for a task that is never sent")
		}
		assert.Equal(t, []string{call.assignment.GetAssignmentId()}, call.queries.unsent)
		assert.Equal(t, []store.CallVia{store.CallWorker}, call.queries.withdrawn)
		assert.Empty(t, call.queries.requeued)
		assert.False(t, call.handoff.claim(call.message))
	})

	t.Run("WRK-109 one that the end of the stream gave back first is left to it", func(t *testing.T) {
		t.Parallel()
		call := startSupersedeDispatch(t)
		call.queries.mu.Lock()
		call.queries.closedFirst = true
		call.queries.mu.Unlock()
		call.registry.startDrain()
		select {
		case got := <-call.outcome:
			require.FailNow(t, "the run would be moved twice", "%v", got.err)
		case <-time.After(50 * time.Millisecond):
		}
		call.results.AbortWorker("proj-a", "w1")
		got := <-call.outcome
		require.ErrorIs(t, got.err, ErrWorkerTaskRequeued)
	})

	t.Run("WRK-109 one it has sent is answered on the draining stream", func(t *testing.T) {
		t.Parallel()
		call := startSupersedeDispatch(t)
		require.True(t, call.handoff.claim(call.message))
		call.registry.startDrain()
		select {
		case got := <-call.outcome:
			require.FailNow(t, "the dispatch did not wait for the answer", "%v", got.err)
		case <-time.After(50 * time.Millisecond):
		}
		worker := call.registry.Snapshot()[0]
		require.True(t, deliverResult(call.results, "run-1", "proj-a", worker.WorkerID, &workerv1.TaskResult{
			RunId: "run-1", AssignmentId: call.assignment.GetAssignmentId(), Attempt: 1, Status: "success",
		}))
		got := <-call.outcome
		require.NoError(t, got.err)
		assert.Empty(t, call.queries.requeued)
	})
}

func TestServeDrainsWithoutWorkers(t *testing.T) {
	t.Parallel()

	t.Run("WRK-111 a server with no streams stops at once", func(t *testing.T) {
		t.Parallel()
		srv, err := NewServer(testConfig(), nil, noopPub{})
		require.NoError(t, err)
		srv.background = []func(context.Context){}
		ctx, stop := context.WithCancel(t.Context())
		stop()
		start := time.Now()
		require.NoError(t, srv.Serve(ctx))
		assert.Less(t, time.Since(start), connectionsEndTimeout)
	})
}
