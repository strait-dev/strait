//go:build integration

package workers

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// hold locks what the query reads until the returned function is called.
func (r *routing) hold(query string, args ...any) (release func()) {
	r.t.Helper()
	tx, err := r.env.DB.Pool.Begin(context.Background())
	require.NoError(r.t, err)
	rows, err := tx.Query(context.Background(), query+" FOR UPDATE", args...)
	require.NoError(r.t, err)
	locked, err := pgx.CollectRows(rows, pgx.RowTo[int])
	require.NoError(r.t, err)
	require.NotEmpty(r.t, locked, "nothing is locked")
	release = func() { _ = tx.Rollback(context.Background()) }
	r.t.Cleanup(release)
	return release
}

// awaitBlocked returns once a statement of this test's database waits for a lock. Other packages test on
// the same server at the same time.
func (r *routing) awaitBlocked() {
	r.t.Helper()
	require.Eventually(r.t, func() bool {
		var waiting int
		err := r.env.DB.Pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
		return err == nil && waiting > 0
	}, 10*time.Second, 5*time.Millisecond, "no statement waits for a lock")
}

// holdFlush makes the liveness flush of the process of g wait, as one of another worker's row does.
func (g *liveGateway) holdFlush() (release func()) {
	g.r.t.Helper()
	g.connect("a0", workerOptions{slots: 1, jobs: []string{"other"}, work: neverAnswers})
	release = g.r.hold(`SELECT 1 FROM workers WHERE id = 'a0'`)
	g.r.awaitBlocked()
	return release
}

// stillRunning is how a worker reports a call it goes on with.
func stillRunning(a *workerv1.TaskAssignment) *workerv1.InFlightTask {
	return &workerv1.InFlightTask{RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(), Status: inFlightRunning}
}

type dispatchOutcome struct {
	result *workertask.Result
	err    error
}

// dispatched sends the run and returns where its outcome arrives.
func dispatched(t *testing.T, ctx context.Context, d interface {
	WorkerDispatch(ctx context.Context, run *domain.JobRun, job *domain.Job) (*workertask.Result, error)
}, run *domain.JobRun, job *domain.Job,
) <-chan dispatchOutcome {
	t.Helper()
	out := make(chan dispatchOutcome, 1)
	ctx, cancel := context.WithCancel(ctx)
	wg := tasks.New(t)
	wg.Go(func() {
		result, err := d.WorkerDispatch(ctx, run, job)
		out <- dispatchOutcome{result: result, err: err}
	})
	t.Cleanup(func() { cancel(); wg.Wait() })
	return out
}

func awaitOutcome(t *testing.T, out <-chan dispatchOutcome) dispatchOutcome {
	t.Helper()
	select {
	case got := <-out:
		return got
	case <-time.After(15 * time.Second):
		require.FailNow(t, "the dispatch did not end")
		return dispatchOutcome{}
	}
}

func (g *liveGateway) freeSlots(workerID string) int32 {
	for _, w := range g.server.registry.Snapshot() {
		if w.WorkerID == workerID {
			return w.SlotsAvailable
		}
	}
	return -1
}

func (w *fakeWorker) requireStaysConnected(d time.Duration) {
	w.t.Helper()
	select {
	case err := <-w.ended:
		require.FailNow(w.t, "the new stream was closed", "%v", err)
	case <-time.After(d):
	}
}

// The end of a stream is written once the liveness flush under way is over. The worker may have connected
// again by then, and what is left of the old stream must not touch the new one.
func TestLateEndOfAStream(t *testing.T) {
	// The flush interval is two seconds, so a stream that a flush closes is closed by then.
	const twoFlushes = 5 * time.Second

	t.Run("WRK-260 a gateway leaves the stream the worker has opened since alone", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		first := g.connect("w1", workerOptions{slots: 3, work: neverAnswers})
		r.addressed(2, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		sent := first.waitFor(2)
		release := g.holdFlush()

		first.leave()
		time.Sleep(200 * time.Millisecond)
		second := g.connect("w1", workerOptions{
			slots: 3, used: 1, work: neverAnswers, inFlight: []*workerv1.InFlightTask{stillRunning(sent[0])},
		})
		out := dispatched(t, within(t), r.engine(r.q, r.q), r.run(), r.job)
		call := second.waitFor(1)[0]
		release()

		second.requireStaysConnected(twoFlushes)
		assert.Equal(t, workerRowState{GatewayID: "g1", Status: "active", Leased: true, Slots: 3, Jobs: []string{}}, r.workerRow("w1"))
		assert.Equal(t, "assigned", r.tasks(sent[0].GetIdempotencyKey())[0].Status, "the worker reported that it goes on with it")
		assert.Equal(t, "failed", r.tasks(sent[1].GetIdempotencyKey())[0].Status, "the worker did not report it")
		second.answer(call)
		got := awaitOutcome(t, out)
		require.NoError(t, got.err)
		assert.JSONEq(t, `{"by":"w1"}`, string(got.result.Output))
	})

	t.Run("WRK-260 an all process leaves the stream the worker has opened since alone", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("")
		dispatcher := g.server.WorkerDispatcher(testTokenSigningKey)
		first := g.connect("w1", workerOptions{slots: 3, work: neverAnswers})
		kept := dispatched(t, within(t), dispatcher, r.run(), r.job)
		sent := first.waitFor(1)[0]
		release := g.holdFlush()

		first.leave()
		time.Sleep(200 * time.Millisecond)
		second := g.connect("w1", workerOptions{
			slots: 3, used: 1, work: neverAnswers, inFlight: []*workerv1.InFlightTask{stillRunning(sent)},
		})
		fresh := dispatched(t, within(t), dispatcher, r.run(), r.job)
		call := second.waitFor(1)[0]
		release()

		second.requireStaysConnected(time.Second)
		assert.Equal(t, "active", r.workerRow("w1").Status)
		for _, a := range []*workerv1.TaskAssignment{sent, call} {
			second.answer(a)
		}
		for _, out := range []<-chan dispatchOutcome{kept, fresh} {
			got := awaitOutcome(t, out)
			require.NoError(t, got.err)
			assert.JSONEq(t, `{"by":"w1"}`, string(got.result.Output))
		}
		require.Eventually(t, func() bool { return g.freeSlots("w1") == 3 }, 5*time.Second, 5*time.Millisecond)
	})

	// A restart of an all process: the new one has the worker before the old one has ended its stream. Their
	// rows name no gateway, so the gateway does not tell them apart.
	t.Run("WRK-260 an all process leaves the stream the worker opened at the next one alone", func(t *testing.T) {
		r := newDeliveryRouting(t)
		before, after := r.liveGateway(""), r.liveGateway("")
		first := before.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		old := dispatched(t, within(t), before.server.WorkerDispatcher(testTokenSigningKey), r.run(), r.job)
		sent := first.waitFor(1)[0]
		second := after.connect("w1", workerOptions{
			slots: 2, used: 1, work: neverAnswers, inFlight: []*workerv1.InFlightTask{stillRunning(sent)},
		})
		fresh := dispatched(t, within(t), after.server.WorkerDispatcher(testTokenSigningKey), r.run(), r.job)
		call := second.waitFor(1)[0]

		first.leave()
		require.Eventually(t, func() bool { return before.freeSlots("w1") == -1 }, 10*time.Second, 5*time.Millisecond)
		time.Sleep(500 * time.Millisecond)
		assert.Equal(t, "active", r.workerRow("w1").Status)
		assert.True(t, r.workerRow("w1").Leased)
		select {
		case got := <-old:
			require.FailNow(t, "the call the worker goes on with was given up", "%v", got.err)
		default:
		}
		second.answer(call)
		got := awaitOutcome(t, fresh)
		require.NoError(t, got.err)
		assert.JSONEq(t, `{"by":"w1"}`, string(got.result.Output))
	})

	t.Run("WRK-260 a registration that is not stored ends the stream it replaced", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		first := g.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		release := r.hold(`SELECT 1 FROM workers WHERE id = 'w1'`)
		g.tryStream("w1", workerOptions{slots: 2})
		<-first.ended
		// The write of the registration gives up after deliveryStatementTimeout, and the end comes after it.
		time.Sleep(deliveryStatementTimeout + time.Second)
		release()
		require.Eventually(t, func() bool { return r.workerRow("w1").GatewayID == "" }, 10*time.Second, 5*time.Millisecond)
		assert.Equal(t, "draining", r.workerRow("w1").Status, "the worker is expected back")
	})
}

// tryStream registers a worker and reads nothing. The stream ends with the returned function.
func (g *liveGateway) tryStream(workerID string, o workerOptions) (leave context.CancelFunc) {
	t := g.r.t
	t.Helper()
	ctx, cancel := context.WithCancel(g.authenticated(t))
	t.Cleanup(cancel)
	stream, err := g.client.StreamTasks(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
		Registration: &workerv1.WorkerRegistration{
			ProtocolVersion: testProtocolVersion, WorkerId: workerID, Name: workerID, Hostname: "host", SdkVersion: "1.0.0", SdkLanguage: "go",
			Queues: []string{g.r.job.Queue}, SlotsTotal: o.slots, SlotsAvailable: o.slots - o.used, InFlightTasks: o.inFlight,
		},
	}}))
	return cancel
}

// A registration holds tasks from the moment it is in the registry, before the worker is told that it is
// connected. One that is given up has sent none of them.
func TestGivenUpRegistration(t *testing.T) {
	t.Run("WRK-261 the calls queued for a registration that is given up cost no attempt", func(t *testing.T) {
		r := newDeliveryRouting(t)
		r.resultRetryWindow = 200 * time.Millisecond
		g := r.liveGateway("g1")
		first := g.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		reported := r.addressed(1, "w1", "g1", "e")[0]
		r.notify(GatewayChannel("g1"))
		sent := first.waitFor(1)[0]

		release := r.hold(`SELECT 1 FROM worker_tasks WHERE id = $1`, reported.ID)
		done := stillRunning(sent)
		done.Status, done.OutputJson = "completed", []byte(`{}`)
		leave := g.tryStream("w1", workerOptions{slots: 2, inFlight: []*workerv1.InFlightTask{done}})
		<-first.ended
		run := r.run()
		out := dispatched(t, within(t), r.engine(r.q, r.q), run, r.job)
		require.Eventually(t, func() bool {
			rows := r.tasks(run.ID)
			return len(rows) == 1 && rows[0].Delivered
		}, 5*time.Second, time.Millisecond, "the gateway queues the call for the new registration")
		leave()
		require.Eventually(t, func() bool { return len(g.server.registry.Snapshot()) == 0 }, 15*time.Second, time.Millisecond)
		release()

		got := awaitOutcome(t, out)
		require.Error(t, got.err)
		require.NotErrorIs(t, got.err, ErrWorkerLost, "no worker was sent the call")
		assert.True(t, r.tasks(run.ID)[0].Declined)
		assert.False(t, r.callRecorded(run.ID), "the attempt is not spent")
	})

	// The decline is a statement of its own, and the worker may connect again before it has run.
	t.Run("WRK-261 they cost none either when the worker connects again before they are declined", func(t *testing.T) {
		r := newDeliveryRouting(t)
		r.resultRetryWindow = 200 * time.Millisecond
		server := r.newServer("g1")
		server.delivery.store = slowDeclines{deliveryStore: server.delivery.store, wait: 700 * time.Millisecond}
		g := r.serveWorkers("g1", server)
		first := g.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		reported := r.addressed(1, "w1", "g1", "e")[0]
		r.notify(GatewayChannel("g1"))
		sent := first.waitFor(1)[0]
		release := r.hold(`SELECT 1 FROM worker_tasks WHERE id = $1`, reported.ID)
		done := stillRunning(sent)
		done.Status, done.OutputJson = "completed", []byte(`{}`)
		leave := g.tryStream("w1", workerOptions{slots: 2, inFlight: []*workerv1.InFlightTask{done}})
		<-first.ended
		run := r.run()
		out := dispatched(t, within(t), r.engine(r.q, r.q), run, r.job)
		require.Eventually(t, func() bool {
			rows := r.tasks(run.ID)
			return len(rows) == 1 && rows[0].Delivered
		}, 5*time.Second, time.Millisecond)
		leave()
		// The registration is given up once its result write has ended, and its stream sends nothing from then on.
		require.Eventually(t, func() bool {
			server.registry.mu.RLock()
			defer server.registry.mu.RUnlock()
			w := server.registry.workers[workerRegistryKey(r.projectID, "w1")]
			return w == nil || w.endingLocked()
		}, 15*time.Second, time.Millisecond)
		release()
		again := g.connect("w1", workerOptions{slots: 2})

		got := awaitOutcome(t, out)
		require.ErrorIs(t, got.err, ErrCallNotSent)
		assert.True(t, r.tasks(run.ID)[0].Declined)
		assert.False(t, r.callRecorded(run.ID), "the attempt is not spent")
		assert.Empty(t, again.taskIDs())
	})
}

// slowDeclines is a database that takes a while to take tasks back.
type slowDeclines struct {
	deliveryStore

	wait time.Duration
}

func (s slowDeclines) DeclineGatewayTasks(ctx context.Context, system store.SystemScope, gatewayID string, taskIDs []string) ([]string, error) {
	time.Sleep(s.wait)
	return s.deliveryStore.DeclineGatewayTasks(ctx, system, gatewayID, taskIDs)
}

// A worker can name any text as a call it has. One that no call can have is not the worker's.
func TestReportedCallWithImpossibleID(t *testing.T) {
	for mode, gatewayID := range map[string]string{"gateway": "g1", "all": ""} {
		t.Run("WRK-262 a worker that reports one is connected and told to stop it, "+mode, func(t *testing.T) {
			r := newDeliveryRouting(t)
			g := r.liveGateway(gatewayID)
			impossible := []string{"not-a-uuid", "\x00", "0192\x00"}
			var reported []*workerv1.InFlightTask
			for _, id := range impossible {
				reported = append(reported,
					&workerv1.InFlightTask{RunId: "run", AssignmentId: id, Attempt: 1, Status: inFlightRunning},
					&workerv1.InFlightTask{RunId: "run", AssignmentId: id, Attempt: 1, Status: "completed", OutputJson: []byte(`{}`)})
			}
			w := g.connect("w1", workerOptions{slots: 4, used: 3, inFlight: reported})
			require.Eventually(t, func() bool { return len(w.told()) == len(impossible) }, 5*time.Second, 5*time.Millisecond)
			for i, told := range w.told() {
				assert.Equal(t, impossible[i], told.GetAssignmentId())
				assert.Equal(t, cancelReasonClosed, told.GetReason(), "the same answer as for any call that is not open")
			}
			assert.Equal(t, int32(4), g.freeSlots("w1"))
		})
	}
}

func TestAllProcessCancelAfterReconnect(t *testing.T) {
	t.Run("WRK-263 the worker is told on the stream it has now", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("")
		first := g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		ctx, cancel := context.WithCancelCause(within(t))
		out := dispatched(t, ctx, g.server.WorkerDispatcher(testTokenSigningKey), r.run(), r.job)
		sent := first.waitFor(1)[0]
		second := g.connect("w1", workerOptions{
			slots: 1, used: 1, work: neverAnswers, inFlight: []*workerv1.InFlightTask{stillRunning(sent)},
		})

		cancel(domain.ErrRunCanceled)
		require.ErrorIs(t, awaitOutcome(t, out).err, context.Canceled)
		require.Eventually(t, func() bool { return len(second.told()) == 1 }, 5*time.Second, 5*time.Millisecond, "the worker runs a canceled call to its end")
		assert.Equal(t, sent.GetAssignmentId(), second.told()[0].GetAssignmentId())
		assert.Equal(t, cancelReasonRunCanceled, second.told()[0].GetReason())
		assert.Equal(t, int32(1), g.freeSlots("w1"))
		second.sendResult(result(sent, []byte(`{}`)))
		time.Sleep(200 * time.Millisecond)
		assert.Equal(t, int32(1), g.freeSlots("w1"), "its late answer gives nothing back again")
	})
}

// A call gives its slot back once, whichever of its process, its stream and its answer ends it.
func TestAllProcessSlotsAfterReconnect(t *testing.T) {
	t.Run("WRK-264 a call that came from another process gives its slot back when it is answered", func(t *testing.T) {
		r := newDeliveryRouting(t)
		before, after := r.liveGateway(""), r.liveGateway("")
		first := before.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		dispatched(t, within(t), before.server.WorkerDispatcher(testTokenSigningKey), r.run(), r.job)
		sent := first.waitFor(1)[0]
		second := after.connect("w1", workerOptions{
			slots: 1, used: 1, work: neverAnswers, inFlight: []*workerv1.InFlightTask{stillRunning(sent)},
		})
		assert.Equal(t, int32(0), after.freeSlots("w1"))
		second.answer(sent)
		require.Eventually(t, func() bool { return after.freeSlots("w1") == 1 }, 5*time.Second, 5*time.Millisecond)
		require.Eventually(t, func() bool { return r.carriedSlots("w1") == 0 }, 10*time.Second, 5*time.Millisecond)
	})

	t.Run("WRK-264 a call an engine sent through a gateway gives its slot back when it is answered", func(t *testing.T) {
		r := newDeliveryRouting(t)
		gateway, all := r.liveGateway("g1"), r.liveGateway("")
		first := gateway.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		r.addressed(1, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		sent := first.waitFor(1)[0]
		second := all.connect("w1", workerOptions{
			slots: 1, used: 1, work: neverAnswers, inFlight: []*workerv1.InFlightTask{stillRunning(sent)},
		})
		second.answer(sent)
		require.Eventually(t, func() bool { return all.freeSlots("w1") == 1 }, 5*time.Second, 5*time.Millisecond)
	})

	t.Run("WRK-264 a dispatch that ends before the registration is settled gives the slot back once", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("")
		dispatcher := g.server.WorkerDispatcher(testTokenSigningKey)
		first := g.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		goesOn := dispatched(t, within(t), dispatcher, r.run(), r.job)
		running := first.waitFor(1)[0]
		ctx, cancel := context.WithCancelCause(within(t))
		out := dispatched(t, ctx, dispatcher, r.run(), r.job)
		canceled := first.waitFor(2)[1]

		// The new stream is in the registry, and the write of its row waits.
		release := r.hold(`SELECT 1 FROM workers WHERE id = 'w1'`)
		var second *fakeWorker
		connected := later(t, func() {
			second = g.connect("w1", workerOptions{
				slots: 2, used: 2, work: neverAnswers, inFlight: []*workerv1.InFlightTask{stillRunning(running), stillRunning(canceled)},
			})
		})
		<-first.ended
		cancel(domain.ErrRunCanceled)
		require.ErrorIs(t, awaitOutcome(t, out).err, context.Canceled)
		release()
		connected()
		assert.Equal(t, int32(1), g.freeSlots("w1"), "the other call goes on")
		second.answer(running)
		require.NoError(t, awaitOutcome(t, goesOn).err)
		assert.Equal(t, int32(2), g.freeSlots("w1"))
	})

	t.Run("WRK-264 a call the worker reports as ended held none of its slots", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("")
		dispatcher := g.server.WorkerDispatcher(testTokenSigningKey)
		first := g.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		dispatched(t, within(t), dispatcher, r.run(), r.job)
		running := first.waitFor(1)[0]
		out := dispatched(t, within(t), dispatcher, r.run(), r.job)
		ended := stillRunning(first.waitFor(2)[1])
		ended.Status, ended.OutputJson = "completed", []byte(`{}`)
		g.connect("w1", workerOptions{
			slots: 2, used: 1, work: neverAnswers, inFlight: []*workerv1.InFlightTask{stillRunning(running), ended},
		})
		require.NoError(t, awaitOutcome(t, out).err)
		assert.Equal(t, int32(1), g.freeSlots("w1"), "the other call goes on")
	})
}
