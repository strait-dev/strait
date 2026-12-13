//go:build integration

package workers

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"strait/internal/config"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

func (w *fakeWorker) drainNotices() []*workerv1.DrainNotice {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.notices)
}

// askToDrain says that the worker shuts down.
func (w *fakeWorker) askToDrain() {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	require.NoError(w.t, w.stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Drain{
		Drain: &workerv1.DrainRequest{Reason: "deploy"},
	}}))
}

// waitEnd returns why the gateway ended the stream.
func (w *fakeWorker) waitEnd() error {
	w.t.Helper()
	select {
	case err := <-w.ended:
		return err
	case <-time.After(10 * time.Second):
		require.FailNow(w.t, "the stream stayed open", "worker %s", w.id)
		return nil
	}
}

func openStreams(s *Server) int {
	s.streams.mu.Lock()
	defer s.streams.mu.Unlock()
	return s.streams.open
}

func requireDrained(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.Equal(t, workerv1.ErrorCode_ERROR_CODE_DRAINING, refusalOf(t, err).GetCode(), "%v", err)
}

// later runs fn beside the test and returns what waits for it.
func later(t *testing.T, fn func()) (wait func()) {
	t.Helper()
	done := make(chan struct{})
	var wg conc.WaitGroup
	wg.Go(func() {
		defer close(done)
		fn()
	})
	t.Cleanup(wg.Wait)
	return func() {
		t.Helper()
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			require.FailNow(t, "still running")
		}
	}
}

func (r *routing) startedAgain(run *domain.JobRun) *domain.JobRun {
	r.t.Helper()
	retried := *run
	retried.Attempt++
	_, err := r.env.DB.Pool.Exec(context.Background(), `
		WITH ended AS (UPDATE run_attempts SET outcome = 'failed', finished_at = now() WHERE run_id = $1 AND outcome IS NULL)
		UPDATE runs SET attempt = attempt + 1 WHERE id = $1`, run.ID)
	require.NoError(r.t, err)
	return &retried
}

func TestGatewayDrain(t *testing.T) {
	const grace = 15 * time.Second

	t.Run("WRK-109 a stopped gateway sends nothing new, lets its call finish and closes", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g1, g2 := r.liveGateway("g1"), r.liveGateway("g2")
		leaving := g1.connect("w1", workerOptions{slots: 4, work: neverAnswers})
		running := r.addressed(1, "w1", "g1", "e")[0]
		r.notify(GatewayChannel("g1"))
		sent := leaving.waitFor(1)[0]
		staying := g2.connect("w2", workerOptions{slots: 4})

		started := time.Now()
		stopped := later(t, func() { g1.drain(grace) })
		require.Eventually(t, func() bool { return len(leaving.drainNotices()) == 1 }, 5*time.Second, time.Millisecond)
		left := time.Duration(leaving.drainNotices()[0].GetGraceMs()) * time.Millisecond
		assert.InDelta(t, grace.Seconds(), left.Seconds(), 2)
		assert.Equal(t, workerRowState{GatewayID: "g1", Status: "draining", Leased: true, Slots: 4, Jobs: []string{}}, r.workerRow("w1"),
			"the worker is told after the engines")

		// An engine that read the workers before still addresses a row to the gateway.
		stale := r.addressed(1, "w1", "g1", "e")[0]
		r.notify(GatewayChannel("g1"))
		require.Eventually(t, func() bool { return r.tasks(stale.RunID)[0].Declined }, 5*time.Second, time.Millisecond)
		assert.False(t, r.tasks(stale.RunID)[0].Delivered, "declined without a claim")

		engine := r.engine(r.q, r.q)
		for range 8 {
			result, err := engine.WorkerDispatch(within(t), r.run(), r.job)
			require.NoError(t, err)
			assert.JSONEq(t, `{"by":"w2"}`, string(result.Output))
		}
		assert.Len(t, staying.taskIDs(), 8)
		assert.Len(t, leaving.taskIDs(), 1, "nothing new")

		leaving.answer(sent)
		requireDrained(t, leaving.waitEnd())
		stopped()
		assert.Less(t, time.Since(started), grace, "the grace is a limit and not a wait")
		awaited, err := r.q.ListAwaitedTasks(within(t), taskRoutingScope, []string{running.ID}, true)
		require.NoError(t, err)
		require.Len(t, awaited, 1)
		require.NotNil(t, awaited[0].Result, "the answer in the drain counts")
		assert.Equal(t, "offline", r.workerRow("w1").Status)
	})

	t.Run("WRK-109 a cancel in a drain still reaches the worker", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		w := g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		ctx, cancel := context.WithCancel(within(t))
		engine := r.engine(r.q, r.q)
		run := r.run()
		dispatched := later(t, func() {
			_, err := engine.WorkerDispatch(ctx, run, r.job)
			assert.ErrorIs(t, err, context.Canceled)
		})
		w.waitFor(1)
		stopped := later(t, func() { g.drain(grace) })
		require.Eventually(t, func() bool { return len(w.drainNotices()) == 1 }, 5*time.Second, time.Millisecond)
		started := time.Now()
		cancel()
		dispatched()
		requireDrained(t, w.waitEnd())
		assert.Len(t, w.told(), 1)
		stopped()
		assert.Less(t, time.Since(started), grace/2, "a canceled call does not hold the gateway")
	})

	t.Run("WRK-109 a worker cannot register at a gateway that stops", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		w := g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		r.addressed(1, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		sent := w.waitFor(1)[0]
		// This stream was accepted before the drain and registers during it.
		silentCtx, leave := context.WithCancel(metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+deliveryRawKey))
		defer leave()
		silent, err := g.client.StreamTasks(silentCtx)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return openStreams(g.server) == 2 }, 5*time.Second, time.Millisecond)
		stopped := later(t, func() { g.drain(grace) })
		_, err = silent.Recv()
		requireDrained(t, err)
		w.answer(sent)
		stopped()
	})

	t.Run("WRK-111 a gateway whose workers are idle closes at once", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		w := g.connect("w1", workerOptions{slots: 2})
		started := time.Now()
		g.drain(grace)
		assert.Less(t, time.Since(started), 3*time.Second)
		requireDrained(t, w.waitEnd())
		assert.Len(t, w.drainNotices(), 1, "the worker is told why")
	})

	t.Run("WRK-110 WRK-119 a call still running when the grace ends is tried again with its key", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g1, g2 := r.liveGateway("g1"), r.liveGateway("g2")
		leaving := g1.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		engine := r.engine(r.q, r.q)
		run := r.run()
		lost := make(chan error, 1)
		dispatched := later(t, func() {
			_, err := engine.WorkerDispatch(within(t), run, r.job)
			lost <- err
		})
		first := leaving.waitFor(1)[0]
		const short = 700 * time.Millisecond
		started := time.Now()
		g1.drain(short)
		assert.GreaterOrEqual(t, time.Since(started), short, "the call has the whole grace")
		assert.Less(t, time.Since(started), short+5*time.Second)
		requireDrained(t, leaving.waitEnd())
		dispatched()
		require.ErrorIs(t, <-lost, ErrWorkerLost, "the attempt ends, and the retry policy of the job decides")

		again := g2.connect("w1", workerOptions{slots: 1})
		engine.selector.Forget(Route{ProjectID: r.projectID, EnvironmentID: r.job.EnvironmentID, Queue: r.job.Queue})
		result, err := engine.WorkerDispatch(within(t), r.startedAgain(run), r.job)
		require.NoError(t, err)
		assert.JSONEq(t, `{"by":"w1"}`, string(result.Output))
		second := again.waitFor(1)[0]
		assert.NotEmpty(t, first.GetIdempotencyKey())
		assert.Equal(t, first.GetIdempotencyKey(), second.GetIdempotencyKey())
		assert.Equal(t, int32(2), second.GetAttempt())
	})

	t.Run("WRK-110 an answer that arrives as the grace ends is stored before the stream ends", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		const calls = 40
		w := g.connect("w1", workerOptions{slots: calls, work: neverAnswers})
		tasks := r.addressed(calls, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		sent := w.waitFor(calls)
		stopped := later(t, func() { g.drain(400 * time.Millisecond) })
		require.Eventually(t, func() bool { return g.server.registry.isDraining() }, 5*time.Second, time.Millisecond)
		time.Sleep(380 * time.Millisecond)
		for _, a := range sent {
			w.answer(a)
		}
		stopped()
		awaited, err := r.q.ListAwaitedTasks(within(t), taskRoutingScope, idsOf(tasks), true)
		require.NoError(t, err)
		stored := 0
		for _, a := range awaited {
			if a.Result != nil {
				stored++
			}
		}
		assert.Equal(t, calls, stored)
	})

	t.Run("WRK-112 a worker that finished goes on at another gateway", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g1, g2 := r.liveGateway("g1"), r.liveGateway("g2")
		first := g1.connect("w1", workerOptions{slots: 1, work: 300 * time.Millisecond})
		engine := r.engine(r.q, r.q)
		finished := later(t, func() {
			result, err := engine.WorkerDispatch(within(t), r.run(), r.job)
			if assert.NoError(t, err, "work that finished in the grace is no failed attempt") {
				assert.Equal(t, workertask.StatusSuccess, result.Status)
			}
		})
		first.waitFor(1)
		stopped := later(t, func() { g1.drain(grace) })
		requireDrained(t, first.waitEnd())
		second := g2.connect("w1", workerOptions{slots: 1})
		finished()
		stopped()
		assert.Equal(t, workerRowState{GatewayID: "g2", Status: "active", Leased: true, Slots: 1, Jobs: []string{}}, r.workerRow("w1"),
			"the end of the old stream leaves the new row alone")
		engine.selector.Forget(Route{ProjectID: r.projectID, EnvironmentID: r.job.EnvironmentID, Queue: r.job.Queue})
		_, err := engine.WorkerDispatch(within(t), r.run(), r.job)
		require.NoError(t, err)
		assert.Len(t, second.taskIDs(), 1)
	})

	t.Run("WRK-113 a worker that shuts down gets no new call and finishes those it has", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		w := g.connect("w1", workerOptions{slots: 4, work: neverAnswers})
		engine := r.engine(r.q, r.q)
		finished := later(t, func() {
			_, err := engine.WorkerDispatch(within(t), r.run(), r.job)
			assert.NoError(t, err)
		})
		sent := w.waitFor(1)[0]
		w.askToDrain()
		require.Eventually(t, func() bool { return r.workerRow("w1").Status == "draining" }, time.Second, time.Millisecond,
			"the row does not wait for a liveness flush")
		engine.selector.Forget(Route{ProjectID: r.projectID, EnvironmentID: r.job.EnvironmentID, Queue: r.job.Queue})
		_, err := engine.WorkerDispatch(within(t), r.run(), r.job)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
		late := r.addressed(1, "w1", "g1", "e")[0]
		r.notify(GatewayChannel("g1"))
		require.Eventually(t, func() bool { return r.tasks(late.RunID)[0].Declined }, 5*time.Second, time.Millisecond)

		g.server.liveness.flush(within(t), time.Now().Add(time.Hour))
		assert.Equal(t, "draining", r.workerRow("w1").Status)
		w.answer(sent)
		finished()
		assert.Len(t, w.taskIDs(), 1)
		select {
		case err := <-w.ended:
			require.FailNow(t, "the worker ends the stream itself", "%v", err)
		case <-time.After(100 * time.Millisecond):
		}

		// The same worker starts again.
		g.connect("w1", workerOptions{slots: 1})
		assert.Equal(t, "active", r.workerRow("w1").Status)
	})
}

// Engines send without a break while gateways stop and start, as a rolling deploy does it.
func TestGatewayDrainUnderLoad(t *testing.T) {
	t.Run("WRK-112 no attempt fails and no task is sent twice while both gateways are replaced", func(t *testing.T) {
		r := newDeliveryRouting(t)
		gateways := []*liveGateway{r.liveGateway("g1"), r.liveGateway("g2")}
		opts := workerOptions{slots: 4, work: 5 * time.Millisecond}
		current := map[string]*fakeWorker{}
		var streams []*fakeWorker
		connect := func(g *liveGateway, id string) {
			current[id] = g.connect(id, opts)
			streams = append(streams, current[id])
		}
		connect(gateways[0], "a1")
		connect(gateways[0], "a2")
		connect(gateways[1], "b1")
		connect(gateways[1], "b2")
		engine := r.engine(r.q, r.q)
		ctx := within(t)

		const runs = 160
		claimed := make([]*domain.JobRun, runs)
		for i := range claimed {
			claimed[i] = r.run()
		}
		var next, requeued atomic.Int64
		var engines conc.WaitGroup
		for range 6 {
			engines.Go(func() {
				for {
					i := int(next.Add(1)) - 1
					if i >= runs {
						return
					}
					for {
						_, err := engine.WorkerDispatch(ctx, claimed[i], r.job)
						if err == nil {
							break
						}
						// Every slot may be taken for a moment. Nothing was sent then, and the run waits.
						if !assert.ErrorIs(t, err, ErrNoWorkerForQueue) {
							return
						}
						requeued.Add(1)
						time.Sleep(10 * time.Millisecond)
					}
				}
			})
		}
		for i, ids := range [][]string{{"a1", "a2"}, {"b1", "b2"}} {
			require.Eventually(t, func() bool { return int(next.Load()) > 30+60*i }, 20*time.Second, time.Millisecond)
			gateways[i].drain(10 * time.Second)
			replacement := r.liveGateway(fmt.Sprintf("g%d-next", i+1))
			for _, id := range ids {
				requireDrained(t, current[id].waitEnd())
				connect(replacement, id)
			}
		}
		engines.Wait()
		t.Logf("%d runs, %d found no free worker at first", runs, requeued.Load())
		sent := map[string]int{}
		for _, s := range streams {
			for _, a := range s.assignments() {
				sent[a.GetIdempotencyKey()]++
			}
		}
		assert.Len(t, sent, runs)
		for key, n := range sent {
			assert.Equal(t, 1, n, "run %s was sent more than once", key)
		}
	})
}

// An all process has no gateway id and hands runs to its workers in memory.
func TestAllProcessDrain(t *testing.T) {
	t.Run("WRK-109 WRK-110 an all process drains its own streams", func(t *testing.T) {
		r := newDeliveryRouting(t)
		server, err := NewServer(&config.Config{JWTSigningKey: testTokenSigningKey, WorkerDBSyncInterval: 100 * time.Millisecond}, r.q, noopPub{})
		require.NoError(t, err)
		g := r.serveWorkers("", server)
		dispatcher := server.WorkerDispatcher(testTokenSigningKey)
		busy := g.connect("busy", workerOptions{slots: 2, work: neverAnswers})
		results := make([]error, 2)
		runs := []*domain.JobRun{r.run(), r.run()}
		var dispatches conc.WaitGroup
		for i, run := range runs {
			dispatches.Go(func() { _, results[i] = dispatcher.WorkerDispatch(within(t), run, r.job) })
		}
		sent := busy.waitFor(2)
		idle := g.connect("idle", workerOptions{slots: 1})
		stopped := later(t, func() { g.drain(1500 * time.Millisecond) })
		requireDrained(t, idle.waitEnd())
		require.Eventually(t, func() bool { return len(busy.drainNotices()) == 1 }, 5*time.Second, time.Millisecond)
		assert.Equal(t, "draining", r.workerRow("busy").Status)
		_, err = dispatcher.WorkerDispatch(within(t), r.run(), r.job)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)

		answered := slices.IndexFunc(runs, func(run *domain.JobRun) bool { return publicRunID(run.ID) == sent[0].GetRunId() })
		busy.answer(sent[0])
		stopped()
		requireDrained(t, busy.waitEnd())
		dispatches.Wait()
		require.NoError(t, results[answered])
		require.ErrorIs(t, results[1-answered], ErrWorkerTaskRequeued)
		run, err := r.q.GetRun(within(t), runs[1-answered].ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, run.Status, "another process takes it")
		assert.Equal(t, "offline", r.workerRow("busy").Status)
	})
}

func TestStoreGatewayDrain(t *testing.T) {
	t.Run("WRK-109 only the rows of the gateway that stops are marked and given back", func(t *testing.T) {
		r := newDeliveryRouting(t)
		ctx := within(t)
		r.worker("mine", "g1", 4)
		r.worker("theirs", "g2", 4)
		r.worker("gone", "g1", 4)
		_, err := r.env.DB.Pool.Exec(ctx, `UPDATE workers SET status = 'offline' WHERE id = 'gone'`)
		require.NoError(t, err)
		waiting := r.addressed(2, "mine", "g1", "e1")
		other := r.addressed(1, "theirs", "g2", "e1")[0]
		claimed, err := r.q.ClaimGatewayTasks(ctx, taskRoutingScope, "g1", 1)
		require.NoError(t, err)
		require.Len(t, claimed, 1)

		require.NoError(t, r.q.MarkGatewayDraining(ctx, taskRoutingScope, "g1"))
		assert.Equal(t, "draining", r.workerRow("mine").Status)
		assert.Equal(t, "active", r.workerRow("theirs").Status)
		assert.Equal(t, "offline", r.workerRow("gone").Status)

		engines, err := r.q.DeclineUnclaimedGatewayTasks(ctx, taskRoutingScope, "g1")
		require.NoError(t, err)
		assert.Equal(t, []string{"e1"}, engines)
		for _, task := range waiting {
			row := r.tasks(task.RunID)[0]
			assert.Equal(t, task.ID != claimed[0].ID, row.Declined, "a claimed task may have been sent")
		}
		assert.False(t, r.tasks(other.RunID)[0].Declined)
		engines, err = r.q.DeclineUnclaimedGatewayTasks(ctx, taskRoutingScope, "g1")
		require.NoError(t, err)
		assert.Empty(t, engines)

		require.Error(t, r.q.MarkGatewayDraining(ctx, store.SystemScope{}, "g1"), "it needs a scope")
		_, err = r.q.DeclineUnclaimedGatewayTasks(ctx, store.SystemScope{}, "g1")
		require.Error(t, err)
	})

	t.Run("WRK-113 a worker is marked in its own project and at its own gateway only", func(t *testing.T) {
		r := newDeliveryRouting(t)
		ctx := within(t)
		r.worker("w1", "g1", 4)
		mine, err := store.NewProjectScope(r.projectID)
		require.NoError(t, err)
		other, err := store.NewProjectScope(uuid.NewString())
		require.NoError(t, err)
		require.NoError(t, r.q.MarkWorkerDraining(ctx, other, "g1", "w1"))
		require.NoError(t, r.q.MarkWorkerDraining(ctx, mine, "g2", "w1"))
		assert.Equal(t, "active", r.workerRow("w1").Status)
		require.NoError(t, r.q.MarkWorkerDraining(ctx, mine, "g1", "w1"))
		assert.Equal(t, "draining", r.workerRow("w1").Status)
	})

	t.Run("WRK-109 an unsent task of this process is taken back once, and one of an engine never", func(t *testing.T) {
		r := newDeliveryRouting(t)
		ctx := within(t)
		r.worker("w1", "g1", 4)
		mine, err := store.NewProjectScope(r.projectID)
		require.NoError(t, err)
		other, err := store.NewProjectScope(uuid.NewString())
		require.NoError(t, err)
		run := r.run()
		local := &domain.WorkerTask{
			ID: uuid.Must(uuid.NewV7()).String(), WorkerID: "w1", RunID: run.ID, ProjectID: r.projectID, Attempt: run.Attempt,
			Status: domain.WorkerTaskStatusAssigned, Delivered: true,
		}
		require.NoError(t, r.q.CreateWorkerTask(ctx, local))
		routed := r.addressed(1, "w1", "g1", "e")[0]
		for _, tt := range []struct {
			scope store.ProjectScope
			id    string
			want  bool
		}{{other, local.ID, false}, {mine, routed.ID, false}, {mine, local.ID, true}, {mine, local.ID, false}} {
			closed, err := r.q.WithdrawUnsentTask(ctx, tt.scope, tt.id)
			require.NoError(t, err)
			assert.Equal(t, tt.want, closed)
		}
		after, err := r.q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, after.Status, "the dispatch moves the run")
		assert.Equal(t, run.Attempt, after.Attempt)
	})
}
