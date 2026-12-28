//go:build integration

package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	"strait/internal/config"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

const deliveryRawKey = "strait_deliveryTestKey0123456789ab"

// liveGateway is a gateway process on a loopback port: the real gRPC server, delivery loop and liveness
// flush.
type liveGateway struct {
	r      *routing
	id     string
	server *Server
	client workerv1.WorkerServiceClient
	// kill ends the process without any cleanup of its database rows.
	kill func()
	// drain ends it as a signal does, and returns once it would exit.
	drain func(grace time.Duration)
}

// apiKey is the key of the fake workers, with workers:connect and the scopes more.
func (r *routing) apiKey(more ...string) {
	r.t.Helper()
	require.NoError(r.t, r.q.CreateAPIKey(context.Background(), &domain.APIKey{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: r.projectID, Name: "workers",
		KeyHash: hashGRPCAPIKey(deliveryRawKey), KeyPrefix: "strait", Scopes: append([]string{domain.PermissionWorkersConnect}, more...),
	}))
}

// newServer is the worker plane of a gateway, or of a process that also is the engine when id is empty.
func (r *routing) newServer(id string, opts ...ServerOption) *Server {
	r.t.Helper()
	if id != "" {
		opts = append(opts, WithGateway(id, r.listen(GatewayChannel(id)), r.notify))
	}
	server, err := NewServer(&config.Config{JWTSigningKey: testTokenSigningKey, WorkerDBSyncInterval: 100 * time.Millisecond},
		r.q, noopPub{}, opts...)
	require.NoError(r.t, err)
	if r.resultRetryWindow > 0 {
		svc := server.newWorkerService()
		svc.liveness, svc.logs, svc.audit, svc.resultRetryWindow = server.liveness, server.logs, server.audit, r.resultRetryWindow
		server.gs, err = server.buildServer(svc)
		require.NoError(r.t, err)
	}
	return server
}

func (r *routing) liveGateway(id string, opts ...ServerOption) *liveGateway {
	r.t.Helper()
	server := r.newServer(id, opts...)
	return r.serveWorkers(id, server)
}

func (r *routing) serveWorkers(id string, server *Server) *liveGateway {
	r.t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(r.t, err)
	ctx, cancel := context.WithCancel(context.Background())
	stopStreamWork := server.startStreamWork(ctx)
	wg := tasks.New(r.t)
	wg.Go(func() { _ = server.gs.Serve(listener) })
	var once sync.Once
	g := &liveGateway{r: r, id: id, server: server, client: dialTransport(r.t, listener.Addr().String())}
	g.kill = func() {
		once.Do(func() {
			server.gs.Stop()
			cancel()
			stopStreamWork()
			// Stop does not wait for the handlers, and this does.
			server.gs.GracefulStop()
			wg.Wait()
		})
	}
	g.drain = func(grace time.Duration) {
		once.Do(func() {
			server.cfg.WorkerDrainTimeout = grace
			server.drain(ctx)
			cancel()
			stopStreamWork()
			wg.Wait()
		})
	}
	r.t.Cleanup(g.kill)
	return g
}

// fakeWorker is a worker SDK over a real connection.
type fakeWorker struct {
	t      *testing.T
	id     string
	stream workerv1.WorkerService_StreamTasksClient
	leave  context.CancelFunc
	ended  chan error

	mu      sync.Mutex
	got     []*workerv1.TaskAssignment
	gotAt   []time.Time
	cancels []*workerv1.CancelTask
	notices []*workerv1.DrainNotice
	errors  []*workerv1.ErrorDetail
	// confirmed holds how many assignments had come when the gateway confirmed that the worker leaves.
	confirmed []int
	open      int
	maxOpen   int
}

type workerOptions struct {
	slots int32
	// used is how many of slots the worker says are taken.
	used   int32
	jobs   []string
	noJobs bool
	// readsSignedCalls is what an SDK says that checks the signature of workflow calls.
	readsSignedCalls bool
	inFlight         []*workerv1.InFlightTask
	// work is how long the worker takes for a task. A negative one never answers.
	work time.Duration
	// workflows are the slugs of the workflows the worker registers in codeVersion.
	workflows   []string
	codeVersion string
	// rawKey is the API key the worker connects with instead of deliveryRawKey.
	rawKey string
}

const neverAnswers = -1

// authenticated is a context that outlives t's, because the cleanup of t ends the streams.
func (g *liveGateway) authenticated(t *testing.T) context.Context {
	t.Helper()
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+deliveryRawKey)
}

func (g *liveGateway) connect(workerID string, o workerOptions) *fakeWorker {
	t := g.r.t
	t.Helper()
	ctx, cancel := context.WithCancel(g.authenticated(t))
	if o.rawKey != "" {
		ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+o.rawKey))
	}
	stream, err := g.client.StreamTasks(ctx)
	require.NoError(t, err)
	w := &fakeWorker{t: t, id: workerID, stream: stream, leave: cancel, ended: make(chan error, 1)}
	workflows := make([]*workerv1.WorkflowDefinition, len(o.workflows))
	for i, slug := range o.workflows {
		workflows[i] = &workerv1.WorkflowDefinition{Slug: slug, Name: slug}
	}
	require.NoError(t, stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
		Registration: &workerv1.WorkerRegistration{
			ProtocolVersion: testProtocolVersion, WorkerId: workerID, Name: workerID, Hostname: "host", SdkVersion: "1.0.0", SdkLanguage: "go",
			Queues: []string{g.r.job.Queue}, JobSlugs: o.jobs, SlotsTotal: o.slots, SlotsAvailable: o.slots - o.used, InFlightTasks: o.inFlight,
			Workflows: workflows, CodeVersion: o.codeVersion, NoJobs: o.noJobs, ReadsSignedCalls: o.readsSignedCalls,
		},
	}}))
	connected := make(chan struct{})
	wg := tasks.New(t)
	wg.Go(func() { w.read(connected, o.work) })
	t.Cleanup(func() { cancel(); wg.Wait() })
	select {
	case <-connected:
	case err := <-w.ended:
		require.FailNow(t, "the gateway refused the worker", "%v", err)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the worker was not connected in time")
	}
	return w
}

func (w *fakeWorker) read(connected chan<- struct{}, work time.Duration) {
	answers := tasks.New(w.t)
	defer answers.Wait()
	for {
		msg, err := w.stream.Recv()
		if err != nil {
			w.ended <- err
			return
		}
		switch {
		case msg.GetConnected() != nil:
			close(connected)
		case msg.GetCancelTask() != nil:
			w.mu.Lock()
			w.cancels = append(w.cancels, msg.GetCancelTask())
			w.mu.Unlock()
		case msg.GetDrain() != nil:
			w.mu.Lock()
			w.notices = append(w.notices, msg.GetDrain())
			w.mu.Unlock()
		case msg.GetDrainConfirmed() != nil:
			w.mu.Lock()
			w.confirmed = append(w.confirmed, len(w.got))
			w.mu.Unlock()
		case msg.GetError() != nil:
			w.mu.Lock()
			w.errors = append(w.errors, msg.GetError())
			w.mu.Unlock()
		case msg.GetTaskAssignment() != nil:
			a := msg.GetTaskAssignment()
			w.mu.Lock()
			w.got, w.gotAt = append(w.got, a), append(w.gotAt, time.Now())
			w.open++
			w.maxOpen = max(w.maxOpen, w.open)
			w.mu.Unlock()
			if work >= 0 {
				answers.Go(func() {
					time.Sleep(work)
					w.answer(a)
				})
			}
		}
	}
}

// answer reports a success that names the worker.
func (w *fakeWorker) answer(a *workerv1.TaskAssignment) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.open--
	_ = w.stream.Send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
		RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(), Status: string(workertask.StatusSuccess),
		OutputJson: []byte(`{"by":"` + w.id + `"}`),
	}}})
}

// result is a success with the identity of the assignment.
func result(a *workerv1.TaskAssignment, output []byte) *workerv1.TaskResult {
	return &workerv1.TaskResult{
		RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(), ClaimGeneration: a.GetClaimGeneration(),
		Status: string(workertask.StatusSuccess), OutputJson: output,
	}
}

func (w *fakeWorker) sendResult(tr *workerv1.TaskResult) {
	w.t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.open--
	require.NoError(w.t, w.stream.Send(resultMessage(tr)))
}

func (w *fakeWorker) refusals() []*workerv1.ErrorDetail {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.errors)
}

func (w *fakeWorker) assignments() []*workerv1.TaskAssignment {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.got)
}

func (w *fakeWorker) taskIDs() []string {
	var ids []string
	for _, a := range w.assignments() {
		ids = append(ids, a.GetAssignmentId())
	}
	return ids
}

func (w *fakeWorker) waitFor(n int) []*workerv1.TaskAssignment {
	w.t.Helper()
	require.Eventually(w.t, func() bool { return len(w.assignments()) >= n }, 10*time.Second, time.Millisecond, "worker %s", w.id)
	return w.assignments()
}

func (w *fakeWorker) told() []*workerv1.CancelTask {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.cancels)
}

// addressed writes the task rows of n new runs for one worker, as an engine does, and returns them in
// the order of the rows.
func (r *routing) addressed(n int, workerID, gatewayID, engineID string) []*domain.WorkerTask {
	r.t.Helper()
	tasks := make([]*domain.WorkerTask, n)
	for i := range tasks {
		run := r.run()
		tasks[i] = &domain.WorkerTask{
			ID: uuid.Must(uuid.NewV7()).String(), WorkerID: workerID, RunID: run.ID, ProjectID: r.projectID, Attempt: run.Attempt,
			Status: domain.WorkerTaskStatusAssigned, GatewayID: gatewayID, EngineID: engineID,
			Call: &domain.WorkerCall{
				JobSlug: r.job.Slug, Queue: r.job.Queue, JobVersion: r.job.Version, Claim: run.ClaimGeneration,
				Deadline: time.Now().Add(time.Minute), TokenExpiresAt: time.Now().Add(time.Hour), IdempotencyKey: run.ID,
			},
		}
	}
	written, err := r.q.CreateWorkerTasks(within(r.t), taskRoutingScope, tasks)
	require.NoError(r.t, err)
	require.NotContains(r.t, written, false)
	return tasks
}

func idsOf(tasks []*domain.WorkerTask) []string {
	ids := make([]string, len(tasks))
	for i, task := range tasks {
		ids[i] = task.ID
	}
	return ids
}

// carriedSlots is what an engine reads of the slots that calls of earlier streams hold.
func (r *routing) carriedSlots(workerID string) int {
	r.t.Helper()
	var carried int
	require.NoError(r.t, r.env.DB.Pool.QueryRow(context.Background(), `SELECT slots_carried FROM workers WHERE id = $1 AND project_id = $2`,
		workerID, r.projectID).Scan(&carried))
	return carried
}

type workerRowState struct {
	GatewayID, Status string
	Leased            bool
	Slots             int
	Jobs              []string
}

func (r *routing) workerRow(workerID string) workerRowState {
	r.t.Helper()
	var s workerRowState
	require.NoError(r.t, r.env.DB.Pool.QueryRow(context.Background(), `
		SELECT COALESCE(gateway_id, ''), status, COALESCE(stream_lease_expires_at > now(), false), slots_total, job_slugs
		FROM workers WHERE id = $1 AND project_id = $2`, workerID, r.projectID).Scan(&s.GatewayID, &s.Status, &s.Leased, &s.Slots, &s.Jobs))
	return s
}

func newDeliveryRouting(t *testing.T) *routing {
	t.Helper()
	r := newRouting(t)
	r.apiKey()
	return r
}

func TestGatewayRegistry(t *testing.T) {
	t.Run("WRK-122 WRK-123 a worker's row names its gateway while it is connected and goes offline after", func(t *testing.T) {
		r := newDeliveryRouting(t)
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 3, jobs: []string{"a-job"}})
		assert.Equal(t, workerRowState{GatewayID: "g1", Status: "active", Leased: true, Slots: 3, Jobs: []string{"a-job"}}, r.workerRow("w1"))
		w.leave()
		require.Eventually(t, func() bool { return r.workerRow("w1").Status == "offline" }, 10*time.Second, 5*time.Millisecond)
		assert.Empty(t, r.workerRow("w1").GatewayID)
	})

	t.Run("WRK-128 a gateway that starts again takes nothing from before for true", func(t *testing.T) {
		r := newDeliveryRouting(t)
		old := r.liveGateway("g1")
		old.connect("w1", workerOptions{slots: 2})
		old.kill()
		// A killed process writes nothing, so its rows stay as they were.
		r.connect("w1", "g1")
		r.lease("w1", time.Minute)
		_, err := r.env.DB.Pool.Exec(context.Background(), `UPDATE workers SET status = 'active' WHERE id = 'w1'`)
		require.NoError(t, err)
		stale := r.addressed(1, "w1", "g1", "e")[0]

		again := r.liveGateway("g1-again")
		assert.Empty(t, again.server.registry.Snapshot())
		w := again.connect("w1", workerOptions{slots: 5, work: neverAnswers})
		assert.Equal(t, workerRowState{GatewayID: "g1-again", Status: "active", Leased: true, Slots: 5, Jobs: []string{}}, r.workerRow("w1"))
		assert.Equal(t, "failed", r.tasks(stale.RunID)[0].Status, "the engine looks for a worker again")
		assert.True(t, r.tasks(stale.RunID)[0].Declined)
		fresh := r.addressed(1, "w1", "g1-again", "e")
		r.notify(GatewayChannel("g1-again"))
		w.waitFor(1)
		assert.Equal(t, idsOf(fresh), w.taskIDs())
	})

	t.Run("WRK-117 the newest registration owns the worker and the old stream is closed", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g1, g2 := r.liveGateway("g1"), r.liveGateway("g2")
		first := g1.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		task := r.addressed(1, "w1", "g1", "e")[0]
		r.notify(GatewayChannel("g1"))
		sent := first.waitFor(1)[0]

		second := g2.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		first.answer(sent)
		select {
		case <-first.ended:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the old stream stayed open")
		}
		assert.Equal(t, "g2", r.workerRow("w1").GatewayID, "the end of the old stream leaves the new row alone")
		assert.Equal(t, "active", r.workerRow("w1").Status)
		assert.Equal(t, "failed", r.tasks(task.RunID)[0].Status, "the worker did not report the task, and its late answer is refused")

		next := r.addressed(1, "w1", "g2", "e")
		r.notify(GatewayChannel("g2"))
		second.waitFor(1)
		assert.Equal(t, idsOf(next), second.taskIDs())
		assert.Len(t, first.taskIDs(), 1)
	})

	t.Run("WRK-126 a gateway that stops takes its workers out of service and lets them finish", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		w := g.connect("w1", workerOptions{slots: 2, work: neverAnswers})
		task := r.addressed(1, "w1", "g1", "e")[0]
		r.notify(GatewayChannel("g1"))
		sent := w.waitFor(1)[0]
		g.server.takeOutOfService(within(t))
		require.Eventually(t, func() bool { return r.workerRow("w1").Status == "draining" }, 5*time.Second, 5*time.Millisecond)
		late := r.addressed(1, "w1", "g1", "e")[0]
		r.notify(GatewayChannel("g1"))
		require.Eventually(t, func() bool { return r.tasks(late.RunID)[0].Declined }, 5*time.Second, 5*time.Millisecond)
		w.answer(sent)
		require.Eventually(t, func() bool {
			var stored bool
			err := r.env.DB.Pool.QueryRow(context.Background(), `SELECT result_received_at IS NOT NULL FROM worker_tasks WHERE id = $1`, task.ID).Scan(&stored)
			return err == nil && stored
		}, 5*time.Second, 5*time.Millisecond)
	})
}

func TestGatewayDelivery(t *testing.T) {
	t.Run("WRK-124 an engine's runs reach the workers of two gateways once each", func(t *testing.T) {
		r := newDeliveryRouting(t)
		workers := map[string]*fakeWorker{}
		for i, g := range []*liveGateway{r.liveGateway("g1"), r.liveGateway("g2")} {
			id := fmt.Sprintf("w%d", i+1)
			workers[id] = g.connect(id, workerOptions{slots: 20})
		}
		engine := r.engine(r.q, r.q)
		runs := tasks.New(t)
		const total = 30
		claimed := make([]*domain.JobRun, total)
		for i := range claimed {
			claimed[i] = r.run()
		}
		ctx := within(t)
		for _, run := range claimed {
			runs.Go(func() {
				result, err := engine.WorkerDispatch(ctx, run, r.job)
				if !assert.NoError(t, err) {
					return
				}
				var output struct{ By string }
				assert.NoError(t, json.Unmarshal(result.Output, &output))
				rows := r.tasks(run.ID)
				if assert.Len(t, rows, 1) {
					assert.Equal(t, rows[0].WorkerID, output.By)
					assert.Equal(t, "g"+output.By[1:], rows[0].GatewayID)
					assert.Contains(t, workers[output.By].taskIDs(), result.AssignmentID)
				}
			})
		}
		runs.Wait()
		sent := append(workers["w1"].taskIDs(), workers["w2"].taskIDs()...)
		assert.Len(t, sent, total)
		slices.Sort(sent)
		assert.Len(t, slices.Compact(sent), total, "no task is sent twice")
		assert.NotEmpty(t, workers["w1"].taskIDs())
		assert.NotEmpty(t, workers["w2"].taskIDs())
		first := workers["w1"].assignments()[0]
		assert.Contains(t, first.GetRunId(), "run_", "PROTO-014")
		assert.JSONEq(t, `{"n":1}`, string(first.GetPayloadJson()))
		assert.NotEmpty(t, first.GetRunTokenJwt())
	})

	t.Run("WRK-124 eight loops of one gateway never send a task twice", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		w := g.connect("w1", workerOptions{slots: 200, work: neverAnswers})
		loops := tasks.New(t)
		sent := r.addressed(150, "w1", "g1", "e")
		for range 8 {
			d := &delivery{
				gatewayID: "g1", store: r.q, registry: g.server.registry, signer: g.server.delivery.signer, notify: r.notify,
				told: map[string]struct{}{},
			}
			loops.Go(func() {
				for d.deliver(within(t)) > 0 {
				}
			})
		}
		loops.Wait()
		got := func() []string { ids := w.taskIDs(); slices.Sort(ids); return ids }
		require.Eventually(t, func() bool { return len(got()) >= len(sent) }, 10*time.Second, 5*time.Millisecond)
		want := idsOf(sent)
		slices.Sort(want)
		assert.Equal(t, want, got())
	})

	t.Run("WRK-124 the poll finds a task whose notification was lost", func(t *testing.T) {
		r := newDeliveryRouting(t)
		r.deaf = true
		assert.Equal(t, 500*time.Millisecond, deliveryPollInterval)
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 2, work: neverAnswers})
		written := time.Now()
		r.addressed(1, "w1", "g1", "e")
		w.waitFor(1)
		assert.Less(t, w.gotAt[0].Sub(written), deliveryPollInterval+500*time.Millisecond)
	})

	t.Run("WRK-126 a burst arrives in the order it was written", func(t *testing.T) {
		r := newDeliveryRouting(t)
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 120, work: neverAnswers})
		tasks := r.addressed(120, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		w.waitFor(len(tasks))
		assert.Equal(t, idsOf(tasks), w.taskIDs())
	})

	t.Run("WRK-126 a worker never holds more tasks than it has slots", func(t *testing.T) {
		r := newDeliveryRouting(t)
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 3, work: 5 * time.Millisecond})
		tasks := r.addressed(30, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		declined := 0
		require.Eventually(t, func() bool {
			var undelivered int
			err := r.env.DB.Pool.QueryRow(context.Background(), `
				SELECT count(*) FILTER (WHERE status = 'assigned' AND result_received_at IS NULL), count(*) FILTER (WHERE declined_at IS NOT NULL)
				FROM worker_tasks WHERE project_id = $1`, r.projectID).Scan(&undelivered, &declined)
			return err == nil && undelivered == 0
		}, 10*time.Second, 5*time.Millisecond)
		assert.LessOrEqual(t, w.maxOpen, 3)
		assert.Len(t, w.taskIDs(), len(tasks)-declined)
		assert.Positive(t, declined)

		// Every slot is free again.
		again := r.addressed(3, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		w.waitFor(len(tasks) - declined + 3)
		assert.Subset(t, w.taskIDs(), idsOf(again))
	})

	// Each engine sees only its own choices at once, so the gateway is what holds the line.
	t.Run("WRK-126 several engines never give a worker more tasks than it has slots", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		workers := []*fakeWorker{
			g.connect("w1", workerOptions{slots: 2, work: 5 * time.Millisecond}),
			g.connect("w2", workerOptions{slots: 3, work: 5 * time.Millisecond}),
		}
		ctx := within(t)
		runs := tasks.New(t)
		const engines, each = 3, 10
		for range engines {
			engine := r.engine(r.q, r.q)
			for range each {
				run := r.run()
				runs.Go(func() {
					// The executor puts a run back in the queue that found no worker.
					for {
						_, err := engine.WorkerDispatch(ctx, run, r.job)
						if err == nil {
							return
						}
						if !errors.Is(err, ErrNoWorkerForQueue) && !errors.Is(err, ErrCallNotSent) {
							assert.NoError(t, err)
							return
						}
						assert.NotErrorIs(t, err, ErrWorkerLost)
					}
				})
			}
		}
		runs.Wait()
		assert.LessOrEqual(t, workers[0].maxOpen, 2)
		assert.LessOrEqual(t, workers[1].maxOpen, 3)
		assert.Len(t, append(workers[0].taskIDs(), workers[1].taskIDs()...), engines*each, "each run reached a worker once")
	})

	t.Run("WRK-127 a task for a closed stream goes back to its engine at once", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		// The row still names the gateway, because the end of the stream is not written yet.
		r.worker("gone", "g1", 4)
		task := r.addressed(1, "gone", "g1", "e")[0]
		woken := r.listen(EngineChannel("e"))
		start := time.Now()
		r.notify(GatewayChannel("g1"))
		select {
		case <-woken:
		case <-time.After(5 * time.Second):
			require.FailNow(t, "the engine was not told")
		}
		assert.Less(t, time.Since(start), 100*time.Millisecond)
		assert.True(t, r.tasks(task.RunID)[0].Declined)

		start = time.Now()
		err := g.server.registry.deliver(&store.GatewayTask{ID: "t", WorkerID: "gone", ProjectID: r.projectID}, callSigning{}, &workerv1.ServerMessage{})
		require.ErrorIs(t, err, ErrTargetUnreachable)
		assert.Less(t, time.Since(start), 100*time.Millisecond)
	})

	t.Run("WRK-124 a cancel names the task, reaches its worker and frees the slot", func(t *testing.T) {
		r := newDeliveryRouting(t)
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 1, work: neverAnswers})
		engine := r.engine(r.q, r.q)
		run := r.run()
		ctx, cancel := context.WithCancel(within(t))
		r.background(func(context.Context) {
			assert.Eventually(t, func() bool { return len(w.taskIDs()) == 1 }, 10*time.Second, time.Millisecond)
			cancel()
		})
		_, err := engine.WorkerDispatch(ctx, run, r.job)
		require.ErrorIs(t, err, context.Canceled)
		require.Eventually(t, func() bool { return len(w.told()) == 1 }, 10*time.Second, time.Millisecond)
		sent := w.assignments()[0]
		assert.Equal(t, sent.GetAssignmentId(), w.told()[0].GetAssignmentId())
		assert.Equal(t, sent.GetRunId(), w.told()[0].GetRunId())
		require.Eventually(t, func() bool { return !r.tasks(run.ID)[0].Cancel }, 5*time.Second, 5*time.Millisecond)

		next := r.addressed(1, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		w.waitFor(2)
		assert.Equal(t, next[0].ID, w.taskIDs()[1])
		assert.Len(t, w.told(), 1, "a cancel is passed on once")
	})

	t.Run("WRK-063 a run goes only to a worker that listed its job", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		other := g.connect("other", workerOptions{slots: 9, jobs: []string{"another-job"}})
		engine := r.engine(r.q, r.q)
		_, err := engine.WorkerDispatch(within(t), r.run(), r.job)
		require.ErrorIs(t, err, ErrNoWorkerForJob)
		mine := g.connect("mine", workerOptions{slots: 1, jobs: []string{r.job.Slug}})
		engine.selector.Forget()
		_, err = engine.WorkerDispatch(within(t), r.run(), r.job)
		require.NoError(t, err)
		assert.Len(t, mine.taskIDs(), 1)
		assert.Empty(t, other.taskIDs())
	})
}

func TestGatewayReconnect(t *testing.T) {
	t.Run("WRK-125 a sent task the worker does not report is over, and one it reports goes on", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		first := g.connect("w1", workerOptions{slots: 3, work: neverAnswers})
		tasks := r.addressed(3, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		sent := first.waitFor(3)

		second := g.connect("w1", workerOptions{slots: 3, used: 1, work: neverAnswers, inFlight: []*workerv1.InFlightTask{
			{RunId: sent[1].GetRunId(), AssignmentId: sent[1].GetAssignmentId(), Attempt: sent[1].GetAttempt(), Status: "running"},
			{
				RunId: sent[2].GetRunId(), AssignmentId: sent[2].GetAssignmentId(), Attempt: sent[2].GetAttempt(), Status: "completed",
				OutputJson: []byte(`{"by":"reconnect"}`),
			},
		}})
		assert.Equal(t, "failed", r.tasks(tasks[0].RunID)[0].Status, "not reported")
		assert.Equal(t, "assigned", r.tasks(tasks[1].RunID)[0].Status, "still at work")
		done, err := r.q.ListAwaitedTasks(within(t), taskRoutingScope, idsOf(tasks), true)
		require.NoError(t, err)
		outputs := map[string]string{}
		for _, d := range done {
			if d.Result != nil {
				outputs[d.ID] = string(d.Result.Output)
			}
		}
		require.Len(t, outputs, 1)
		assert.JSONEq(t, `{"by":"reconnect"}`, outputs[tasks[2].ID])

		// One slot of three is taken by the task the worker kept, until it answers.
		more := r.addressed(3, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		require.Eventually(t, func() bool { return r.tasks(more[2].RunID)[0].Declined }, 5*time.Second, 5*time.Millisecond)
		second.waitFor(2)
		assert.Equal(t, idsOf(more[:2]), second.taskIDs())
		second.answer(sent[1])
		require.Eventually(t, func() bool {
			workers := g.server.registry.Snapshot()
			return len(workers) == 1 && workers[0].SlotsAvailable == 1
		}, 5*time.Second, time.Millisecond)
	})

	t.Run("WRK-125 an engine waits for a task its worker still has after a reconnect", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g1")
		first := g.connect("w1", workerOptions{slots: 1, work: neverAnswers})
		r.background(func(context.Context) {
			if !assert.Eventually(t, func() bool { return len(first.taskIDs()) == 1 }, 10*time.Second, time.Millisecond) {
				return
			}
			sent := first.assignments()[0]
			second := g.connect("w1", workerOptions{slots: 1, used: 1, work: neverAnswers, inFlight: []*workerv1.InFlightTask{
				{RunId: sent.GetRunId(), AssignmentId: sent.GetAssignmentId(), Attempt: sent.GetAttempt(), Status: "running"},
			}})
			second.answer(sent)
		})
		result, err := r.engine(r.q, r.q).WorkerDispatch(within(t), r.run(), r.job)
		require.NoError(t, err)
		assert.JSONEq(t, `{"by":"w1"}`, string(result.Output))
	})

	t.Run("WRK-250 busy workers that moved to another gateway are not offered a call", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g := r.liveGateway("g2")
		busy := make([]*fakeWorker, 5)
		for i := range busy {
			busy[i] = g.connect(fmt.Sprintf("busy-%d", i), workerOptions{slots: 1, used: 1, work: neverAnswers})
		}
		live := NewLiveWorkers(r.q, "engine")
		assert.Zero(t, live.SnapshotWorkerQueueAvailability().SlotsAvailable)
		engine, run := r.engine(r.q, r.q), r.run()
		_, err := engine.WorkerDispatch(within(t), run, r.job)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
		assert.Empty(t, r.tasks(run.ID), "no worker is asked for a slot it does not have")

		// The call of the earlier stream ends, and the next flush tells the engines.
		busy[0].sendResult(&workerv1.TaskResult{RunId: uuid.NewString(), AssignmentId: uuid.NewString(), Attempt: 1, Status: string(workertask.StatusSuccess)})
		require.Eventually(t, func() bool { return r.carriedSlots("busy-0") == 0 }, 10*time.Second, 5*time.Millisecond)
		require.Eventually(t, func() bool { return live.SnapshotWorkerQueueAvailability().SlotsAvailable == 1 }, 5*time.Second, 5*time.Millisecond)
	})

	t.Run("WRK-250 a call that is still an open task takes one slot and not two", func(t *testing.T) {
		r := newDeliveryRouting(t)
		g1, g2 := r.liveGateway("g1"), r.liveGateway("g2")
		first := g1.connect("w1", workerOptions{slots: 4, work: neverAnswers})
		r.addressed(1, "w1", "g1", "e")
		r.notify(GatewayChannel("g1"))
		sent := first.waitFor(1)[0]
		// Two slots are taken: one by the task, one by a call nobody knows of.
		second := g2.connect("w1", workerOptions{slots: 4, used: 2, work: neverAnswers, inFlight: []*workerv1.InFlightTask{
			{RunId: sent.GetRunId(), AssignmentId: sent.GetAssignmentId(), Attempt: sent.GetAttempt(), Status: "running"},
		}})
		assert.Equal(t, 1, r.carriedSlots("w1"))
		free := func(engineID string) int {
			return NewLiveWorkers(r.q, engineID).SnapshotWorkerQueueAvailability().SlotsAvailable
		}
		assert.Equal(t, 2, free("other"))
		second.answer(sent)
		require.Eventually(t, func() bool { return free("other") == 3 }, 10*time.Second, 5*time.Millisecond)
		assert.Equal(t, 1, r.carriedSlots("w1"))
	})

	t.Run("WRK-125 an engine ends the attempt of a worker that left with its task", func(t *testing.T) {
		r := newDeliveryRouting(t)
		w := r.liveGateway("g1").connect("w1", workerOptions{slots: 1, work: neverAnswers})
		r.background(func(context.Context) {
			assert.Eventually(t, func() bool { return len(w.taskIDs()) == 1 }, 10*time.Second, time.Millisecond)
			w.leave()
		})
		start := time.Now()
		_, err := r.engine(r.q, r.q).WorkerDispatch(within(t), r.run(), r.job)
		require.ErrorIs(t, err, ErrWorkerLost)
		assert.Less(t, time.Since(start), 5*time.Second, "the gateway says so, and nobody waits for a lease to end")
	})

	t.Run("WRK-125 a task queued on a replaced stream is declined and never sent", func(t *testing.T) {
		r := newDeliveryRouting(t)
		server := r.newServer("g1")
		svc := server.newWorkerService()
		svc.liveness, svc.logs, svc.audit, svc.acks = server.liveness, server.logs, server.audit, server.acks
		first := startLiveStream(t, svc, deliveryRawKey, "w1", []string{r.job.Queue}, 10)
		tasks := r.addressed(10, "w1", "g1", "e")
		// The scripted worker reads nothing, so the stream sends what its buffer holds and the rest waits.
		require.Equal(t, 10, server.delivery.deliver(within(t)))
		unsent := func() []string {
			server.registry.mu.Lock()
			defer server.registry.mu.Unlock()
			w := server.registry.workers[workerRegistryKey(r.projectID, "w1")]
			var ids []string
			for id := range w.tasks {
				if !w.handoff.sent(id) {
					ids = append(ids, id)
				}
			}
			return ids
		}
		var queued []string
		require.Eventually(t, func() bool { queued = unsent(); return len(queued) == 5 }, 5*time.Second, time.Millisecond,
			"four wait in the worker's buffer and one is being sent")

		startLiveStream(t, svc, deliveryRawKey, "w1", []string{r.job.Queue}, 10)
		var sent []string
		for {
			select {
			case msg := <-first.stream.sentCh:
				if a := msg.GetTaskAssignment(); a != nil {
					sent = append(sent, a.GetAssignmentId())
				}
				continue
			case <-time.After(200 * time.Millisecond):
			}
			break
		}
		for _, task := range tasks {
			row := r.tasks(task.RunID)[0]
			assert.Equal(t, "failed", row.Status)
			assert.Equal(t, slices.Contains(queued, task.ID), row.Declined)
			assert.NotEqual(t, row.Declined, slices.Contains(sent, task.ID), "a declined task was never sent")
		}
	})
}

// A task of a worker that moves between two gateways while engines send to it ends in one of three
// ways: it is never sent, it is sent once, or its attempt ends.
func TestGatewayHandoverRace(t *testing.T) {
	t.Run("WRK-125 a worker that moves while tasks arrive gets each at most once", func(t *testing.T) {
		r := newDeliveryRouting(t)
		gateways := []*liveGateway{r.liveGateway("g1"), r.liveGateway("g2")}
		const moves, perMove = 12, 8
		var streams []*fakeWorker
		current := "g1"
		streams = append(streams, gateways[0].connect("w1", workerOptions{slots: 50, work: neverAnswers}))
		var ids []string
		for i := range moves {
			arriving := tasks.New(t)
			var tasks []*domain.WorkerTask
			address := current
			arriving.Go(func() {
				tasks = r.addressed(perMove, "w1", address, "e")
				r.notify(GatewayChannel(address))
			})
			next := gateways[(i+1)%2]
			streams = append(streams, next.connect("w1", workerOptions{slots: 50, work: neverAnswers}))
			current = next.id
			arriving.Wait()
			ids = append(ids, idsOf(tasks)...)
		}
		// Addressed after the worker left, a row is no gateway's to claim; its engine takes it back.
		seen := map[string]int{}
		for _, s := range streams {
			for _, id := range s.taskIDs() {
				seen[id]++
			}
		}
		for _, id := range ids {
			assert.LessOrEqual(t, seen[id], 1, id)
		}
		var lost int
		require.NoError(t, r.env.DB.Pool.QueryRow(context.Background(), `
			SELECT count(*) FROM worker_tasks
			WHERE project_id = $1 AND status = 'assigned' AND delivered_at IS NOT NULL AND gateway_id <> $2`, r.projectID, current).Scan(&lost))
		assert.Zero(t, lost, "no sent task of an earlier stream stays open")
	})
}

func TestLocalFirstSendsToGateways(t *testing.T) {
	newAll := func(r *routing) (*workerService, *LocalFirst) {
		svc := newIntegrationService(r.q, noopPub{})
		engine := r.engine(r.q, r.q)
		live, ok := engine.selector.(*LiveWorkers)
		require.True(r.t, ok)
		return svc, NewLocalFirst(svc.registry, NewWorkerDispatcher(svc.registry, r.q, testTokenSigningKey, svc.resultChannels), live, engine)
	}

	t.Run("WRK-124 a process that has the worker itself sends it the run without a gateway", func(t *testing.T) {
		r := newDeliveryRouting(t)
		elsewhere := r.liveGateway("g1").connect("far", workerOptions{slots: 50})
		svc, all := newAll(r)
		near := startLiveStream(t, svc, deliveryRawKey, "near", []string{r.job.Queue}, 1)
		assert.Empty(t, r.workerRow("near").GatewayID)
		run := r.run()
		r.background(func(context.Context) {
			a := near.next(t).GetTaskAssignment()
			near.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
				RunId: a.GetRunId(), AssignmentId: a.GetAssignmentId(), Attempt: a.GetAttempt(), Status: string(workertask.StatusSuccess), OutputJson: []byte(`1`),
			}}})
		})
		result, err := all.WorkerDispatch(within(t), run, r.job)
		require.NoError(t, err)
		assert.JSONEq(t, `1`, string(result.Output))
		assert.Empty(t, elsewhere.taskIDs())
		rows := r.tasks(run.ID)
		require.Len(t, rows, 1)
		assert.Empty(t, rows[0].GatewayID)
	})

	t.Run("WRK-124 a process without the worker sends the run through the worker's gateway", func(t *testing.T) {
		r := newDeliveryRouting(t)
		_, all := newAll(r)
		_, err := all.WorkerDispatch(within(t), r.run(), r.job)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
		far := r.liveGateway("g1").connect("far", workerOptions{slots: 1})
		all.remote.selector.Forget()
		result, err := all.WorkerDispatch(within(t), r.run(), r.job)
		require.NoError(t, err)
		assert.JSONEq(t, `{"by":"far"}`, string(result.Output))
		assert.Len(t, far.taskIDs(), 1)
	})

	t.Run("WRK-124 the worker of another process that is no gateway is left to that process", func(t *testing.T) {
		r := newDeliveryRouting(t)
		other, _ := newAll(r)
		startLiveStream(t, other, deliveryRawKey, "theirs", []string{r.job.Queue}, 4)
		_, all := newAll(r)
		run := r.run()
		_, err := all.WorkerDispatch(within(t), run, r.job)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
		assert.Empty(t, r.tasks(run.ID))
	})
}
