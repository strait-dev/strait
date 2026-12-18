//go:build integration

package workers

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// routing is an engine and the gateways it sends to, which share the database and a table of
// channels that stands in for NOTIFY.
type routing struct {
	t         *testing.T
	env       *testutil.TestEnv
	q         *store.Queries
	projectID string
	job       *domain.Job

	mu       sync.Mutex
	channels map[string]chan struct{}
	// deaf drops every notification, so only polls find work.
	deaf bool
	// resultRetryWindow replaces the default of the gateways started after it is set.
	resultRetryWindow time.Duration
}

func newRouting(t *testing.T) *routing {
	t.Helper()
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)
	r := &routing{t: t, env: env, q: q, projectID: testutil.ID("routing-" + uuid.NewString()), channels: map[string]chan struct{}{}}
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: r.projectID, OrgID: "org-1", Name: "routing"}))
	r.job = testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &r.projectID})
	if r.job.Queue == "" {
		r.job.Queue = "default"
	}
	return r
}

func (r *routing) listen(channel string) chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.channels[channel] == nil {
		r.channels[channel] = make(chan struct{}, 1)
	}
	return r.channels[channel]
}

func (r *routing) notify(channel string) {
	if r.deaf {
		return
	}
	select {
	case r.listen(channel) <- struct{}{}:
	default:
	}
}

// engine starts the sender of a new engine.
func (r *routing) engine(s senderStore, live liveWorkerStore) *Sender {
	r.t.Helper()
	id := uuid.NewString()
	sender := NewSender(s, NewLiveWorkers(live, id), id, r.listen(EngineChannel(id)), r.notify)
	sender.waiter.poll = 50 * time.Millisecond
	r.background(sender.Run)
	return sender
}

func (r *routing) background(loop func(context.Context)) {
	r.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	wg := tasks.New(r.t)
	wg.Go(func() { loop(ctx) })
	r.t.Cleanup(func() { cancel(); wg.Wait() })
}

// worker writes the row of a worker whose stream ends in a gateway.
func (r *routing) worker(id, gatewayID string, slots int, jobs ...string) {
	r.t.Helper()
	ctx := context.Background()
	require.NoError(r.t, r.q.RegisterWorker(ctx, &domain.Worker{
		ID: id, ProjectID: r.projectID, QueueName: r.job.Queue, Queues: []string{r.job.Queue}, JobSlugs: jobs, SlotsTotal: slots,
		Status: domain.WorkerStatusActive,
	}))
	r.connect(id, gatewayID)
	r.lease(id, time.Minute)
}

func (r *routing) connect(workerID, gatewayID string) {
	r.t.Helper()
	_, err := r.env.DB.Pool.Exec(context.Background(),
		`UPDATE workers SET gateway_id = $1 WHERE id = $2 AND project_id = $3`, gatewayID, workerID, r.projectID)
	require.NoError(r.t, err)
}

// setStreamLease ends the lease of the worker's stream in left.
func setStreamLease(t *testing.T, ctx context.Context, env *testutil.TestEnv, projectID, workerID string, left time.Duration) {
	t.Helper()
	_, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET stream_lease_expires_at = $1 WHERE id = $2 AND project_id = $3`,
		time.Now().Add(left), workerID, projectID)
	require.NoError(t, err)
}

func (r *routing) lease(workerID string, left time.Duration) {
	r.t.Helper()
	setStreamLease(r.t, context.Background(), r.env, r.projectID, workerID, left)
}

// run creates a run an engine has claimed.
func (r *routing) run() *domain.JobRun {
	r.t.Helper()
	ctx := context.Background()
	running := domain.RunStateRunning
	run := testutil.BuildRun(r.job, &testutil.RunOpts{ID: new(uuid.Must(uuid.NewV7()).String()), Status: &running})
	run.ExecutionMode = domain.ExecutionModeWorker
	run.Payload = []byte(`{"n":1}`)
	require.NoError(r.t, r.q.CreateRun(ctx, run))
	_ = r.q.UpdateRunStatus(ctx, run.ID, run.Status, domain.RunStateRunning, map[string]any{"started_at": time.Now()})
	claimed, err := r.q.GetRun(ctx, run.ID)
	require.NoError(r.t, err)
	require.Equal(r.t, domain.RunStateRunning, claimed.Status)
	// GetRun leaves out the claim that the engine holds.
	require.NoError(r.t, r.env.DB.Pool.QueryRow(ctx, `
		UPDATE run_attempts SET lease_duration = interval '30 seconds', heartbeat_at = now()
		WHERE run_id = $1 AND outcome IS NULL RETURNING claim_generation`, run.ID).Scan(&claimed.ClaimGeneration))
	return claimed
}

type storedTask struct {
	ID, WorkerID, GatewayID, Status string
	Delivered, Declined, Cancel     bool
}

// tasks returns the task rows of a run in the order they were written.
func (r *routing) tasks(runID string) []storedTask {
	r.t.Helper()
	rows, err := r.env.DB.Pool.Query(context.Background(), `
		SELECT id::text, worker_id, COALESCE(gateway_id, ''), status, delivered_at IS NOT NULL, declined_at IS NOT NULL, cancel_requested_at IS NOT NULL
		FROM worker_tasks WHERE run_id = $1 ORDER BY id`, runID)
	require.NoError(r.t, err)
	defer rows.Close()
	var tasks []storedTask
	for rows.Next() {
		var s storedTask
		require.NoError(r.t, rows.Scan(&s.ID, &s.WorkerID, &s.GatewayID, &s.Status, &s.Delivered, &s.Declined, &s.Cancel))
		tasks = append(tasks, s)
	}
	require.NoError(r.t, rows.Err())
	return tasks
}

func (r *routing) callRecorded(runID string) bool {
	r.t.Helper()
	var recorded bool
	require.NoError(r.t, r.env.DB.Pool.QueryRow(context.Background(),
		`SELECT EXISTS (SELECT 1 FROM run_attempts WHERE run_id = $1 AND target IS NOT NULL)`, runID).Scan(&recorded))
	return recorded
}

// gateway is the delivery half of the contract in README.md, reduced to its statements.
type gateway struct {
	id string
	r  *routing
	// take decides about a claimed task: true sends it, false declines it.
	take func(store.GatewayTask) bool
	// silent leaves what it sent without an answer.
	silent bool

	mu       sync.Mutex
	sent     []store.GatewayTask
	canceled []store.GatewayCancel
}

func (r *routing) gateway(id string, g *gateway) *gateway {
	r.t.Helper()
	g.id, g.r = id, r
	wake := r.listen(GatewayChannel(id))
	r.background(func(ctx context.Context) {
		poll := time.NewTicker(50 * time.Millisecond)
		defer poll.Stop()
		for ctx.Err() == nil {
			g.pass(ctx)
			select {
			case <-ctx.Done():
			case <-wake:
			case <-poll.C:
			}
		}
	})
	return g
}

func (g *gateway) pass(ctx context.Context) {
	q := g.r.q
	tasks, err := q.ClaimGatewayTasks(ctx, taskRoutingScope, g.id, 10)
	if err != nil {
		return
	}
	for i := range tasks {
		task := tasks[i]
		if g.take != nil && !g.take(task) {
			engines, err := q.DeclineGatewayTasks(ctx, taskRoutingScope, g.id, []string{task.ID})
			assert.NoError(g.r.t, err)
			for _, engine := range engines {
				g.r.notify(EngineChannel(engine))
			}
			continue
		}
		g.mu.Lock()
		g.sent = append(g.sent, task)
		g.mu.Unlock()
		if !g.silent {
			g.answer(ctx, task)
		}
	}
	cancels, err := q.ListGatewayCancels(ctx, taskRoutingScope, g.id, nil, 10)
	if err != nil {
		return
	}
	for _, c := range cancels {
		g.mu.Lock()
		g.canceled = append(g.canceled, c)
		g.mu.Unlock()
		assert.NoError(g.r.t, q.FinishGatewayCancels(ctx, taskRoutingScope, g.id, []string{c.TaskID}))
	}
}

// answer stores a success, and reports whether the row took it.
func (g *gateway) answer(ctx context.Context, task store.GatewayTask) bool {
	stored, err := g.r.q.RecordWorkerAnswer(ctx, store.WorkerAnswer{
		TaskID: task.ID, WorkerID: task.WorkerID, ProjectID: task.ProjectID, RunID: task.RunID, Attempt: task.Attempt,
		Status: workertask.StatusSuccess, Output: []byte(`{"by":"` + task.WorkerID + `"}`), DurationMS: 3,
	})
	assert.NoError(g.r.t, err)
	g.r.notify(EngineChannel(task.EngineID))
	return stored.Stored
}

func (g *gateway) got() []store.GatewayTask {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]store.GatewayTask(nil), g.sent...)
}

func (g *gateway) told() []store.GatewayCancel {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]store.GatewayCancel(nil), g.canceled...)
}

func within(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestSenderRoutesAcrossGateways(t *testing.T) {
	t.Run("WRK-124 a run reaches a worker on another process once and its result returns", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "g1", 4)
		g1, g2 := r.gateway("g1", &gateway{}), r.gateway("g2", &gateway{})
		engine := r.engine(r.q, r.q)
		run := r.run()

		result, err := engine.WorkerDispatch(within(t), run, r.job)
		require.NoError(t, err)
		assert.True(t, result.Succeeded())
		assert.JSONEq(t, `{"by":"w1"}`, string(result.Output))
		sent := g1.got()
		require.Len(t, sent, 1)
		assert.Empty(t, g2.got(), "only the gateway the task names takes it")
		assert.Equal(t, run.ID, sent[0].RunID)
		assert.JSONEq(t, `{"n":1}`, string(sent[0].Payload))
		assert.Equal(t, result.AssignmentID, sent[0].ID)

		assignment, err := assignmentSigner{jwtSigningKey: "key"}.assignment(sent[0], time.Now())
		require.NoError(t, err)
		assert.Equal(t, r.job.Slug, assignment.GetJobSlug())
		assert.NotEmpty(t, assignment.GetRunTokenJwt())
		assert.NotEmpty(t, assignment.GetIdempotencyKey())
		assert.Positive(t, assignment.GetTimeoutSecs())

		require.NoError(t, engine.CompleteWorkerTask(within(t), result, domain.WorkerTaskStatusCompleted))
		tasks := r.tasks(run.ID)
		require.Len(t, tasks, 1)
		assert.Equal(t, "completed", tasks[0].Status)
		assert.True(t, r.callRecorded(run.ID))
	})

	t.Run("WRK-124 a retry is a task of its own and pushes nothing twice", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "g1", 4)
		g1 := r.gateway("g1", &gateway{})
		engine := r.engine(r.q, r.q)
		run := r.run()
		_, err := engine.WorkerDispatch(within(t), run, r.job)
		require.NoError(t, err)
		run.Attempt++
		_, err = engine.WorkerDispatch(within(t), run, r.job)
		require.NoError(t, err)
		sent := g1.got()
		require.Len(t, sent, 2)
		assert.NotEqual(t, sent[0].ID, sent[1].ID)
		assert.Equal(t, sent[0].Attempt+1, sent[1].Attempt)
		assert.Equal(t, sent[0].Call.IdempotencyKey, sent[1].Call.IdempotencyKey)
	})

	t.Run("WRK-124 every lost notification costs a poll and nothing else", func(t *testing.T) {
		r := newRouting(t)
		r.deaf = true
		r.worker("w1", "g1", 4)
		r.gateway("g1", &gateway{})
		result, err := r.engine(r.q, r.q).WorkerDispatch(within(t), r.run(), r.job)
		require.NoError(t, err)
		assert.True(t, result.Succeeded())
	})

	t.Run("WRK-125 a declined task goes to another worker in the same attempt", func(t *testing.T) {
		r := newRouting(t)
		r.worker("full", "g1", 9)
		r.worker("free", "g2", 1)
		g1 := r.gateway("g1", &gateway{take: func(store.GatewayTask) bool { return false }})
		g2 := r.gateway("g2", &gateway{})
		run := r.run()
		result, err := r.engine(r.q, r.q).WorkerDispatch(within(t), run, r.job)
		require.NoError(t, err)
		assert.JSONEq(t, `{"by":"free"}`, string(result.Output))
		assert.Empty(t, g1.got())
		require.Len(t, g2.got(), 1)
		tasks := r.tasks(run.ID)
		require.Len(t, tasks, 2)
		assert.Equal(t, storedTask{ID: tasks[0].ID, WorkerID: "full", GatewayID: "g1", Status: "failed", Delivered: true, Declined: true}, tasks[0])
		assert.Equal(t, run.Attempt, g2.got()[0].Attempt)
	})

	t.Run("WRK-124 a call nobody takes costs no attempt and is offered to a fixed number of workers", func(t *testing.T) {
		r := newRouting(t)
		for _, id := range []string{"a", "b", "c", "d", "e", "f"} {
			r.worker(id, "g1", 1)
		}
		r.gateway("g1", &gateway{take: func(store.GatewayTask) bool { return false }})
		run := r.run()
		_, err := r.engine(r.q, r.q).WorkerDispatch(within(t), run, r.job)
		require.ErrorIs(t, err, ErrCallNotSent)
		require.NotErrorIs(t, err, ErrWorkerLost)
		assert.Len(t, r.tasks(run.ID), 1+maxReroutes)
		assert.False(t, r.callRecorded(run.ID), "no worker got the call, so the run owes nothing for it")
	})

	t.Run("WRK-124 a run whose last worker declined stays queued", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "g1", 1)
		r.gateway("g1", &gateway{take: func(store.GatewayTask) bool { return false }})
		run := r.run()
		_, err := r.engine(r.q, r.q).WorkerDispatch(within(t), run, r.job)
		require.ErrorIs(t, err, ErrCallNotSent)
		assert.False(t, r.callRecorded(run.ID))
	})

	t.Run("WRK-127 a task a dead gateway never claimed goes to another worker", func(t *testing.T) {
		r := newRouting(t)
		r.worker("dead", "gone", 9)
		r.worker("alive", "g2", 1)
		g2 := r.gateway("g2", &gateway{})
		engine := r.engine(r.q, r.q)
		run := r.run()
		r.background(func(context.Context) {
			assert.Eventually(t, func() bool { return len(r.tasks(run.ID)) == 1 }, 10*time.Second, 5*time.Millisecond)
			r.lease("dead", -time.Second)
		})
		result, err := engine.WorkerDispatch(within(t), run, r.job)
		require.NoError(t, err)
		assert.JSONEq(t, `{"by":"alive"}`, string(result.Output))
		require.Len(t, g2.got(), 1)
		claimed, err := r.q.ClaimGatewayTasks(within(t), taskRoutingScope, "gone", 10)
		require.NoError(t, err)
		assert.Empty(t, claimed, "a task taken back is never sent, even by a gateway that comes back")
	})

	t.Run("WRK-127 a task sent to a worker that went away ends the attempt and refuses a late answer", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "g1", 9)
		r.worker("w2", "g2", 1)
		g1, g2 := r.gateway("g1", &gateway{silent: true}), r.gateway("g2", &gateway{})
		engine := r.engine(r.q, r.q)
		run := r.run()
		r.background(func(context.Context) {
			assert.Eventually(t, func() bool { return len(g1.got()) == 1 }, 10*time.Second, 5*time.Millisecond)
			r.lease("w1", -time.Second)
		})
		_, err := engine.WorkerDispatch(within(t), run, r.job)
		require.ErrorIs(t, err, ErrWorkerLost)
		assert.Empty(t, g2.got(), "the first worker may have done the work, so no other gets it in this attempt")
		assert.False(t, g1.answer(within(t), g1.got()[0]))
		assert.True(t, r.callRecorded(run.ID), "a call that was sent is owed")
	})

	t.Run("WRK-127 a worker that moved before its task was claimed gets it at its new gateway", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "old", 1)
		g2 := r.gateway("g2", &gateway{})
		run := r.run()
		r.background(func(context.Context) {
			assert.Eventually(t, func() bool { return len(r.tasks(run.ID)) == 1 }, 10*time.Second, 5*time.Millisecond)
			r.connect("w1", "g2")
		})
		_, err := r.engine(r.q, r.q).WorkerDispatch(within(t), run, r.job)
		require.NoError(t, err)
		require.Len(t, g2.got(), 1)
		old, err := r.q.ClaimGatewayTasks(within(t), taskRoutingScope, "old", 10)
		require.NoError(t, err)
		assert.Empty(t, old)
	})

	t.Run("WRK-127 a gateway does not claim the task of a worker that left it", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "old", 1)
		run := r.run()
		require.NoError(t, r.q.CreateWorkerTask(within(t), &domain.WorkerTask{
			ID: uuid.NewString(), WorkerID: "w1", RunID: run.ID, ProjectID: r.projectID, Status: domain.WorkerTaskStatusAssigned,
			GatewayID: "old", EngineID: "e", Call: &domain.WorkerCall{},
		}))
		r.connect("w1", "new")
		for _, gatewayID := range []string{"old", "new"} {
			tasks, err := r.q.ClaimGatewayTasks(within(t), taskRoutingScope, gatewayID, 10)
			require.NoError(t, err)
			assert.Empty(t, tasks, gatewayID)
		}
	})

	t.Run("WRK-124 a cancel reaches the gateway the worker is at now", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "g1", 1)
		g1, g2 := r.gateway("g1", &gateway{silent: true}), r.gateway("g2", &gateway{})
		run := r.run()
		ctx, cancel := context.WithCancel(within(t))
		r.background(func(context.Context) {
			assert.Eventually(t, func() bool { return len(g1.got()) == 1 }, 10*time.Second, 5*time.Millisecond)
			r.connect("w1", "g2")
			cancel()
		})
		_, err := r.engine(r.q, r.q).WorkerDispatch(ctx, run, r.job)
		require.ErrorIs(t, err, context.Canceled)
		require.Eventually(t, func() bool { return len(g2.told()) == 1 }, 10*time.Second, 5*time.Millisecond)
		assert.Equal(t, run.ID, g2.told()[0].RunID)
		assert.Empty(t, g1.told())
		require.Eventually(t, func() bool { return !r.tasks(run.ID)[0].Cancel }, 10*time.Second, 5*time.Millisecond)
		assert.Len(t, g2.told(), 1, "a cancel is passed on once")
	})

	t.Run("WRK-254 an answer that is stored when the engine stops waiting is its result", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "g1", 1)
		g1 := r.gateway("g1", &gateway{})
		run := r.run()
		ctx, cancel := context.WithCancel(within(t))
		r.background(func(context.Context) {
			assert.Eventually(t, func() bool {
				tasks := r.tasks(run.ID)
				return len(tasks) == 1 && tasks[0].Status == "result_received"
			}, 10*time.Second, 5*time.Millisecond)
			cancel()
		})
		id := uuid.NewString()
		// Nothing runs the waiter, as when the wake and the end of the call come together.
		result, err := NewSender(r.q, NewLiveWorkers(r.q, id), id, nil, r.notify).WorkerDispatch(ctx, run, r.job)
		require.NoError(t, err)
		assert.JSONEq(t, `{"by":"w1"}`, string(result.Output))
		assert.Equal(t, "result_received", r.tasks(run.ID)[0].Status)
		assert.Empty(t, g1.told(), "a worker that answered is not told to stop")
	})

	t.Run("WRK-124 a cancel before the claim is never sent and costs nothing", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "asleep", 1)
		run := r.run()
		ctx, cancel := context.WithCancel(within(t))
		r.background(func(context.Context) {
			assert.Eventually(t, func() bool { return len(r.tasks(run.ID)) == 1 }, 10*time.Second, 5*time.Millisecond)
			cancel()
		})
		_, err := r.engine(r.q, r.q).WorkerDispatch(ctx, run, r.job)
		require.ErrorIs(t, err, context.Canceled)
		tasks := r.tasks(run.ID)
		assert.Equal(t, "failed", tasks[0].Status)
		assert.False(t, tasks[0].Cancel, "no worker has to be told")
		assert.False(t, r.callRecorded(run.ID))
		claimed, err := r.q.ClaimGatewayTasks(within(t), taskRoutingScope, "asleep", 10)
		require.NoError(t, err)
		assert.Empty(t, claimed)
	})

	t.Run("WRK-063 an engine sends a job only to a worker that listed it", func(t *testing.T) {
		r := newRouting(t)
		r.worker("other", "g1", 9, "another-job")
		r.gateway("g1", &gateway{})
		engine := r.engine(r.q, r.q)
		_, err := engine.WorkerDispatch(within(t), r.run(), r.job)
		require.ErrorIs(t, err, ErrNoWorkerForJob)
		r.worker("mine", "g1", 1, r.job.Slug)
		engine.selector.Forget()
		result, err := engine.WorkerDispatch(within(t), r.run(), r.job)
		require.NoError(t, err)
		assert.JSONEq(t, `{"by":"mine"}`, string(result.Output))
	})
}

func TestSenderRacesOfClaim(t *testing.T) {
	// The claim, the withdrawal and a second claim of one task at the same time: exactly one wins.
	t.Run("WRK-124 a task is claimed or taken back, never both", func(t *testing.T) {
		r := newRouting(t)
		r.worker("w1", "g1", 100)
		scope, err := store.NewProjectScope(r.projectID)
		require.NoError(t, err)
		for range 30 {
			task := &domain.WorkerTask{
				ID: uuid.Must(uuid.NewV7()).String(), WorkerID: "w1", RunID: r.run().ID, ProjectID: r.projectID,
				Status: domain.WorkerTaskStatusAssigned, GatewayID: "g1", EngineID: "e", Call: &domain.WorkerCall{},
			}
			require.NoError(t, r.q.CreateWorkerTask(within(t), task))
			var mu sync.Mutex
			wins := 0
			wg := tasks.New(t)
			for range 3 {
				wg.Go(func() {
					claimed, err := r.q.ClaimGatewayTasks(within(t), taskRoutingScope, "g1", 10)
					assert.NoError(t, err)
					mu.Lock()
					defer mu.Unlock()
					wins += len(claimed)
				})
			}
			wg.Go(func() {
				back, err := r.q.WithdrawWorkerTask(within(t), scope, task.ID)
				assert.NoError(t, err)
				mu.Lock()
				defer mu.Unlock()
				if back {
					wins++
				}
			})
			wg.Wait()
			require.Equal(t, 1, wins)
		}
	})
}

// heldStore keeps the first statement of each kind under way until the rest of a batch waits.
type heldStore struct {
	*store.Queries
	reads, writes sync.Once
	reading       chan struct{} // closed when the first read is under way
	hold          func(waiting func() int)
	sender        *Sender
}

func (h *heldStore) ListRoutableWorkers(ctx context.Context, system store.SystemScope, engineID string) ([]store.RoutableWorker, error) {
	live, _ := h.sender.selector.(*LiveWorkers)
	h.reads.Do(func() {
		close(h.reading)
		h.hold(live.reads.Waiting)
	})
	return h.Queries.ListRoutableWorkers(ctx, system, engineID)
}

func (h *heldStore) CreateWorkerTasks(ctx context.Context, system store.SystemScope, tasks []*domain.WorkerTask) ([]bool, error) {
	// The first write may already hold more than one task, so those it carries count too.
	h.writes.Do(func() {
		h.hold(func() int { return h.sender.recorder.group.Waiting() + len(tasks) - 1 })
	})
	return h.Queries.CreateWorkerTasks(ctx, system, tasks)
}

func TestSenderCostOfABatch(t *testing.T) {
	t.Run("WRK-125 routing a claimed batch takes the same round trips whatever its size", func(t *testing.T) {
		for _, runs := range []int{2, 60} {
			r := newRouting(t)
			r.worker("w1", "asleep", 1000)
			config := r.env.DB.Pool.Config()
			counter := &testutil.RoundTrips{}
			config.ConnConfig.Tracer = counter
			pool, err := pgxpool.NewWithConfig(context.Background(), config)
			require.NoError(t, err)
			t.Cleanup(pool.Close)

			held := &heldStore{Queries: store.New(pool), reading: make(chan struct{})}
			held.hold = func(waiting func() int) {
				assert.Eventually(t, func() bool { return waiting() == runs-1 }, 10*time.Second, time.Millisecond)
			}
			id := uuid.NewString()
			// Nothing runs the waiter, so only the routing is counted.
			held.sender = NewSender(held, NewLiveWorkers(held, id), id, nil, func(string) {})
			claimed := make([]*domain.JobRun, runs)
			for i := range claimed {
				claimed[i] = r.run()
			}
			ctx, cancel := context.WithCancel(within(t))
			counter.Reset()
			wg := tasks.New(t)
			for i, run := range claimed {
				wg.Go(func() { _, _ = held.sender.WorkerDispatch(ctx, run, r.job) })
				if i == 0 {
					// The first run reads alone, and every other run waits behind it.
					select {
					case <-held.reading:
					case <-ctx.Done():
						require.Fail(t, "the first run never read the live workers")
					}
				}
			}
			var open int
			require.Eventually(t, func() bool {
				require.NoError(t, r.env.DB.Pool.QueryRow(ctx,
					`SELECT count(*) FROM worker_tasks WHERE project_id = $1 AND status = 'assigned'`, r.projectID).Scan(&open))
				return open == runs
			}, 10*time.Second, 5*time.Millisecond)
			trips := counter.Statements()
			assert.GreaterOrEqual(t, trips, int64(2), "%d runs: one read of the live workers and a write of the task rows", runs)
			assert.LessOrEqual(t, trips, int64(3), "%d runs: one read of the live workers and at most two writes of the task rows", runs)

			// DISP-019: what waits for an answer holds no connection, so no transaction either.
			require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, 10*time.Second, time.Millisecond,
				"runs that wait for their workers hold no connection")
			cancel()
			wg.Wait()
		}
	})
}

func TestGatewaySweepsLeaveRoutedTasks(t *testing.T) {
	// The engine that waits for a task moves its run. A gateway that did too would give the run two
	// owners.
	t.Run("WRK-124 a gateway requeues no run an engine in another process holds", func(t *testing.T) {
		r := newRouting(t)
		ctx := within(t)
		r.worker("w1", "g1", 4)
		run := r.run()
		require.NoError(t, r.q.CreateWorkerTask(ctx, &domain.WorkerTask{
			ID: uuid.NewString(), WorkerID: "w1", RunID: run.ID, ProjectID: r.projectID, Attempt: run.Attempt,
			Status: domain.WorkerTaskStatusAssigned, GatewayID: "g1", EngineID: "e", Call: &domain.WorkerCall{},
		}))
		lost, err := r.q.RequeueOpenWorkerTasks(ctx, "w1", r.projectID, "disconnected")
		require.NoError(t, err)
		assert.Zero(t, lost.Tasks)
		r.lease("w1", -time.Minute)
		lost, err = r.q.RecoverStaleWorkerTasks(ctx, time.Now().Add(time.Minute), "stale")
		require.NoError(t, err)
		assert.Zero(t, lost.Tasks)
		assert.Equal(t, "assigned", r.tasks(run.ID)[0].Status)

		_, err = r.env.DB.Pool.Exec(ctx, `UPDATE run_attempts SET heartbeat_at = now() - interval '1 day' WHERE run_id = $1`, run.ID)
		require.NoError(t, err)
		lost, err = r.q.RecoverStaleWorkerTasks(ctx, time.Now().Add(time.Minute), "stale")
		require.NoError(t, err)
		assert.Equal(t, int64(1), lost.Tasks, "the engine is dead once nobody beats for the attempt")
	})

	// Which answers still move a run is for the finalizer, which needs the claim the task was given for.
	t.Run("WRK-124 the answer of an earlier attempt is claimed with its own attempt and claim, so that it can be closed", func(t *testing.T) {
		r := newRouting(t)
		ctx := within(t)
		r.worker("w1", "g1", 4)
		run := r.run()
		task := &domain.WorkerTask{
			ID: uuid.NewString(), WorkerID: "w1", RunID: run.ID, ProjectID: r.projectID, Attempt: run.Attempt + 1,
			Status: domain.WorkerTaskStatusAssigned, Call: &domain.WorkerCall{Claim: 7},
		}
		require.NoError(t, r.q.CreateWorkerTask(ctx, task))
		stored, err := r.q.RecordWorkerAnswer(ctx, store.WorkerAnswer{
			TaskID: task.ID, WorkerID: "w1", ProjectID: r.projectID, RunID: run.ID, Attempt: task.Attempt, Status: "success",
		})
		require.NoError(t, err)
		require.True(t, stored.Stored)
		late, err := r.q.ClaimRecoverableWorkerTaskResults(ctx, time.Now().Add(time.Minute), 10)
		require.NoError(t, err)
		require.Len(t, late, 1)
		assert.Equal(t, run.Attempt+1, late[0].Attempt)
		assert.EqualValues(t, 7, late[0].Claim())
	})
	// A run that its engine left behind is moved by the reaper, which knows nothing of task rows. The
	// row counts as a taken slot of its worker until something closes it.
	t.Run("WRK-126 the rows of an engine that died stop holding slots of their workers", func(t *testing.T) {
		r := newRouting(t)
		ctx := within(t)
		r.worker("w1", "g1", 2)
		waiting, sent := r.run(), r.run()
		for _, run := range []*domain.JobRun{sent, waiting} {
			require.NoError(t, r.q.CreateWorkerTask(ctx, &domain.WorkerTask{
				ID: uuid.Must(uuid.NewV7()).String(), WorkerID: "w1", RunID: run.ID, ProjectID: r.projectID, Attempt: run.Attempt,
				Status: domain.WorkerTaskStatusAssigned, GatewayID: "g1", EngineID: "dead", Call: &domain.WorkerCall{},
			}))
			if run == sent {
				claimed, err := r.q.ClaimGatewayTasks(ctx, taskRoutingScope, "g1", 10)
				require.NoError(t, err)
				require.Len(t, claimed, 1)
			}
		}
		_, err := r.env.DB.Pool.Exec(ctx, `
			UPDATE run_attempts SET outcome = 'failed', finished_at = now() WHERE run_id = ANY ($1::uuid[])`, []string{sent.ID, waiting.ID})
		require.NoError(t, err)
		_, err = r.env.DB.Pool.Exec(ctx, `UPDATE runs SET attempt = attempt + 1 WHERE id = ANY ($1::uuid[])`, []string{sent.ID, waiting.ID})
		require.NoError(t, err)
		open := func() int {
			found, err := r.q.ListRoutableWorkers(ctx, taskRoutingScope, "alive")
			require.NoError(t, err)
			require.Len(t, found, 1)
			return found[0].OpenTasks
		}
		require.Equal(t, 2, open())

		lost, err := r.q.RecoverStaleWorkerTasks(ctx, time.Now().Add(-time.Minute), "stale")
		require.NoError(t, err)
		assert.Zero(t, lost.Tasks, "a live engine that is about to close its row gets the time to")
		_, err = r.env.DB.Pool.Exec(ctx, `UPDATE worker_tasks SET assigned_at = now() - interval '2 minutes' WHERE project_id = $1`, r.projectID)
		require.NoError(t, err)
		_, err = r.env.DB.Pool.Exec(ctx, `UPDATE run_attempts SET finished_at = now() - interval '2 minutes' WHERE project_id = $1`, r.projectID)
		require.NoError(t, err)
		lost, err = r.q.RecoverStaleWorkerTasks(ctx, time.Now().Add(-time.Minute), "stale")
		require.NoError(t, err)
		assert.Equal(t, int64(2), lost.Tasks)
		assert.Empty(t, lost.RequeuedRunIDs, "the reaper has moved the runs")
		assert.Zero(t, open())
		cancels, err := r.q.ListGatewayCancels(ctx, taskRoutingScope, "g1", nil, 10)
		require.NoError(t, err)
		require.Len(t, cancels, 1, "a worker that may still run the task is told to stop, and one that never got it is not")
		assert.Equal(t, sent.ID, cancels[0].RunID)

		ref := store.ActiveWorkerRef{WorkerID: cancels[0].WorkerID, ProjectID: r.projectID}
		for name, c := range map[string]struct {
			full []store.ActiveWorkerRef
			want int
		}{
			"the worker itself":             {full: []store.ActiveWorkerRef{{WorkerID: "x", ProjectID: r.projectID}, ref}, want: 0},
			"its name in another project":   {full: []store.ActiveWorkerRef{{WorkerID: ref.WorkerID, ProjectID: uuid.NewString()}}, want: 1},
			"another worker of the project": {full: []store.ActiveWorkerRef{{WorkerID: "x", ProjectID: r.projectID}}, want: 1},
		} {
			cancels, err := r.q.ListGatewayCancels(ctx, taskRoutingScope, "g1", c.full, 10)
			require.NoError(t, err)
			assert.Len(t, cancels, c.want, "WRK-255: without %s", name)
		}
	})

	t.Run("WRK-067 the lost task of an earlier attempt is closed and leaves the run alone", func(t *testing.T) {
		r := newRouting(t)
		ctx := within(t)
		r.worker("lost", "", 2)
		r.worker("lost-current", "", 2)
		behind, current := r.run(), r.run()
		for workerID, run := range map[string]*domain.JobRun{"lost": behind, "lost-current": current} {
			require.NoError(t, r.q.CreateWorkerTask(ctx, &domain.WorkerTask{
				ID: uuid.Must(uuid.NewV7()).String(), WorkerID: workerID, RunID: run.ID, ProjectID: r.projectID, Attempt: run.Attempt,
				Status: domain.WorkerTaskStatusAssigned,
			}))
		}
		_, err := r.env.DB.Pool.Exec(ctx, `UPDATE runs SET attempt = attempt + 1 WHERE id = $1`, behind.ID)
		require.NoError(t, err)
		_, err = r.env.DB.Pool.Exec(ctx,
			`UPDATE workers SET last_seen_at = now() - interval '1 hour', stream_lease_expires_at = NULL WHERE project_id = $1`, r.projectID)
		require.NoError(t, err)
		lost, err := r.q.RecoverStaleWorkerTasks(ctx, time.Now().Add(-time.Minute), "stale")
		require.NoError(t, err)
		assert.Equal(t, int64(2), lost.Tasks)
		assert.Equal(t, []string{current.ID}, lost.RequeuedRunIDs)
		got, err := r.q.GetRun(ctx, behind.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, got.Status)
		assert.Equal(t, behind.Attempt+1, got.Attempt)
		assert.Equal(t, "failed", r.tasks(behind.ID)[0].Status)
	})
}
