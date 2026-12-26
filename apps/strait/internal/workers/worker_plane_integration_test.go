//go:build integration

package workers

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// liveStream is one worker stream served by a workerService, driven by a
// scripted worker over an in-memory stream.
type liveStream struct {
	stream   *blockingWorkerStream
	done     chan error
	workerID string
	cancel   context.CancelFunc
	// connected is the message the gateway sent after the registration ack.
	connected *workerv1.Connected
}

func newIntegrationService(q *store.Queries, pub pubsub.Publisher) *workerService {
	return &workerService{
		queries:         q,
		pub:             pub,
		registry:        NewConnectionRegistry(),
		resultChannels:  NewResultChannelRegistry(),
		acks:            newTaskAcks(q),
		answers:         newAnswerRecorder(q),
		besideLoop:      &resultPlaces{},
		tokenSigningKey: testTokenSigningKey,
	}
}

// startLiveStream connects a scripted worker and returns once the registration
// ack arrives.
func startLiveStream(t *testing.T, svc *workerService, rawKey, workerID string, queues []string, slots int32) *liveStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stream := newBlockingWorkerStream(ctx, rawKey)
	live := &liveStream{stream: stream, done: make(chan error, 1), workerID: workerID, cancel: cancel}
	ended := make(chan struct{})
	acks := tasks.New(t)
	acks.Go(func() { svc.acks.run(ctx) })
	t.Cleanup(acks.Wait)
	t.Cleanup(func() {
		// What the stream does last must not run into the next test.
		cancel()
		select {
		case <-ended:
		case <-time.After(10 * time.Second):
			assert.Fail(t, "the stream did not end", "worker %s", workerID)
		}
	})
	stream.recvCh <- &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Registration{
		Registration: &workerv1.WorkerRegistration{
			ProtocolVersion: testProtocolVersion, WorkerId: workerID, Name: "scripted", Hostname: "host-" + workerID, SdkVersion: "1.0.0",
			SdkLanguage: "go", Queues: queues, SlotsTotal: slots, SlotsAvailable: slots,
		},
	}}
	go func() {
		defer close(ended)
		live.done <- svc.StreamTasks(stream)
	}()
	select {
	case msg := <-stream.sentCh:
		require.NotNil(t, msg.GetAck(), "the first server message is the registration ack")
		require.Equal(t, workerID, msg.GetAck().Id)
	case err := <-live.done:
		require.FailNow(t, "stream ended before the registration ack", "%v", err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for the registration ack")
	}
	live.connected = live.next(t).GetConnected()
	require.NotNil(t, live.connected, "the second server message is connected")
	return live
}

// next returns the next message the gateway sent.
func (l *liveStream) next(t *testing.T) *workerv1.ServerMessage {
	t.Helper()
	select {
	case msg := <-l.stream.sentCh:
		return msg
	case err := <-l.done:
		require.FailNow(t, "stream ended before the next server message", "%v", err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for a server message")
	}
	return nil
}

func (l *liveStream) send(msg *workerv1.WorkerMessage) { l.stream.recvCh <- msg }

func (l *liveStream) requireEnds(t *testing.T, within time.Duration) error {
	t.Helper()
	select {
	case err := <-l.done:
		return err
	case <-time.After(within):
		require.FailNow(t, "stream did not end", "worker %s", l.workerID)
		return nil
	}
}

func (l *liveStream) requireOpen(t *testing.T, for_ time.Duration) {
	t.Helper()
	select {
	case err := <-l.done:
		require.FailNow(t, "stream ended unexpectedly", "worker %s: %v", l.workerID, err)
	case <-time.After(for_):
	}
}

func workerRowStatus(t *testing.T, ctx context.Context, env *testutil.TestEnv, projectID, workerID string) string {
	t.Helper()
	var status string
	require.NoError(t, env.DB.Pool.QueryRow(ctx,
		`SELECT status FROM workers WHERE id = $1 AND project_id = $2`, workerID, projectID).Scan(&status))
	return status
}

func workerTaskRowStatus(t *testing.T, ctx context.Context, env *testutil.TestEnv, taskID string) string {
	t.Helper()
	var status string
	require.NoError(t, env.DB.Pool.QueryRow(ctx, `SELECT status FROM worker_tasks WHERE id = $1`, taskID).Scan(&status))
	return status
}

func TestIntegration_WorkerPlane_HeartbeatWindow(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	t.Run("WRK-067 a worker row just inside the window stays and one just outside is stale", func(t *testing.T) {
		const timeout = 30 * time.Second

		inProject, inWorker, inRun, inTask := seedRunWithTask(t, ctx, q, env)
		outProject, outWorker, outRun, outTask := seedRunWithTask(t, ctx, q, env)
		for _, seed := range []struct {
			project, worker string
			seconds         int
		}{
			{inProject, inWorker, 29},
			{outProject, outWorker, 31},
		} {
			_, err := env.DB.Pool.Exec(ctx,
				`UPDATE workers SET last_seen_at = NOW() - make_interval(secs => $3), stream_lease_expires_at = NULL
				 WHERE id = $1 AND project_id = $2`, seed.worker, seed.project, seed.seconds)
			require.NoError(t, err)
		}

		sweepOnce(ctx, NewConnectionRegistry(), q, timeout, nil)

		assert.Equal(t, "active", workerRowStatus(t, ctx, env, inProject, inWorker), "29 s of silence is inside the 30 s window")
		assert.Equal(t, domain.WorkerTaskStatusAssigned, domain.WorkerTaskStatus(workerTaskRowStatus(t, ctx, env, inTask)))
		inRunRow, err := q.GetRun(ctx, inRun)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, inRunRow.Status, "an attempt inside the window is not lost")

		assert.Equal(t, "offline", workerRowStatus(t, ctx, env, outProject, outWorker), "31 s of silence is outside the window")
		assert.Equal(t, domain.WorkerTaskStatusFailed, domain.WorkerTaskStatus(workerTaskRowStatus(t, ctx, env, outTask)))
		outRunRow, err := q.GetRun(ctx, outRun)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, outRunRow.Status, "the lost attempt goes back to queued to retry")
	})

	t.Run("WRK-067 a connected stream that sent a message inside the window stays and a silent one is closed", func(t *testing.T) {
		const window = 250 * time.Millisecond
		projectID := testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
		seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-"+projectID), "strait_heartbeatWindowKey0001")
		svc := newIntegrationService(q, &noopPublisher{})

		silent := startLiveStream(t, svc, "strait_heartbeatWindowKey0001", "silent-worker", []string{"default"}, 2)
		chatty := startLiveStream(t, svc, "strait_heartbeatWindowKey0001", "chatty-worker", []string{"default"}, 2)
		time.Sleep(2 * window)
		chatty.send(heartbeatMessage())
		time.Sleep(20 * time.Millisecond)

		sweepOnce(ctx, svc.registry, q, window, nil)

		err := silent.requireEnds(t, 3*time.Second)
		require.ErrorIs(t, err, errWorkerHeartbeatTimeout)
		assert.Equal(t, "heartbeat_timeout", streamDisconnectReason(err))
		chatty.requireOpen(t, 200*time.Millisecond)
		require.Len(t, svc.registry.Snapshot(), 1)
		assert.Equal(t, "chatty-worker", svc.registry.Snapshot()[0].WorkerID)
		assert.Equal(t, "offline", workerRowStatus(t, ctx, env, projectID, "silent-worker"))
		assert.Equal(t, "active", workerRowStatus(t, ctx, env, projectID, "chatty-worker"))
		chatty.cancel()
	})

	t.Run("WRK-068 an idle silent worker is marked stale and removed from selection and no run is affected", func(t *testing.T) {
		const window = 200 * time.Millisecond
		projectID, otherWorker, otherRun, otherTask := seedRunWithTask(t, ctx, q, env)
		keyProject := testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
		seedGRPCAPIKey(t, ctx, q, keyProject, testutil.ID("key-"+keyProject), "strait_idleSilentWorkerKey01")
		svc := newIntegrationService(q, &noopPublisher{})

		idle := startLiveStream(t, svc, "strait_idleSilentWorkerKey01", "idle-worker", []string{"default"}, 4)
		_, _, ok := reserveWorker(svc.registry, keyProject, "default", "")
		require.True(t, ok, "before the silence the worker is selectable")
		svc.registry.IncrementProjectSlots(keyProject, "idle-worker")

		time.Sleep(2 * window)
		// The unrelated project's worker keeps heartbeating; only the silent
		// stream's worker is stale.
		_, err := env.DB.Pool.Exec(ctx, `UPDATE workers SET last_seen_at = NOW() WHERE id = $1 AND project_id = $2`, otherWorker, projectID)
		require.NoError(t, err)
		sweepOnce(ctx, svc.registry, q, window, nil)

		require.ErrorIs(t, idle.requireEnds(t, 3*time.Second), errWorkerHeartbeatTimeout)
		_, _, ok = reserveWorker(svc.registry, keyProject, "default", "")
		assert.False(t, ok, "a stale worker is removed from selection")
		assert.Equal(t, "offline", workerRowStatus(t, ctx, env, keyProject, "idle-worker"))

		// An unrelated project's executing run and its open task are untouched.
		run, err := q.GetRun(ctx, otherRun)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, run.Status)
		assert.Equal(t, domain.WorkerTaskStatusAssigned, domain.WorkerTaskStatus(workerTaskRowStatus(t, ctx, env, otherTask)))
		assert.Equal(t, "active", workerRowStatus(t, ctx, env, projectID, otherWorker))
	})
}

func TestIntegration_WorkerPlane_CancelReachesWorker(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	t.Run("RUNS-152 canceling a dispatch in flight sends the worker a cancel message", func(t *testing.T) {
		const (
			rawKey   = "strait_cancelReachesWorkerKey00001"
			workerID = "cancel-worker"
		)
		projectID := testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
		seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-"+projectID), rawKey)
		job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
		job.Queue = "default"
		require.NoError(t, q.CreateJob(ctx, job))
		run := testutil.BuildRun(job, nil)
		run.ExecutionMode = domain.ExecutionModeWorker
		require.NoError(t, q.CreateRun(ctx, run))

		svc := newIntegrationService(q, &noopPublisher{})
		dispatcher := NewWorkerDispatcher(svc.registry, q, "cancel-session-jwt-signing-key-0001", svc.resultChannels)
		live := startLiveStream(t, svc, rawKey, workerID, []string{"default"}, 1)

		dispatchCtx, cancelDispatch := context.WithTimeout(ctx, 20*time.Second)
		defer cancelDispatch()
		dispatched := make(chan error, 1)
		go func() {
			_, err := dispatcher.WorkerDispatch(dispatchCtx, run, job)
			dispatched <- err
		}()

		var assignment *workerv1.TaskAssignment
		select {
		case msg := <-live.stream.sentCh:
			assignment = msg.GetTaskAssignment()
			require.NotNil(t, assignment)
		case <-time.After(10 * time.Second):
			require.FailNow(t, "no assignment pushed to the worker")
		}
		cancelDispatch()

		select {
		case msg := <-live.stream.sentCh:
			require.NotNil(t, msg.GetCancelTask(), "got %T", msg.Payload)
			assert.Equal(t, publicRunID(run.ID), msg.GetCancelTask().RunId)
			assert.NotEmpty(t, msg.GetCancelTask().GetAssignmentId())
		case <-time.After(10 * time.Second):
			require.FailNow(t, "no cancel message pushed to the worker")
		}
		select {
		case err := <-dispatched:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the canceled dispatch did not return")
		}
		assert.Equal(t, string(domain.WorkerTaskStatusFailed), workerTaskRowStatus(t, ctx, env, assignment.AssignmentId),
			"the task is closed, so a result sent later is refused")
		close(live.stream.recvCh)
		require.NoError(t, ignoreEOF(live.requireEnds(t, 5*time.Second)))
	})
}

func TestIntegration_WorkerPlane_CancelIgnoredByWorker(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	t.Run("WRK-093 a result from a worker that ignored the cancel is recorded as late and changes no state", func(t *testing.T) {
		projectID, workerID, runID, taskID := seedRunWithTask(t, ctx, q, env)
		svc := fallbackService(q)

		// The run is canceled while the worker holds it. The dispatcher closes
		// the task before it sends the cancel.
		require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateCanceled,
			map[string]any{"finished_at": time.Now()}))
		d := &WorkerDispatcher{queries: q}
		d.closeUnansweredTask(ctx, &domain.JobRun{ID: runID, ProjectID: projectID}, taskID)

		// The worker ignores the cancel, finishes, and reports success.
		require.NoError(t, svc.handleTaskResult(ctx, workerID, projectID, &workerv1.TaskResult{
			RunId: runID, Status: "success", OutputJson: []byte(`{"late":true}`), AssignmentId: taskID, Attempt: 1,
		}))

		run, err := q.GetRun(ctx, runID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, run.Status, "the late result does not revive or complete a canceled run")
		assert.Empty(t, run.Result, "the late output is not stored")
		assert.Equal(t, domain.WorkerTaskStatusResultReceived, domain.WorkerTaskStatus(workerTaskRowStatus(t, ctx, env, taskID)),
			"the finalizer of this test cannot settle a late answer, so it is left to the sweep")
	})
}

func TestIntegration_WorkerPlane_SameWorkerTwoStreams(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	t.Run("WRK-129 the newer registration wins and the older stream is closed", func(t *testing.T) {
		projectID := testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
		const rawKey = "strait_twoStreamsSameWorker01"
		seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-"+projectID), rawKey)
		svc := newIntegrationService(q, &noopPublisher{})

		older := startLiveStream(t, svc, rawKey, "dup-worker", []string{"old-queue"}, 2)
		newer := startLiveStream(t, svc, rawKey, "dup-worker", []string{"new-queue"}, 3)

		require.ErrorIs(t, older.requireEnds(t, 3*time.Second), errStreamReplaced, "the older stream is closed, and not as a revoked key")
		newer.requireOpen(t, 200*time.Millisecond)

		snap := svc.registry.Snapshot()
		require.Len(t, snap, 1, "one registry entry per project and worker id")
		assert.Equal(t, []string{"new-queue"}, snap[0].Queues, "the registry points at the newer stream")
		_, _, ok := reserveWorker(svc.registry, projectID, "old-queue", "")
		assert.False(t, ok, "the older registration no longer routes")
		_, _, ok = reserveWorker(svc.registry, projectID, "new-queue", "")
		assert.True(t, ok)
		assert.Equal(t, "active", workerRowStatus(t, ctx, env, projectID, "dup-worker"),
			"the older stream's cleanup does not mark the live worker offline")
		newer.cancel()
	})
}

func TestIntegration_WorkerPlane_ControlMessagesAcrossGatewayProcesses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	r, err := testutil.SetupSharedTestRedis(ctx, "workers-redis")
	require.NoError(t, err)
	t.Cleanup(func() { r.Cleanup(context.Background()) })
	newPub := func() pubsub.Publisher {
		client := redis.NewClient(r.Options())
		t.Cleanup(func() { _ = client.Close() })
		pub := pubsub.NewRedisPublisher(client)
		t.Cleanup(func() { _ = pub.Close() })
		return pub
	}
	// Two gateway processes and the process that issues the control message
	// (the API or the engine) each have their own Redis connection and registry.
	nodeA := newIntegrationService(q, newPub())
	nodeB := newIntegrationService(q, newPub())
	issuer := newPub()

	publishUntilEnds := func(t *testing.T, channel string, payload []byte, streams ...*liveStream) []error {
		t.Helper()
		errs := make([]error, len(streams))
		pending := len(streams)
		deadline := time.Now().Add(15 * time.Second)
		for pending > 0 && time.Now().Before(deadline) {
			require.NoError(t, issuer.Publish(ctx, channel, payload))
			for i, s := range streams {
				if errs[i] != nil {
					continue
				}
				select {
				case err := <-s.done:
					errs[i] = err
					pending--
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
		require.Zero(t, pending, "every targeted stream must close")
		return errs
	}

	t.Run("WRK-131 a force disconnect reaches the process that holds the stream", func(t *testing.T) {
		projectID := testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
		const rawKey = "strait_forceDisconnectKey0001"
		seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-"+projectID), rawKey)

		onA := startLiveStream(t, nodeA, rawKey, "worker-on-a", []string{"q"}, 1)
		onB := startLiveStream(t, nodeB, rawKey, "worker-on-b", []string{"q"}, 1)

		errs := publishUntilEnds(t, workerDisconnectChannel(projectID, "worker-on-a"), []byte("worker-on-a"), onA)
		require.ErrorIs(t, errs[0], errForceDisconnected)
		assert.Equal(t, "forced", streamDisconnectReason(errs[0]))
		onB.requireOpen(t, 300*time.Millisecond)
		assert.Equal(t, "offline", workerRowStatus(t, ctx, env, projectID, "worker-on-a"), "the worker may reconnect later")

		// The worker on the other process takes the same signal on its own channel.
		errs = publishUntilEnds(t, workerDisconnectChannel(projectID, "worker-on-b"), []byte("worker-on-b"), onB)
		require.ErrorIs(t, errs[0], errForceDisconnected)

		// The local case: a signal raised inside the process holding the stream.
		local := startLiveStream(t, nodeA, rawKey, "worker-local", []string{"q"}, 1)
		nodeA.registry.CloseByAPIKey(testutil.ID("key-" + projectID))
		require.ErrorIs(t, local.requireEnds(t, 3*time.Second), errAPIKeyRevoked)
	})

	t.Run("WRK-149 a revoked key closes its streams on every gateway process and no other key's", func(t *testing.T) {
		projectID := testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
		const revokedRaw = "strait_revokedAcrossNodes0001"
		const otherRaw = "strait_otherKeyAcrossNodes0001"
		seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-revoked"), revokedRaw)
		require.NoError(t, q.CreateAPIKey(ctx, &domain.APIKey{
			ID: testutil.ID("key-other"), ProjectID: projectID, Name: "other", KeyHash: hashGRPCAPIKey(otherRaw),
			KeyPrefix: "strait", Scopes: []string{"*"},
		}))

		onA := startLiveStream(t, nodeA, revokedRaw, "revoked-on-a", []string{"q"}, 1)
		onB := startLiveStream(t, nodeB, revokedRaw, "revoked-on-b", []string{"q"}, 1)
		bystander := startLiveStream(t, nodeB, otherRaw, "bystander-on-b", []string{"q"}, 1)

		errs := publishUntilEnds(t, apiKeyRevokedChannel(testutil.ID("key-revoked")), []byte(testutil.ID("key-revoked")), onA, onB)
		for _, err := range errs {
			require.ErrorIs(t, err, errAPIKeyRevoked)
			assert.Equal(t, "revoked", streamDisconnectReason(err))
		}
		bystander.requireOpen(t, 300*time.Millisecond)
		assert.Len(t, nodeB.registry.Snapshot(), 1, "only the other key's worker stays registered")
		bystander.cancel()
	})
}

// logCapture collects structured log output for the duration of one test.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *logCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *logCapture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

func TestIntegration_WorkerPlane_ScriptedSession(t *testing.T) {
	ctx := context.Background()
	env := cleanIntegrationEnv(t, ctx)
	q := store.New(env.DB.Pool)

	capture := &logCapture{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(capture, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	projectID := testutil.ID("proj-" + uuid.Must(uuid.NewV7()).String())
	const (
		rawKey     = "strait_scriptedSessionKey000001"
		workerID   = "scripted-worker"
		signingKey = "scripted-session-jwt-signing-key-0001"
	)
	seedGRPCAPIKey(t, ctx, q, projectID, testutil.ID("key-"+projectID), rawKey)
	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
	job.Queue = "default"
	require.NoError(t, q.CreateJob(ctx, job))
	run := testutil.BuildRun(job, nil)
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(t, q.CreateRun(ctx, run))

	svc := newIntegrationService(q, &noopPublisher{})
	dispatcher := NewWorkerDispatcher(svc.registry, q, signingKey, svc.resultChannels)

	live := startLiveStream(t, svc, rawKey, workerID, []string{"default"}, 2)
	live.send(heartbeatMessage())
	connectionToken := live.connected.GetConnectionToken().GetToken()
	require.NotEmpty(t, connectionToken)

	type dispatchOutcome struct {
		out *workertask.Result
		err error
	}
	dispatched := make(chan dispatchOutcome, 1)
	dispatchCtx, cancelDispatch := context.WithTimeout(ctx, 20*time.Second)
	defer cancelDispatch()
	go func() {
		out, err := dispatcher.WorkerDispatch(dispatchCtx, run, job)
		dispatched <- dispatchOutcome{out: out, err: err}
	}()

	var assignment *workerv1.TaskAssignment
	select {
	case msg := <-live.stream.sentCh:
		assignment = msg.GetTaskAssignment()
		require.NotNil(t, assignment, "the claim arrives as a task assignment")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "no assignment pushed to the worker")
	}
	require.Equal(t, publicRunID(run.ID), assignment.RunId)
	require.NotEmpty(t, assignment.RunTokenJwt)

	live.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Ack{Ack: &workerv1.Acknowledged{Id: run.ID}}})
	require.Eventually(t, func() bool {
		return workerTaskRowStatus(t, ctx, env, assignment.AssignmentId) == string(domain.WorkerTaskStatusAccepted)
	}, 5*time.Second, 20*time.Millisecond, "the ack moves the task to accepted")
	live.send(logLineMessage(run.ID))
	live.send(heartbeatMessage())
	live.send(&workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{
		RunId: run.ID, Status: "success", OutputJson: []byte(`{"done":true}`),
		AssignmentId: assignment.AssignmentId, Attempt: assignment.Attempt, DurationMs: 12,
	}}})

	select {
	case got := <-dispatched:
		require.NoError(t, got.err)
		assert.Equal(t, workertask.StatusSuccess, got.out.Status)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the result did not reach the waiting call")
	}

	// Close the stream the way a worker does: end its send side.
	close(live.stream.recvCh)
	require.NoError(t, ignoreEOF(live.requireEnds(t, 5*time.Second)), "the session ends clean")

	t.Run("WRK-140 a scripted worker completes connect, register, claim, ack, heartbeat, result, and close", func(t *testing.T) {
		assert.Equal(t, "offline", workerRowStatus(t, ctx, env, projectID, workerID), "closing the stream sets the worker offline")
		assert.Empty(t, svc.registry.Snapshot(), "the registry entry is gone")
		var taskStatus string
		require.NoError(t, env.DB.Pool.QueryRow(ctx,
			`SELECT status FROM worker_tasks WHERE id = $1`, assignment.AssignmentId).Scan(&taskStatus))
		assert.Equal(t, string(domain.WorkerTaskStatusResultReceived), taskStatus, "the result is recorded on the task")
	})

	t.Run("WRK-159 api keys, hashes, and run tokens appear in no log line, audit event, or worker row", func(t *testing.T) {
		logs := capture.String()
		for name, secret := range map[string]string{
			"raw api key":          rawKey,
			"api key hash":         hashGRPCAPIKey(rawKey),
			"run token":            assignment.RunTokenJwt,
			"signing key":          signingKey,
			"connection token":     connectionToken,
			"connection token sig": connectionToken[strings.LastIndex(connectionToken, ".")+1:],
			"run token sig":        assignment.RunTokenJwt[strings.LastIndex(assignment.RunTokenJwt, ".")+1:],
		} {
			assert.NotContains(t, logs, secret, "%s must not reach the logs", name)
		}

		rows, err := env.DB.Pool.Query(ctx,
			`SELECT action, data::text FROM record_entries WHERE project_id = $1`, projectID)
		require.NoError(t, err)
		defer rows.Close()
		actions := map[string]string{}
		for rows.Next() {
			var action, details string
			require.NoError(t, rows.Scan(&action, &details))
			actions[action] = details
			for name, secret := range map[string]string{"raw api key": rawKey, "api key hash": hashGRPCAPIKey(rawKey), "run token": assignment.RunTokenJwt, "connection token": connectionToken} {
				assert.NotContains(t, details, secret, "%s must not reach the %s audit event", name, action)
			}
		}
		require.NoError(t, rows.Err())

		connected, ok := actions[domain.AuditActionWorkerConnected]
		require.True(t, ok, "a connect audit event is written")
		var details map[string]any
		require.NoError(t, json.Unmarshal([]byte(connected), &details))
		keys := make([]string, 0, len(details))
		for k := range details {
			keys = append(keys, k)
		}
		assert.ElementsMatch(t, []string{"worker_id", "hostname", "queues"}, keys, "the connect event holds worker id, host, and queues only")

		// The worker list the API serves carries no credential fields.
		workers, err := q.ListWorkersScoped(ctx, testutil.AccessProjectScope(projectID), "", 50, 0)
		require.NoError(t, err)
		require.NotEmpty(t, workers)
		listJSON, err := json.Marshal(workers)
		require.NoError(t, err)
		assert.NotContains(t, string(listJSON), rawKey)
		assert.NotContains(t, string(listJSON), hashGRPCAPIKey(rawKey))
		assert.NotContains(t, string(listJSON), connectionToken)
	})
}

func ignoreEOF(err error) error {
	if err == nil || err.Error() == "EOF" {
		return nil
	}
	return err
}
