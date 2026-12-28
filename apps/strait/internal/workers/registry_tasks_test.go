package workers

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

const taskProject = "proj-tasks"

type taskStream struct {
	*ConnectedWorker

	sent chan *workerv1.ServerMessage
}

// connectTasks registers a stream whose send loop is the test itself.
func connectTasks(t *testing.T, r *ConnectionRegistry, slots, free int32, queue int) taskStream {
	t.Helper()
	send := make(chan *workerv1.ServerMessage, queue)
	w := &ConnectedWorker{
		WorkerID: "w1", ProjectID: taskProject, APIKeyID: "key", Queues: []string{"default"}, SlotsTotal: slots, SlotsAvailable: free,
		Status: string(domain.WorkerStatusActive), SendCh: send, revokeCh: make(chan struct{}),
	}
	require.NoError(t, r.Register(w))
	return taskStream{ConnectedWorker: w, sent: send}
}

func (s taskStream) send(t *testing.T) string {
	t.Helper()
	msg := <-s.sent
	require.True(t, s.handoff.claim(msg))
	return msg.GetTaskAssignment().GetAssignmentId()
}

func deliverTask(r *ConnectionRegistry, id string) error {
	return r.deliver(&store.GatewayTask{ID: id, RunID: "run-" + id, WorkerID: "w1", ProjectID: taskProject}, callSigning{}, &workerv1.ServerMessage{
		Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: &workerv1.TaskAssignment{AssignmentId: id}},
	})
}

func freeSlots(r *ConnectionRegistry) int32 { return r.Snapshot()[0].SlotsAvailable }

func TestRegistryDeliversTasks(t *testing.T) {
	t.Parallel()

	t.Run("WRK-126 a task takes a slot when it is queued and gives it back once", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		s := connectTasks(t, r, 2, 2, 8)
		require.NoError(t, deliverTask(r, "a"))
		require.NoError(t, deliverTask(r, "b"))
		require.ErrorIs(t, deliverTask(r, "c"), errNoFreeSlot)
		assert.Len(t, s.sent, 2, "a refused task is not queued")
		r.answered(taskProject, "w1", "a")
		r.answered(taskProject, "w1", "a")
		assert.Equal(t, int32(1), freeSlots(r))
		require.NoError(t, deliverTask(r, "d"))
		assert.Equal(t, "a", s.send(t))
		assert.Equal(t, "b", s.send(t))
		assert.Equal(t, "d", s.send(t))
	})

	t.Run("WRK-126 a worker that does not read gets nothing more and keeps its slot", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		connectTasks(t, r, 5, 5, 1)
		require.NoError(t, deliverTask(r, "a"))
		require.ErrorIs(t, deliverTask(r, "b"), errSendQueueFull)
		assert.Equal(t, int32(4), freeSlots(r))
		require.ErrorIs(t, r.cancel(taskProject, "w1", "a", &workerv1.ServerMessage{}), errSendQueueFull)
		assert.Equal(t, int32(4), freeSlots(r), "the slot comes back once the worker is told")
	})

	t.Run("WRK-127 a closed, closing or unknown stream is unreachable at once", func(t *testing.T) {
		t.Parallel()
		for name, end := range map[string]func(*ConnectionRegistry, taskStream){
			"aborted":      func(r *ConnectionRegistry, _ taskStream) { r.AbortStream(taskProject, "w1", errors.New("end")) },
			"key revoked":  func(r *ConnectionRegistry, _ taskStream) { r.CloseByAPIKey("key") },
			"lost":         func(r *ConnectionRegistry, s taskStream) { r.endDelivery(s.ConnectedWorker) },
			"deregistered": func(r *ConnectionRegistry, s taskStream) { r.Deregister("w1", s.regToken) },
		} {
			r := NewConnectionRegistry()
			s := connectTasks(t, r, 5, 5, 8)
			end(r, s)
			start := time.Now()
			require.ErrorIs(t, deliverTask(r, "a"), ErrTargetUnreachable, name)
			require.ErrorIs(t, r.cancel(taskProject, "w1", "a", &workerv1.ServerMessage{}), ErrTargetUnreachable, name)
			assert.Less(t, time.Since(start), 100*time.Millisecond, name)
			assert.Empty(t, s.sent, name)
		}
	})

	t.Run("WRK-126 a draining worker finishes its tasks and gets no new one", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		connectTasks(t, r, 5, 5, 8)
		require.NoError(t, deliverTask(r, "a"))
		r.startDrain()
		require.ErrorIs(t, deliverTask(r, "b"), errNoFreeSlot)
		r.answered(taskProject, "w1", "a")
		assert.Equal(t, int32(5), freeSlots(r))
	})
}

func TestRegistryReconnectSettlesTasks(t *testing.T) {
	t.Parallel()

	t.Run("WRK-125 the new stream is told which tasks the old one never sent", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		old := connectTasks(t, r, 5, 5, 8)
		require.NoError(t, deliverTask(r, "sent"))
		require.NoError(t, deliverTask(r, "queued"))
		assert.Equal(t, "sent", old.send(t))

		next := connectTasks(t, r, 5, 4, 8)
		assert.Equal(t, []string{"queued"}, next.unsent)
		assert.False(t, old.handoff.claim(<-old.sent), "it stays unsent")
		assert.Empty(t, r.endDelivery(old.ConnectedWorker), "its tasks are given back once")
		assert.Empty(t, r.tasksOf(next.ConnectedWorker))
	})

	t.Run("WRK-125 a reported task keeps its slot until its answer and is never taken for an unsent one", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		s := connectTasks(t, r, 3, 1, 8)
		r.tookOver(s.ConnectedWorker, []string{"kept"})
		assert.Equal(t, []string{"kept"}, r.tasksOf(s.ConnectedWorker))
		assert.Equal(t, int32(1), s.carried)
		assert.Empty(t, r.endDelivery(s.ConnectedWorker))
	})

	t.Run("WRK-126 every slot comes back once, whatever took it", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		// Of four slots the worker says three are taken: one by a task it named and two by calls it
		// did not.
		s := connectTasks(t, r, 4, 1, 8)
		r.tookOver(s.ConnectedWorker, []string{"kept"})
		require.NoError(t, deliverTask(r, "new"))
		assert.Equal(t, int32(0), freeSlots(r))

		require.NoError(t, r.cancel(taskProject, "w1", "new", &workerv1.ServerMessage{}))
		assert.Equal(t, int32(1), freeSlots(r))
		r.answered(taskProject, "w1", "new")
		assert.Equal(t, int32(1), freeSlots(r), "the late answer of a canceled task frees no second slot")

		r.answered(taskProject, "w1", "earlier-1")
		r.answered(taskProject, "w1", "kept")
		r.answered(taskProject, "w1", "earlier-2")
		assert.Equal(t, int32(4), freeSlots(r))
		r.answered(taskProject, "w1", "unknown")
		assert.Equal(t, int32(4), freeSlots(r))
	})

	t.Run("WRK-126 the slot of a carried call that is closed comes back once", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		s := connectTasks(t, r, 4, 2, 8)
		r.dropCarried(s.ConnectedWorker, "closed")
		assert.Equal(t, int32(3), freeSlots(r))
		r.answered(taskProject, "w1", "closed")
		assert.Equal(t, int32(3), freeSlots(r), "its late answer frees no second slot")
		r.answered(taskProject, "w1", "earlier")
		assert.Equal(t, int32(4), freeSlots(r))
		r.dropCarried(s.ConnectedWorker, "unknown")
		assert.Equal(t, int32(4), freeSlots(r))

		replaced := connectTasks(t, r, 4, 2, 8)
		_ = connectTasks(t, r, 4, 2, 8)
		r.dropCarried(replaced.ConnectedWorker, "closed")
		assert.Equal(t, int32(2), freeSlots(r), "a stream that was replaced changes nothing")
	})

	t.Run("WRK-124 only a task no stream has is given back after a failed claim", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		s := connectTasks(t, r, 4, 4, 8)
		require.NoError(t, deliverTask(r, "queued"))
		claimed := []store.ClaimedTask{
			{ID: "queued", WorkerID: "w1", ProjectID: taskProject},
			{ID: "lost", WorkerID: "w1", ProjectID: taskProject},
			{ID: "left", WorkerID: "gone", ProjectID: taskProject},
			{ID: "foreign", WorkerID: "w1", ProjectID: "another-project"},
		}
		assert.Empty(t, r.unknown(claimed), "the worker's earlier tasks are not settled yet")
		r.tookOver(s.ConnectedWorker, nil)
		assert.Equal(t, []string{"lost"}, r.unknown(claimed))
	})
}

func TestGatewayID(t *testing.T) {
	t.Parallel()
	t.Run("WRK-128 every process is a gateway of its own, also under one name", func(t *testing.T) {
		t.Parallel()
		first, second := NewGatewayID("edge"), NewGatewayID("edge")
		assert.Regexp(t, `^edge-[0-9a-f]{12}$`, first)
		assert.NotEqual(t, first, second)
		assert.Regexp(t, `^.+-[0-9a-f]{12}$`, NewGatewayID(""))
	})
}

func TestWorkerRunIDs(t *testing.T) {
	t.Parallel()
	t.Run("PROTO-014 PROTO-025 a run id is prefixed on the wire and read in both forms", func(t *testing.T) {
		t.Parallel()
		id := uuid.Must(uuid.NewV7()).String()
		public := publicRunID(id)
		assert.Regexp(t, `^run_`, public)
		assert.Equal(t, id, internalRunID(public))
		assert.Equal(t, id, internalRunID(id))
		for _, text := range []string{"", "run_", "run_nonsense", "job_" + public[4:], "x"} {
			assert.Equal(t, text, internalRunID(text))
		}
		for name, msg := range map[string]*workerv1.WorkerMessage{
			"result": {Payload: &workerv1.WorkerMessage_TaskResult{TaskResult: &workerv1.TaskResult{RunId: public}}},
			"log":    {Payload: &workerv1.WorkerMessage_LogLine{LogLine: &workerv1.LogLine{RunId: public}}},
			"ack":    {Payload: &workerv1.WorkerMessage_Ack{Ack: &workerv1.Acknowledged{Id: public}}},
			"registration": {Payload: &workerv1.WorkerMessage_Registration{Registration: &workerv1.WorkerRegistration{
				InFlightTasks: []*workerv1.InFlightTask{nil, {RunId: public}},
			}}},
			"nil result":   {Payload: &workerv1.WorkerMessage_TaskResult{}},
			"nil log line": {Payload: &workerv1.WorkerMessage_LogLine{}},
			"empty":        {},
		} {
			readRunID(msg)
			for _, got := range []string{
				msg.GetTaskResult().GetRunId(), msg.GetLogLine().GetRunId(), msg.GetAck().GetId(),
			} {
				assert.Contains(t, []string{"", id}, got, name)
			}
			for _, task := range msg.GetRegistration().GetInFlightTasks() {
				assert.Contains(t, []string{"", id}, task.GetRunId(), name)
			}
		}
	})
}

// reconnectNaming registers the worker again, as its registration message does, with named as the calls it runs.
func reconnectNaming(t *testing.T, r *ConnectionRegistry, slots, free int32, named ...string) taskStream {
	t.Helper()
	reg := &workerv1.WorkerRegistration{WorkerId: "w1", Queues: []string{"default"}, SlotsTotal: slots, SlotsAvailable: free}
	for _, id := range named {
		reg.InFlightTasks = append(reg.InFlightTasks, &workerv1.InFlightTask{RunId: "run-" + id, AssignmentId: id, Attempt: 1, Status: inFlightRunning})
	}
	send := make(chan *workerv1.ServerMessage, 8)
	w := newConnectedWorkerFromRegistration(reg, &domain.APIKey{ID: "key"}, taskProject, send)
	require.NoError(t, r.Register(w))
	return taskStream{ConnectedWorker: w, sent: send}
}

// Each call gives its slot back once, whatever ends it and whichever of the worker's streams it came on.
func TestSlotsOfNamedCalls(t *testing.T) {
	t.Parallel()

	t.Run("WRK-264 an answer of the old stream that is stored late frees no slot of the new one", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		old := connectTasks(t, r, 2, 2, 8)
		require.NoError(t, deliverTask(r, "done"))
		require.NoError(t, deliverTask(r, "kept"))
		old.send(t)
		old.send(t)
		next := reconnectNaming(t, r, 2, 1, "kept")
		r.answered(taskProject, "w1", "done")
		r.tookOver(next.ConnectedWorker, []string{"kept"})
		require.NoError(t, deliverTask(r, "x"))
		require.ErrorIs(t, deliverTask(r, "y"), errNoFreeSlot, "kept and x have both slots")
		r.answered(taskProject, "w1", "kept")
		assert.Equal(t, int32(1), freeSlots(r))
	})

	t.Run("WRK-264 a call that lost its slot before the worker came back frees none", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		w := reconnectNaming(t, r, 1, 0, "stopping", "next")
		r.dropCarried(w.ConnectedWorker, "stopping")
		require.Equal(t, int32(0), freeSlots(r), "next has the only slot")
		r.answered(taskProject, "w1", "stopping")
		require.Equal(t, int32(0), freeSlots(r))
		r.answered(taskProject, "w1", "next")
		assert.Equal(t, int32(1), freeSlots(r))
	})
}
