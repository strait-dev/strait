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
	"strait/internal/workers/protocol"
)

func creditsMessage(total int32) *workerv1.WorkerMessage {
	return &workerv1.WorkerMessage{Payload: &workerv1.WorkerMessage_Credits{Credits: &workerv1.Credits{Total: total}}}
}

func TestCredits_SDK075(t *testing.T) {
	t.Parallel()

	t.Run("SDK-075 a worker that asks for more gets more calls", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		s := connectTasks(t, r, 1, 1, 8)
		require.NoError(t, deliverTask(r, "a"))
		require.ErrorIs(t, deliverTask(r, "b"), errNoFreeSlot)
		require.True(t, r.setCredits(s.ConnectedWorker, 3))
		assert.Equal(t, 2, r.SnapshotWorkerQueueAvailability().SlotsAvailable, "an engine sees the two new slots")
		require.NoError(t, deliverTask(r, "b"))
		require.NoError(t, deliverTask(r, "c"))
		require.ErrorIs(t, deliverTask(r, "d"), errNoFreeSlot)
	})

	t.Run("SDK-075 fewer credits than running calls stop none and give no call until enough have ended", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		s := connectTasks(t, r, 3, 3, 8)
		for _, id := range []string{"a", "b", "c"} {
			require.NoError(t, deliverTask(r, id))
		}
		require.True(t, r.setCredits(s.ConnectedWorker, 1))
		assert.Len(t, r.tasksOf(s.ConnectedWorker), 3)
		for _, id := range []string{"a", "b"} {
			r.answered(taskProject, "w1", id)
			require.ErrorIs(t, deliverTask(r, "d"), errNoFreeSlot, "after %s ended", id)
		}
		r.answered(taskProject, "w1", "c")
		require.NoError(t, deliverTask(r, "d"))
		require.ErrorIs(t, deliverTask(r, "e"), errNoFreeSlot)
	})

	t.Run("SDK-075 a worker with no credits is paused until it asks for some", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		s := connectTasks(t, r, 2, 2, 8)
		require.NoError(t, deliverTask(r, "a"))
		require.True(t, r.setCredits(s.ConnectedWorker, 0))
		r.answered(taskProject, "w1", "a")
		require.ErrorIs(t, deliverTask(r, "b"), errNoFreeSlot)
		assert.Zero(t, r.SnapshotWorkerQueueAvailability().SlotsAvailable, "an engine claims no run for it")
		require.True(t, r.setCredits(s.ConnectedWorker, 2))
		assert.Equal(t, int32(2), freeSlots(r))
		require.NoError(t, deliverTask(r, "b"))
	})

	t.Run("SDK-075 calls of an earlier stream and code that goes on keep their slots", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		s := connectTasks(t, r, 4, 3, 8)
		r.heartbeatSlots(taskProject, "w1", 2, true)
		require.Equal(t, int32(2), r.Snapshot()[0].slotsCarried())
		require.True(t, r.setCredits(s.ConnectedWorker, 3))
		require.NoError(t, deliverTask(r, "a"))
		require.ErrorIs(t, deliverTask(r, "b"), errNoFreeSlot, "one is carried and one is held")
		r.answered(taskProject, "w1", "earlier")
		require.NoError(t, deliverTask(r, "b"))
	})

	t.Run("SDK-075 the same total again, and one of a replaced stream, change nothing", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		old := connectTasks(t, r, 2, 2, 8)
		assert.False(t, r.setCredits(old.ConnectedWorker, 2))
		connectTasks(t, r, 5, 5, 8)
		assert.False(t, r.setCredits(old.ConnectedWorker, 0))
		assert.Equal(t, int32(5), freeSlots(r))
	})

	t.Run("SDK-075 a bad total is refused by name and the good one after it counts", func(t *testing.T) {
		t.Parallel()
		for _, total := range []int32{-1, protocol.MaxCredits + 1} {
			err := validateWorkerMessage(creditsMessage(total), time.Now())
			var malformed *malformedWorkerMessageError
			require.ErrorAs(t, err, &malformed)
			assert.Equal(t, "credits.total", malformed.field)
		}

		registry := NewConnectionRegistry()
		worker := makeWorker("w1", "proj", "key-1", []string{"q"}, 4)
		require.NoError(t, registry.Register(worker))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stream := newUnitWorkerStream(ctx)
		streamErr := make(chan error, 2)
		wg := tasks.New(t)
		svc := &workerService{registry: registry}
		svc.startWorkerRecvLoop(ctx, &streamHandlerGate{}, wg, streamErr, stream, "w1", "proj", newWorkerStreamGuardForWorker(worker))
		stream.recvCh <- creditsMessage(-1)
		stream.recvCh <- creditsMessage(7)
		close(stream.recvCh)
		require.ErrorIs(t, requireLoopErr(t, streamErr), io.EOF)
		wg.Wait()
		assert.Equal(t, int32(7), registry.Snapshot()[0].SlotsTotal)
	})

	t.Run("SDK-075 the flush writes a new total once", func(t *testing.T) {
		t.Parallel()
		registry, now := NewConnectionRegistry(), time.Now()
		s := connectTasks(t, registry, 3, 3, 1)
		st := &recordingLivenessStore{}
		l := newWorkerLiveness(registry, st, nil, time.Minute, time.Hour)
		flush := func() { l.flushRows(t.Context(), registry.Snapshot(), now) }
		flush()
		require.Empty(t, st.calls(), "the registration writes the first total itself")
		require.True(t, registry.setCredits(s.ConnectedWorker, 0))
		flush()
		flush()
		require.Len(t, st.calls(), 1)
		assert.Zero(t, st.calls()[0][0].SlotsTotal)
	})
}

func TestWorkerWithoutJobs_SDK164(t *testing.T) {
	t.Parallel()
	job := Route{JobSlug: "send-receipt"}
	workflow := Route{Workflow: "checkout", CodeVersion: "v1"}

	t.Run("SDK-164 a worker that says it runs no job gets none, and its workflow calls", func(t *testing.T) {
		t.Parallel()
		reg := &workerv1.WorkerRegistration{WorkerId: "w1", Queues: []string{"q"}, SlotsTotal: 1, SlotsAvailable: 1, NoJobs: true}
		require.NoError(t, validateRegistration(reg))
		jobs := registeredJobs(reg)
		stream := &ConnectedWorker{JobSlugs: jobs, Workflows: map[string]struct{}{"checkout": {}}, CodeVersion: "v1"}
		row := &store.RoutableWorker{JobSlugs: jobs, WorkflowSlugs: []string{"checkout"}, CodeVersion: "v1"}
		for _, route := range []Route{job, {}} {
			assert.False(t, route.takesStream(stream))
			assert.False(t, route.takesRow(row))
		}
		assert.True(t, workflow.takesStream(stream))
		assert.True(t, workflow.takesRow(row))
	})

	t.Run("SDK-164 a worker that names no job and does not say so takes every one", func(t *testing.T) {
		t.Parallel()
		assert.True(t, job.takesStream(&ConnectedWorker{JobSlugs: registeredJobs(&workerv1.WorkerRegistration{})}))
	})

	t.Run("SDK-164 a worker cannot say both", func(t *testing.T) {
		t.Parallel()
		err := validateRegistration(&workerv1.WorkerRegistration{WorkerId: "w1", NoJobs: true, JobSlugs: []string{"a"}})
		require.ErrorContains(t, err, "no_jobs")
	})
}
