package workers

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// fakeLiveWorkers answers every route with the same workers.
type fakeLiveWorkers struct {
	workers []store.RoutableWorker
	queues  domain.WorkerQueueAvailability
	err     error
	// hold, when set, keeps the first read under way until it is closed.
	hold chan struct{}

	reads, queueReads atomic.Int32
}

func (f *fakeLiveWorkers) ListRoutableWorkers(_ context.Context, _ store.SystemScope, _ string, routes []store.WorkerRoute) ([][]store.RoutableWorker, error) {
	if f.reads.Add(1) == 1 && f.hold != nil {
		<-f.hold
	}
	if f.err != nil {
		return nil, f.err
	}
	answers := make([][]store.RoutableWorker, len(routes))
	for i := range routes {
		answers[i] = f.workers
	}
	return answers, nil
}

func (f *fakeLiveWorkers) ListRoutableQueues(context.Context, store.SystemScope) (domain.WorkerQueueAvailability, error) {
	f.queueReads.Add(1)
	return f.queues, f.err
}

func liveWorker(id string, slots, open int, jobs ...string) store.RoutableWorker {
	return store.RoutableWorker{
		WorkerID: id, ProjectID: "p", GatewayID: "gateway-of-" + id, SlotsTotal: slots, OpenTasks: open, JobSlugs: jobs,
	}
}

var testRoute = Route{ProjectID: "p", Queue: "default", JobSlug: "resize"}

func TestLiveWorkersSelect(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("WRK-125 the worker with the most free slots wins whatever gateway it is on", func(t *testing.T) {
		t.Parallel()
		l := NewLiveWorkers(&fakeLiveWorkers{workers: []store.RoutableWorker{
			liveWorker("busy", 10, 9), liveWorker("idle", 4, 1), liveWorker("small", 2, 0),
		}}, "engine")
		choice, err := l.Select(ctx, testRoute, nil)
		require.NoError(t, err)
		assert.Equal(t, "idle", choice.WorkerID)
		assert.Equal(t, "gateway-of-idle", choice.GatewayID)
	})

	t.Run("WRK-125 a task this engine sent counts at once and until it is released", func(t *testing.T) {
		t.Parallel()
		l := NewLiveWorkers(&fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("only", 2, 0)}}, "engine")
		first, err := l.Select(ctx, testRoute, nil)
		require.NoError(t, err)
		_, err = l.Select(ctx, testRoute, nil)
		require.NoError(t, err)
		_, err = l.Select(ctx, testRoute, nil)
		require.ErrorIs(t, err, ErrNoWorkerForQueue, "both slots are taken")
		require.NotErrorIs(t, err, ErrNoWorkerForJob)
		first.Release()
		first.Release()
		_, err = l.Select(ctx, testRoute, nil)
		require.NoError(t, err)
		_, err = l.Select(ctx, testRoute, nil)
		require.ErrorIs(t, err, ErrNoWorkerForQueue, "a second release of one choice frees nothing")
	})

	t.Run("WRK-125 equally loaded workers share the tasks", func(t *testing.T) {
		t.Parallel()
		l := NewLiveWorkers(&fakeLiveWorkers{workers: []store.RoutableWorker{
			liveWorker("a", 1000, 0), liveWorker("b", 1000, 0), liveWorker("c", 1000, 0),
		}}, "engine")
		won := map[string]int{}
		for range 300 {
			choice, err := l.Select(ctx, testRoute, nil)
			require.NoError(t, err)
			choice.Release()
			won[choice.WorkerID]++
		}
		for _, id := range []string{"a", "b", "c"} {
			assert.Greater(t, won[id], 50, "worker %s", id)
		}
	})

	t.Run("WRK-063 only a worker that listed the job takes it", func(t *testing.T) {
		t.Parallel()
		l := NewLiveWorkers(&fakeLiveWorkers{workers: []store.RoutableWorker{
			liveWorker("other", 100, 0, "email"), liveWorker("mine", 2, 1, "email", "resize"),
		}}, "engine")
		choice, err := l.Select(ctx, testRoute, nil)
		require.NoError(t, err)
		assert.Equal(t, "mine", choice.WorkerID)
		_, err = l.Select(ctx, testRoute, nil)
		require.ErrorIs(t, err, ErrNoWorkerForJob, "a worker has room and does not run the job")
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
	})

	t.Run("WRK-125 a worker that refused is not asked again, and none left is an error", func(t *testing.T) {
		t.Parallel()
		l := NewLiveWorkers(&fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("a", 9, 0), liveWorker("b", 1, 0)}}, "engine")
		choice, err := l.Select(ctx, testRoute, map[string]bool{"a": true})
		require.NoError(t, err)
		assert.Equal(t, "b", choice.WorkerID)
		_, err = l.Select(ctx, testRoute, map[string]bool{"a": true, "b": true})
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
		_, err = NewLiveWorkers(&fakeLiveWorkers{}, "engine").Select(ctx, testRoute, nil)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
	})

	t.Run("WRK-125 a route is read again after its time, after Forget, and not before", func(t *testing.T) {
		t.Parallel()
		db := &fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("a", 100, 0)}}
		l := NewLiveWorkers(db, "engine")
		now := time.Now()
		l.now = func() time.Time { return now }
		pick := func() {
			_, err := l.Select(ctx, testRoute, nil)
			require.NoError(t, err)
		}
		pick()
		now = now.Add(routeCacheTTL - time.Millisecond)
		pick()
		assert.EqualValues(t, 1, db.reads.Load())
		now = now.Add(time.Millisecond)
		pick()
		assert.EqualValues(t, 2, db.reads.Load())
		l.Forget(testRoute)
		pick()
		assert.EqualValues(t, 3, db.reads.Load())
	})

	t.Run("WRK-125 a batch of runs reads its routes in a fixed number of statements", func(t *testing.T) {
		t.Parallel()
		db := &fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("a", 1000, 0)}, hold: make(chan struct{})}
		l := NewLiveWorkers(db, "engine")
		var wg conc.WaitGroup
		for i := range 100 {
			route := testRoute
			route.Queue = string(rune('a' + i%20))
			wg.Go(func() {
				_, err := l.Select(ctx, route, nil)
				assert.NoError(t, err)
			})
		}
		require.Eventually(t, func() bool { return waitingIn(&l.load) == 99 }, 5*time.Second, time.Millisecond)
		close(db.hold)
		wg.Wait()
		assert.EqualValues(t, 2, db.reads.Load(), "the first run's read, and one for the 99 that came during it")
	})

	t.Run("WRK-125 a failed read is an error of the call", func(t *testing.T) {
		t.Parallel()
		_, err := NewLiveWorkers(&fakeLiveWorkers{err: errors.New("database is away")}, "engine").Select(ctx, testRoute, nil)
		require.ErrorContains(t, err, "database is away")
		require.NotErrorIs(t, err, ErrNoWorkerForQueue)
	})
}

// waitingIn counts the items that wait for the statement under way.
func waitingIn[In, Out any](g *groupCommit[In, Out]) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := 0
	for _, batch := range g.waiting {
		n += len(batch.items)
	}
	return n
}

func TestLiveWorkersQueues(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	queue := domain.WorkerQueueRef{ProjectID: "p", QueueName: "default"}

	t.Run("WRK-125 the claim limit drops by what was sent since the last read", func(t *testing.T) {
		t.Parallel()
		db := &fakeLiveWorkers{
			workers: []store.RoutableWorker{liveWorker("a", 3, 0)},
			queues:  domain.WorkerQueueAvailability{Queues: []domain.WorkerQueueRef{queue}, SlotsAvailable: 3},
		}
		l := NewLiveWorkers(db, "engine")
		now := time.Now()
		l.now = func() time.Time { return now }
		require.Equal(t, 3, l.SnapshotWorkerQueueAvailability().SlotsAvailable)
		choice, err := l.Select(ctx, testRoute, nil)
		require.NoError(t, err)
		got := l.SnapshotWorkerQueueAvailability()
		assert.Equal(t, 2, got.SlotsAvailable)
		assert.Equal(t, []domain.WorkerQueueRef{queue}, got.Queues)
		assert.EqualValues(t, 1, db.queueReads.Load())
		choice.Release()
		assert.Equal(t, 3, l.SnapshotWorkerQueueAvailability().SlotsAvailable)
	})

	t.Run("WRK-125 no queue is claimed from when the read fails", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, NewLiveWorkers(&fakeLiveWorkers{err: errors.New("away")}, "engine").SnapshotWorkerQueues())
	})
}

func TestRegistryReservesByJob_WRK063(t *testing.T) {
	t.Parallel()
	connect := func(t *testing.T, r *ConnectionRegistry, id string, slots int32, jobs ...string) {
		t.Helper()
		require.NoError(t, r.Register(&ConnectedWorker{
			WorkerID: id, ProjectID: "p", APIKeyID: "key", Queues: []string{"default"}, JobSlugs: jobs,
			SlotsTotal: slots, SlotsAvailable: slots, Status: wordActive,
			SendCh: make(chan *workerv1.ServerMessage, 1), revokeCh: make(chan struct{}),
		}))
	}

	t.Run("WRK-063 a worker that listed jobs gets no other", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		connect(t, r, "other", 9, "email")
		_, err := r.reserveStream("p", "default", "", "resize")
		require.ErrorIs(t, err, ErrNoWorkerForJob)
		connect(t, r, "mine", 1, "resize")
		got, err := r.reserveStream("p", "default", "", "resize")
		require.NoError(t, err)
		assert.Equal(t, "mine", got.workerID)
	})

	t.Run("WRK-063 a worker that listed none takes every job", func(t *testing.T) {
		t.Parallel()
		r := NewConnectionRegistry()
		connect(t, r, "any", 1)
		got, err := r.reserveStream("p", "default", "", "resize")
		require.NoError(t, err)
		assert.Equal(t, "any", got.workerID)
		_, err = r.reserveStream("p", "default", "", "resize")
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
		require.NotErrorIs(t, err, ErrNoWorkerForJob, "a worker of the job exists and is full")
	})

	t.Run("WRK-063 the jobs, queues and slots of a worker reach its row", func(t *testing.T) {
		t.Parallel()
		row := workerRow(ConnectedWorker{Queues: []string{"a", "b"}, JobSlugs: []string{"resize"}, SlotsTotal: 7}, "gateway-1")
		assert.Equal(t, "a", row.QueueName)
		assert.Equal(t, []string{"a", "b"}, row.Queues)
		assert.Equal(t, []string{"resize"}, row.JobSlugs)
		assert.Equal(t, 7, row.SlotsTotal)
		assert.Equal(t, "gateway-1", row.GatewayID)
	})
}
