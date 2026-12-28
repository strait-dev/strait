package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// slowPlane is a worker plane with a fixed number of open slots for each queue, in which a run takes its slot
// only after a while, as when the row of a worker has to be read first. It refuses a run it has no slot for.
type slowPlane struct {
	mu      sync.Mutex
	free    map[domain.WorkerQueueRef]int
	refused int
	ran     int
}

func (p *slowPlane) SnapshotWorkerQueueAvailability() domain.WorkerQueueAvailability {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := domain.WorkerQueueAvailability{Free: maps.Clone(p.free)}
	for ref, n := range p.free {
		if n > 0 {
			out.Queues = append(out.Queues, ref)
			out.SlotsAvailable += n
		}
	}
	return out
}

func (p *slowPlane) WorkerDispatch(ctx context.Context, run *domain.JobRun, _ *domain.Job) (*workertask.Result, error) {
	time.Sleep(50 * time.Millisecond)
	if !p.add(run.WorkerRoute, -1) {
		return nil, fmt.Errorf("refused: %w", errNoFreeWorkerForTest)
	}
	workertask.SlotTaken(ctx)
	time.Sleep(200 * time.Millisecond)
	p.add(run.WorkerRoute, 1)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.ran++
	return &workertask.Result{Status: workertask.StatusSuccess, Output: json.RawMessage(`{}`)}, nil
}

func (*slowPlane) CompleteWorkerTask(context.Context, *workertask.Result, domain.WorkerTaskStatus) error {
	return nil
}

func (p *slowPlane) add(ref domain.WorkerQueueRef, n int) (ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.free[ref]+n < 0 {
		p.refused++
		return false
	}
	p.free[ref] += n
	return true
}

var errNoFreeWorkerForTest = errors.New("no slot")

// slotQueue holds an endless backlog of every queue and claims as the real one does: no more of a queue than it is told
// there is room for.
type slotQueue struct {
	mockExecQueue

	order []domain.WorkerQueueRef
	next  int
}

func (q *slotQueue) DequeueForWorkerSlots(_ context.Context, n int, slots domain.WorkerQueueAvailability) ([]domain.JobRun, error) {
	var claimed []domain.JobRun
	for _, ref := range q.order {
		take := min(n-len(claimed), slots.Room(ref))
		for range take {
			q.next++
			run := *testRun(1)
			run.ID, run.ExecutionMode, run.WorkerRoute = fmt.Sprintf("run-%d", q.next), domain.ExecutionModeWorker, ref
			claimed = append(claimed, run)
		}
		slots.Take(ref, max(take, 0))
	}
	return claimed, nil
}

func TestExecutor_ClaimsNoMoreWorkerRunsThanOpenSlots(t *testing.T) {
	t.Parallel()
	t.Run("WRK-063 a claim made before the last one took its slots counts them", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			small := domain.WorkerQueueRef{ProjectID: "proj-1", QueueName: "small"}
			large := domain.WorkerQueueRef{ProjectID: "proj-1", QueueName: "large"}
			plane := &slowPlane{free: map[domain.WorkerQueueRef]int{small: 1, large: 5}}
			wake := make(chan struct{})
			ms := &mockExecutorStore{getJobFn: func(context.Context, string) (*domain.Job, error) { return workerModeJob(3), nil }}
			exec := NewExecutor(ExecutorConfig{
				JWTSigningKey: testRunTokenKey, Pool: NewPool(50), Queue: &slotQueue{order: []domain.WorkerQueueRef{small, large}},
				Store: ms, Wake: wake, WakePollGap: time.Millisecond, PollInterval: time.Hour, HeartbeatInterval: time.Hour,
				QueueSnapshotter: plane, WorkerDispatcher: plane,
			})
			ctx, cancel := context.WithCancel(context.Background())
			group := tasks.New(t)
			group.Go(func() { exec.Run(ctx) })
			// Wakes keep coming while the runs of the first claim have no slot yet.
			for range 100 {
				wake <- struct{}{}
				time.Sleep(10 * time.Millisecond)
			}
			cancel()
			require.NoError(t, exec.pool.Shutdown(context.Background()))
			require.NoError(t, exec.Shutdown(context.Background()))
			group.Wait()

			assert.Zero(t, plane.refused, "a run was claimed for a slot another claimed run was about to take")
			assert.Greater(t, plane.ran, 6*3-1, "the slots stay in use")
			assert.Empty(t, exec.slots.pending)
		})
	})
}

func TestExecutor_ShortWorkerClaimIsAskedForAgain(t *testing.T) {
	t.Parallel()
	s := &workerSlots{}
	ref := domain.WorkerQueueRef{ProjectID: "proj-1", QueueName: "default"}
	snapshot := func() domain.WorkerQueueAvailability {
		return domain.WorkerQueueAvailability{Queues: []domain.WorkerQueueRef{ref}, SlotsAvailable: 2, Free: map[domain.WorkerQueueRef]int{ref: 2}}
	}
	open, short := s.open(snapshot)
	assert.Equal(t, 2, open.Room(ref))
	assert.False(t, short)

	first := s.hold(&domain.JobRun{WorkerRoute: ref})
	second := s.hold(&domain.JobRun{WorkerRoute: ref})
	assert.False(t, first(), "no claim was made meanwhile")
	assert.False(t, first(), "a second call releases nothing")
	open, short = s.open(snapshot)
	assert.Equal(t, 1, open.Room(ref))
	assert.True(t, short)
	assert.True(t, second(), "the claim it made smaller is owed another one")
	assert.Empty(t, s.pending)
}

// laneRun runs an executor on endless backlogs of HTTP runs, whose calls take long, and of one queue whose workers have open
// slots, for two seconds of calls that take 250 ms. It returns the plane and the most calls of each kind at once.
func laneRun(t *testing.T, pool *Pool, limit *AdaptiveConcurrency, open int) (plane *slowPlane, http, workers int64) {
	t.Helper()
	ref := domain.WorkerQueueRef{ProjectID: "proj-1", QueueName: "default"}
	plane = &slowPlane{free: map[domain.WorkerQueueRef]int{ref: open}}
	q := &slotQueue{order: []domain.WorkerQueueRef{ref}}
	q.dequeueNFn = func(_ context.Context, n int) ([]domain.JobRun, error) {
		return lo.Times(n, func(int) domain.JobRun {
			q.next++
			run := *testRun(1)
			run.ID = fmt.Sprintf("http-%d", q.next)
			return run
		}), nil
	}
	cfg := ExecutorConfig{
		JWTSigningKey: testRunTokenKey, Pool: pool, Queue: q, PollInterval: time.Second, HeartbeatInterval: time.Hour,
		Store:            &mockExecutorStore{getJobFn: func(context.Context, string) (*domain.Job, error) { return workerModeJob(3), nil }},
		QueueSnapshotter: plane, WorkerDispatcher: plane, MaxDequeueBatchSize: 10,
	}
	if limit != nil {
		cfg.ConcurrencyLimit = limit
	}
	exec := NewExecutor(cfg)
	var going, most [2]atomic.Int64
	exec.Use(func(next ExecutionHandler) ExecutionHandler {
		return func(ctx context.Context, ec *ExecutionContext) {
			lane := 0
			if ec.Run.ExecutionMode == domain.ExecutionModeWorker {
				lane = 1
			}
			// Calls start together, and a plain store could put a smaller count over a larger one.
			now := going[lane].Add(1)
			for {
				seen := most[lane].Load()
				if now <= seen || most[lane].CompareAndSwap(seen, now) {
					break
				}
			}
			defer going[lane].Add(-1)
			if lane == 0 {
				time.Sleep(time.Hour)
				return
			}
			next(ctx, ec)
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	group := tasks.New(t)
	group.Go(func() { exec.Run(ctx) })
	time.Sleep(5 * time.Second)
	cancel()
	require.NoError(t, exec.pool.Shutdown(context.Background()))
	require.NoError(t, exec.Shutdown(context.Background()))
	group.Wait()
	return plane, most[0].Load(), most[1].Load()
}

func TestExecutor_WorkerCallsHaveSlotsOfTheirOwn(t *testing.T) {
	t.Parallel()
	t.Run("WRK-063 endpoints that hang do not hold back the workers", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			plane, http, workers := laneRun(t, NewPool(5, WithWorkerCalls(1000)), nil, 40)
			assert.EqualValues(t, 5, http)
			assert.EqualValues(t, 40, workers, "as many as the workers have slots")
			assert.Greater(t, plane.ran, 40*10, "their slots stay in use")
			assert.Zero(t, plane.refused)
		})
	})
	t.Run("WRK-063 a pool without them shares its slots", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			_, http, workers := laneRun(t, NewPool(5), nil, 40)
			assert.EqualValues(t, 5, http+workers)
		})
	})
	t.Run("WRK-063 database pressure lowers them by the same share", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			limit := NewAdaptiveConcurrency(1, 4, 4)
			limit.ObserveWithPressure(0, 0, true)
			limit.ObserveWithPressure(0, 0, true)
			require.Equal(t, 1, limit.CurrentLimit())
			_, http, workers := laneRun(t, NewPool(4, WithWorkerCalls(1000)), limit, 40)
			assert.EqualValues(t, 1, http)
			assert.EqualValues(t, 10, workers)
		})
	})
}

// Workers can be all there is, and then no HTTP run shows that the limit is in use.
func TestAdaptiveConcurrency_WorkersAloneBringTheLimitBack(t *testing.T) {
	t.Parallel()
	limit := NewAdaptiveConcurrency(5, 300, 300)
	for range 20 {
		limit.ObserveWithPressure(0, 0, true)
	}
	require.Equal(t, 5, limit.CurrentLimit())
	require.Equal(t, 4, limit.WorkerShare(200))
	for range 10 {
		limit.ObserveWorkers(limit.WorkerShare(200), 200)
		limit.Observe(5000, limit.PeakUtilization(0))
	}
	assert.Equal(t, 300, limit.CurrentLimit())
	assert.Equal(t, 200, limit.WorkerShare(200))
}
