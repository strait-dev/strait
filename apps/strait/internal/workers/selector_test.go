package workers

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// fakeLiveWorkers is a fleet whose rows a test may change between two readings.
type fakeLiveWorkers struct {
	mu      sync.Mutex
	workers []store.RoutableWorker
	err     error
	// hold, when set, keeps the first reading of the fleet under way until it is closed.
	hold chan struct{}
	// slow is how long a reading of the fleet takes.
	slow time.Duration

	reads, confirms atomic.Int32
	// confirmed counts the choices in all confirmations.
	confirmed atomic.Int32
}

func (f *fakeLiveWorkers) ListRoutableWorkers(context.Context, store.SystemScope, string) ([]store.RoutableWorker, error) {
	if f.reads.Add(1) == 1 && f.hold != nil {
		<-f.hold
	}
	if f.slow > 0 {
		time.Sleep(f.slow)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.workers), f.err
}

func (f *fakeLiveWorkers) ConfirmWorkerChoices(_ context.Context, _ store.SystemScope, _ string, choices []store.WorkerChoice) ([]*store.RoutableWorker, error) {
	f.confirms.Add(1)
	f.confirmed.Add(int32(len(choices)))
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	rows := make([]*store.RoutableWorker, len(choices))
	for i, c := range choices {
		for j := range f.workers {
			w := &f.workers[j]
			if w.WorkerID == c.WorkerID && w.ProjectID == c.ProjectID && slices.Contains(w.Queues, c.Queue) &&
				(w.EnvironmentID == "" || w.EnvironmentID == c.EnvironmentID) {
				rows[i] = new(*w)
			}
		}
	}
	return rows, nil
}

// set replaces the rows.
func (f *fakeLiveWorkers) set(workers ...store.RoutableWorker) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.workers = workers
}

// idleFleet is a fleet so large that it is read every second only.
func idleFleet() []store.RoutableWorker {
	fleet := make([]store.RoutableWorker, int(time.Second/fleetReadPerWorker))
	for i := range fleet {
		fleet[i] = liveWorker("w"+strconv.Itoa(i), 8, 0)
	}
	return fleet
}

func liveWorker(id string, slots, open int, jobs ...string) store.RoutableWorker {
	return store.RoutableWorker{
		WorkerID: id, ProjectID: "p", GatewayID: "gateway-of-" + id, Queues: []string{"default"}, SlotsTotal: slots, OpenTasks: open, JobSlugs: jobs,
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

	t.Run("WRK-250 a slot held by a call of an earlier stream is not free", func(t *testing.T) {
		t.Parallel()
		busy, half := liveWorker("busy", 1, 0), liveWorker("half", 8, 1)
		busy.SlotsCarried, half.SlotsCarried = 1, 6
		fleet := &fakeLiveWorkers{workers: []store.RoutableWorker{busy, half}}
		l := NewLiveWorkers(fleet, "engine")
		available := l.SnapshotWorkerQueueAvailability()
		assert.Equal(t, 1, available.SlotsAvailable)
		choice, err := l.Select(ctx, testRoute, nil)
		require.NoError(t, err)
		assert.Equal(t, "half", choice.WorkerID)
		_, err = l.Select(ctx, testRoute, nil)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
	})

	t.Run("WRK-250 a confirmation sees that a worker came back busy", func(t *testing.T) {
		t.Parallel()
		fleet := &fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("back", 2, 0), liveWorker("idle", 1, 0)}}
		l := NewLiveWorkers(fleet, "engine")
		require.Equal(t, 3, l.SnapshotWorkerQueueAvailability().SlotsAvailable)
		back := liveWorker("back", 2, 0)
		back.SlotsCarried = 1
		fleet.set(back, liveWorker("idle", 1, 0))
		l.Forget()
		first, err := l.Select(ctx, testRoute, nil)
		require.NoError(t, err)
		second, err := l.Select(ctx, testRoute, nil)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"back", "idle"}, []string{first.WorkerID, second.WorkerID})
		_, err = l.Select(ctx, testRoute, nil)
		require.ErrorIs(t, err, ErrNoWorkerForQueue)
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

	t.Run("WRK-125 a worker serves its own project, environment and queues only", func(t *testing.T) {
		t.Parallel()
		one := liveWorker("one", 9, 0)
		one.EnvironmentID, one.Queues = "dev", []string{"default", "mail"}
		every := liveWorker("every", 1, 0)
		other := liveWorker("other", 99, 0)
		other.ProjectID = "q"
		l := NewLiveWorkers(&fakeLiveWorkers{workers: []store.RoutableWorker{one, every, other}}, "engine")
		for _, tc := range []struct{ environment, queue, want string }{
			{"dev", "default", "one"},
			{"dev", "mail", "one"},
			{"prod", "default", "every"},
			{"", "default", "every"},
			{"prod", "mail", ""},
			{"", "mail", ""},
			{"dev", "unknown", ""},
		} {
			choice, err := l.Select(ctx, Route{ProjectID: "p", EnvironmentID: tc.environment, Queue: tc.queue}, nil)
			if tc.want == "" {
				require.ErrorIs(t, err, ErrNoWorkerForQueue, "%+v", tc)
				continue
			}
			require.NoError(t, err, "%+v", tc)
			assert.Equal(t, tc.want, choice.WorkerID, "%+v", tc)
			choice.Release()
		}
	})

	t.Run("WRK-125 a small fleet is read again after its time and not before", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			db := &fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("a", 100, 0)}}
			l := NewLiveWorkers(db, "engine")
			pick := func() {
				_, err := l.Select(t.Context(), testRoute, nil)
				require.NoError(t, err)
			}
			pick()
			time.Sleep(rowTrust - time.Millisecond)
			pick()
			assert.EqualValues(t, 1, db.reads.Load())
			time.Sleep(time.Millisecond)
			pick()
			assert.EqualValues(t, 2, db.reads.Load())
			assert.Zero(t, db.confirms.Load(), "a reading that young needs no confirmation")
			l.Forget()
			pick()
			assert.EqualValues(t, 1, db.confirms.Load(), "what was read before Forget is confirmed")
		})
	})

	t.Run("WRK-125 a batch of runs waits for one reading of the fleet", func(t *testing.T) {
		t.Parallel()
		db := &fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("a", 1000, 0)}, hold: make(chan struct{})}
		l := NewLiveWorkers(db, "engine")
		wg := tasks.New(t)
		ask := func() {
			_, err := l.Select(ctx, testRoute, nil)
			assert.NoError(t, err)
		}
		// The first read is under way before the others ask, or it could hold more than one of them.
		wg.Go(ask)
		require.Eventually(t, func() bool { return db.reads.Load() == 1 }, 5*time.Second, time.Millisecond)
		for range 99 {
			wg.Go(ask)
		}
		require.Eventually(t, func() bool { return l.reads.Waiting() == 99 }, 5*time.Second, time.Millisecond)
		close(db.hold)
		wg.Wait()
		assert.EqualValues(t, 1, db.reads.Load())
	})

	t.Run("WRK-125 a database slower than a reading is trusted still gives an answer", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			db := &fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("a", 1, 0)}, slow: 2 * rowTrust}
			l := NewLiveWorkers(db, "engine")
			_, err := l.Select(t.Context(), testRoute, nil)
			require.NoError(t, err)
			_, err = l.Select(t.Context(), testRoute, nil)
			require.ErrorIs(t, err, ErrNoWorkerForQueue)
			assert.EqualValues(t, 2, db.reads.Load())
		})
	})

	t.Run("WRK-125 a failed read is an error of the call", func(t *testing.T) {
		t.Parallel()
		_, err := NewLiveWorkers(&fakeLiveWorkers{err: errors.New("database is away")}, "engine").Select(ctx, testRoute, nil)
		require.ErrorContains(t, err, "database is away")
		require.NotErrorIs(t, err, ErrNoWorkerForQueue)
	})
}

// A large fleet is read rarely, so the row of a chosen worker is what counts.
func TestLiveWorkersOfALargeFleet(t *testing.T) {
	t.Parallel()
	// start returns an engine whose reading of the fleet is too old to be trusted and too young to be
	// repeated.
	start := func(t *testing.T, workers []store.RoutableWorker) (*fakeLiveWorkers, *LiveWorkers) {
		t.Helper()
		db := &fakeLiveWorkers{workers: workers}
		l := NewLiveWorkers(db, "engine")
		require.NotEmpty(t, l.SnapshotWorkerQueueAvailability().Queues)
		time.Sleep(rowTrust)
		return db, l
	}

	t.Run("WRK-125 a run costs the confirmation of its worker and no reading of the fleet", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			db, l := start(t, idleFleet())
			const runs = 60
			won := sync.Map{}
			wg := tasks.New(t)
			for range runs {
				wg.Go(func() {
					choice, err := l.Select(t.Context(), testRoute, nil)
					if err != nil {
						assert.Fail(t, "no worker", err.Error())
						return
					}
					_, twice := won.LoadOrStore(choice.WorkerID, true)
					assert.False(t, twice, "an idle worker is there for every run")
				})
			}
			wg.Wait()
			assert.EqualValues(t, 1, db.reads.Load())
			assert.EqualValues(t, runs, db.confirmed.Load())
		})
	})

	t.Run("WRK-125 a worker that left, drains or filled up since the reading gets no task", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			fleet := idleFleet()
			// The best three by the old reading, then one that is as good as it was.
			fleet[0], fleet[1], fleet[2], fleet[3] =
				liveWorker("left", 40, 0), liveWorker("full", 39, 0), liveWorker("busier", 38, 0), liveWorker("same", 37, 0)
			db, l := start(t, slices.Clone(fleet))
			fleet[1].OpenTasks, fleet[2].OpenTasks = 39, 30
			db.set(fleet[1:]...)
			choice, err := l.Select(t.Context(), testRoute, nil)
			require.NoError(t, err)
			assert.Equal(t, "same", choice.WorkerID)
			assert.EqualValues(t, 1, db.reads.Load())
		})
	})

	t.Run("WRK-125 a worker that moved gets its task at its new gateway", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			fleet := idleFleet()
			fleet[0] = liveWorker("moves", 40, 0)
			db, l := start(t, slices.Clone(fleet))
			fleet[0].GatewayID = "new-gateway"
			db.set(fleet...)
			choice, err := l.Select(t.Context(), testRoute, nil)
			require.NoError(t, err)
			assert.Equal(t, "new-gateway", choice.GatewayID)
		})
	})

	t.Run("WRK-125 a worker that comes back for another environment gets no run of the one it left", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			fleet := idleFleet()
			fleet[0] = liveWorker("pinned", 40, 0)
			db, l := start(t, slices.Clone(fleet))
			fleet[0].EnvironmentID = "dev"
			db.set(fleet...)
			// The choice for its new environment confirms the row and makes it trusted.
			for _, tc := range []struct{ environment, want string }{{"dev", "pinned"}, {"prod", ""}, {"dev", "pinned"}} {
				route := testRoute
				route.EnvironmentID = tc.environment
				choice, err := l.Select(t.Context(), route, nil)
				require.NoError(t, err)
				if tc.want == "" {
					assert.NotEqual(t, "pinned", choice.WorkerID)
				} else {
					assert.Equal(t, tc.want, choice.WorkerID)
				}
			}
			assert.EqualValues(t, 1, db.reads.Load())
		})
	})

	t.Run("WRK-125 a full fleet takes each task in the slot that another one leaves", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			fleet := idleFleet()
			for i := range fleet {
				fleet[i].OpenTasks = fleet[i].SlotsTotal
			}
			fleet[77].OpenTasks--
			db, l := start(t, fleet)
			choice, err := l.Select(t.Context(), testRoute, nil)
			require.NoError(t, err)
			assert.Equal(t, "w77", choice.WorkerID)
			for range 10 {
				assert.Empty(t, l.SnapshotWorkerQueueAvailability())
				choice.Release()
				assert.Equal(t, 1, l.SnapshotWorkerQueueAvailability().SlotsAvailable)
				choice, err = l.Select(t.Context(), testRoute, nil)
				require.NoError(t, err)
				assert.Equal(t, "w77", choice.WorkerID)
			}
			assert.EqualValues(t, 1, db.reads.Load())
		})
	})

	t.Run("WRK-125 a worker that just connected gets work after the next reading of the fleet", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			fleet := idleFleet()
			for i := range fleet {
				fleet[i].OpenTasks = fleet[i].SlotsTotal - 1
			}
			db, l := start(t, slices.Clone(fleet))
			for i := range fleet {
				fleet[i].OpenTasks++
			}
			db.set(append(fleet, liveWorker("new", 1, 0))...)
			began := time.Now()
			choice, err := l.Select(t.Context(), testRoute, nil)
			require.NoError(t, err)
			assert.Equal(t, "new", choice.WorkerID)
			assert.LessOrEqual(t, time.Since(began), fleetAge(len(fleet)))
			assert.EqualValues(t, 2, db.reads.Load())
			assert.LessOrEqual(t, db.confirms.Load(), int32(maxConfirms*(time.Second/rowTrust)), "a wrong view is not worked off row by row")

			_, err = l.Select(t.Context(), testRoute, nil)
			require.ErrorIs(t, err, ErrNoWorkerForQueue, "a fresh reading says that nothing is free")
		})
	})

	t.Run("WRK-125 a call that ends stops waiting for the next reading", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			_, l := start(t, idleFleet())
			route := testRoute
			route.Queue = "nobody"
			ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			defer cancel()
			_, err := l.Select(ctx, route, nil)
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})
	})

	t.Run("WRK-125 the fleet is read less often the larger it is", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, rowTrust, fleetAge(0))
		assert.Equal(t, rowTrust, fleetAge(200))
		assert.Equal(t, time.Second, fleetAge(10_000))
		assert.Equal(t, maxFleetAge, fleetAge(1_000_000))
	})
}

func TestLiveWorkersQueues(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("WRK-125 the claim limit follows what this engine has sent without a read", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			db := &fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("a", 3, 1), liveWorker("full", 2, 2), liveWorker("over", 1, 4)}}
			l := NewLiveWorkers(db, "engine")
			ref := domain.WorkerQueueRef{ProjectID: "p", QueueName: "default"}
			want := domain.WorkerQueueAvailability{
				Queues: []domain.WorkerQueueRef{ref}, SlotsAvailable: 2, Free: map[domain.WorkerQueueRef]int{ref: 2},
			}
			require.Equal(t, want, l.SnapshotWorkerQueueAvailability())
			choice, err := l.Select(t.Context(), testRoute, nil)
			require.NoError(t, err)
			want.SlotsAvailable, want.Free[ref] = 1, 1
			assert.Equal(t, want, l.SnapshotWorkerQueueAvailability())
			second, err := l.Select(t.Context(), testRoute, nil)
			require.NoError(t, err)
			assert.Empty(t, l.SnapshotWorkerQueueAvailability(), "a queue without a free slot is not claimed from")
			second.Release()
			choice.Release()
			assert.Equal(t, 2, l.SnapshotWorkerQueueAvailability().SlotsAvailable)
			assert.EqualValues(t, 1, db.reads.Load())
		})
	})

	t.Run("WRK-125 the tasks of this engine count again when their worker comes back", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			db := &fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("a", 2, 0)}}
			l := NewLiveWorkers(db, "engine")
			choice, err := l.Select(t.Context(), testRoute, nil)
			require.NoError(t, err)
			db.set()
			time.Sleep(rowTrust)
			require.Empty(t, l.SnapshotWorkerQueueAvailability())
			db.set(liveWorker("a", 2, 0))
			time.Sleep(rowTrust)
			assert.Equal(t, 1, l.SnapshotWorkerQueueAvailability().SlotsAvailable)
			db.set()
			time.Sleep(rowTrust)
			require.Empty(t, l.SnapshotWorkerQueueAvailability())
			choice.Release()
			assert.Empty(t, l.workers, "nothing is kept of a worker that is gone")
		})
	})

	t.Run("WRK-125 no queue is claimed from when the read fails", func(t *testing.T) {
		t.Parallel()
		db := &fakeLiveWorkers{err: errors.New("away")}
		l := NewLiveWorkers(db, "engine")
		assert.Empty(t, l.SnapshotWorkerQueueAvailability().Queues)
		assert.Empty(t, l.SnapshotWorkerQueueAvailability().Queues)
		assert.EqualValues(t, 1, db.reads.Load(), "a database that is away is not asked at every poll")
	})

	// Run with -race: choices, releases and readings at the same time never give out a slot twice.
	t.Run("WRK-125 calls that come together never get more slots than there are", func(t *testing.T) {
		t.Parallel()
		l := NewLiveWorkers(&fakeLiveWorkers{workers: []store.RoutableWorker{liveWorker("a", 3, 0), liveWorker("b", 2, 0)}}, "engine")
		var held sync.Map
		wg := tasks.New(t)
		for range 20 {
			wg.Go(func() {
				for range 50 {
					choice, err := l.Select(ctx, testRoute, nil)
					if err != nil {
						if errors.Is(err, ErrNoWorkerForQueue) {
							continue
						}
						assert.Fail(t, "not a missing worker", err.Error())
						return
					}
					count, _ := held.LoadOrStore(choice.WorkerID, &atomic.Int32{})
					n, _ := count.(*atomic.Int32)
					assert.LessOrEqual(t, n.Add(1), map[string]int32{"a": 3, "b": 2}[choice.WorkerID])
					l.SnapshotWorkerQueueAvailability()
					l.Forget()
					n.Add(-1)
					choice.Release()
				}
			})
		}
		wg.Wait()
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
