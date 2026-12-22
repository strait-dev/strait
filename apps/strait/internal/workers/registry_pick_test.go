package workers

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// eligibleBest is the answer a dispatch must give: the most free slots among the active workers
// of the project that serve the queue and its environment. It reads every worker, which is what
// the registry's index exists to avoid.
func eligibleBest(r *ConnectionRegistry, projectID, queue, environmentID string) (best int32, found bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, w := range r.workers {
		if w.ProjectID != projectID || w.Status != "active" || w.SlotsAvailable <= 0 ||
			(w.EnvironmentID != "" && w.EnvironmentID != environmentID) || !slices.Contains(w.Queues, queue) {
			continue
		}
		if !found || w.SlotsAvailable > best {
			best, found = w.SlotsAvailable, true
		}
	}
	return best, found
}

// openByReading is the answer to a poll, made by reading every worker: the queues that an active worker with
// a free slot serves, and how many slots are free.
func openByReading(r *ConnectionRegistry) (refs map[domain.WorkerQueueRef]int, slots int) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	refs = map[domain.WorkerQueueRef]int{}
	for _, w := range r.workers {
		if w.Status != "active" || w.SlotsAvailable <= 0 {
			continue
		}
		slots += int(w.SlotsAvailable)
		for _, q := range w.Queues {
			refs[domain.WorkerQueueRef{ProjectID: w.ProjectID, QueueName: q, EnvironmentID: w.EnvironmentID}] += int(w.SlotsAvailable)
		}
	}
	return refs, slots
}

// TestRegistry_ReserveTakesTheLeastLoadedWorker holds the registry to the brute-force answer through
// a long random run of the operations that change which worker a dispatch should take: streams
// joining and leaving, slots taken and given back, workers draining, and reconnects under the same
// worker ID. After every operation a reservation must succeed exactly when an eligible worker
// exists, and must take one that has as many free slots as any eligible worker. What a poll is told must
// be what reading every worker says, each queue once.
func TestRegistry_ReserveTakesTheLeastLoadedWorker(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(7, 11))
	projects := []string{"proj-a", "proj-b"}
	queues := []string{"q1", "q2", "q3"}
	environments := []string{"", "env-1", "env-2"}

	r := NewConnectionRegistry()
	type stream struct {
		project, id string
		token       uint64
	}
	var live []stream
	nextID := 0

	for step := range 6000 {
		switch op := rng.IntN(10); {
		case op < 3 || len(live) == 0:
			project := projects[rng.IntN(len(projects))]
			id := fmt.Sprintf("w%d", nextID)
			if len(live) > 0 && rng.IntN(5) == 0 {
				id = live[rng.IntN(len(live))].id // a reconnect under an existing worker ID
				project = live[rng.IntN(len(live))].project
			} else {
				nextID++
			}
			var own []string
			for _, q := range queues {
				if rng.IntN(2) == 0 {
					own = append(own, q)
				}
			}
			total := int32(1 + rng.IntN(5))
			w := makeWorker(id, project, "key-"+project, own, total)
			w.SlotsAvailable = int32(rng.IntN(int(total) + 1))
			w.EnvironmentID = environments[rng.IntN(len(environments))]
			if rng.IntN(8) == 0 {
				w.Status = "draining"
			}
			require.NoError(t, r.Register(w), "step %d", step)
			live = append(live, stream{project: project, id: id, token: w.regToken})
		case op < 4:
			i := rng.IntN(len(live))
			r.Deregister(live[i].id, live[i].token)
			live = append(live[:i], live[i+1:]...)
		case op < 7:
			s := live[rng.IntN(len(live))]
			r.IncrementProjectSlots(s.project, s.id)
		}

		open, slots := openByReading(r)
		told := r.SnapshotWorkerQueueAvailability()
		require.Len(t, told.Queues, len(open), "step %d", step)
		for _, ref := range told.Queues {
			require.Contains(t, open, ref, "step %d", step)
		}
		if len(open) > 0 {
			require.Equal(t, slots, told.SlotsAvailable, "step %d", step)
			require.Equal(t, open, told.Free, "step %d", step)
		}

		project, queue, environment := projects[rng.IntN(len(projects))], queues[rng.IntN(len(queues))], environments[rng.IntN(len(environments))]
		best, exists := eligibleBest(r, project, queue, environment)

		r.mu.RLock()
		var picked *ConnectedWorker
		if index := r.ready[projectQueue{projectID: project, queue: queue}]; index != nil {
			picked, _ = index.leastLoaded(environment, "")
		}
		r.mu.RUnlock()
		if !exists {
			require.Nil(t, picked, "step %d: nothing is eligible for %s/%s/%q", step, project, queue, environment)
			continue
		}
		require.NotNil(t, picked, "step %d: an eligible worker exists for %s/%s/%q", step, project, queue, environment)
		require.Equal(t, best, picked.SlotsAvailable, "step %d: the pick has as many free slots as any eligible worker", step)
		require.Equal(t, project, picked.ProjectID, "step %d", step)
		require.Equal(t, "active", picked.Status, "step %d", step)
		require.True(t, slices.Contains(picked.Queues, queue), "step %d", step)

		if rng.IntN(2) == 0 {
			reserved, err := r.reserveStream(project, queue, environment, "")
			require.NoError(t, err, "step %d", step)
			require.NotEmpty(t, reserved.workerID, "step %d", step)
		}
	}
}

// BenchmarkRegistryReserve is one dispatch's pick of a stream and the release of its slot, on a
// project that holds many streams. A pick that looks at every stream grows with the project; one
// that does not stays flat.
func BenchmarkRegistryReserve(b *testing.B) {
	for _, streams := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("streams=%d", streams), func(b *testing.B) {
			r := NewConnectionRegistry()
			for i := range streams {
				w := makeWorker(fmt.Sprintf("w%d", i), "proj", "key", []string{"default"}, 4)
				require.NoError(b, r.Register(w))
			}
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					reserved, err := r.reserveStream("proj", "default", "", "")
					if err != nil {
						b.Error("no stream to reserve")
						return
					}
					r.IncrementProjectSlots("proj", reserved.workerID)
				}
			})
		})
	}
}

// BenchmarkRegistryPoll is what one poll asks the registry, with the workers of many projects connected.
func BenchmarkRegistryPoll(b *testing.B) {
	for _, workers := range []int{10, 1_000, 10_000} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			r := NewConnectionRegistry()
			for i := range workers {
				w := makeWorker(fmt.Sprintf("w%d", i), fmt.Sprintf("proj-%d", i%100), "key", []string{"default", "mail"}, 4)
				require.NoError(b, r.Register(w))
			}
			b.ReportAllocs()
			for b.Loop() {
				if r.SnapshotWorkerQueueAvailability().SlotsAvailable != 4*workers {
					b.Fatal("not every slot is counted")
				}
			}
		})
	}
}
