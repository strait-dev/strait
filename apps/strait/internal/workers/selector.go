package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// routeCacheTTL is how long an engine routes by one reading of the live workers. A worker that
	// connected meanwhile gets its first task that much later. One that left declines, or its task
	// is taken back.
	routeCacheTTL = 200 * time.Millisecond
	// maxCachedRoutes is how many routes are kept before the old ones are dropped.
	maxCachedRoutes = 1024
	// queueReadTimeout bounds the read of the live queues, which the claim of an engine waits for.
	queueReadTimeout = 5 * time.Second
)

// ErrNoWorkerForJob is returned when the queue has a live worker with a free slot and none of
// those takes the job. Asking again at once would get the same answer.
var ErrNoWorkerForJob = fmt.Errorf("none of them takes the job: %w", ErrNoWorkerForQueue)

// runsJob reports whether a worker that named jobs takes the job. One that named none takes all.
func runsJob(jobs []string, slug string) bool {
	return len(jobs) == 0 || slices.Contains(jobs, slug)
}

// Route is what a worker must serve to take a call.
type Route struct {
	store.WorkerRoute

	JobSlug string
}

// Selector picks the worker a task goes to. refused holds the ids of the workers that must not be
// picked again. It returns ErrNoWorkerForQueue when no worker is left. The caller releases the
// choice once the worker no longer has the task.
type Selector interface {
	Select(ctx context.Context, route Route, refused map[string]bool) (Choice, error)
	// Forget drops what is remembered about a route, after a choice turned out to be out of date.
	Forget(route Route)
}

// Choice is a worker a task is meant for, counted as one of its open tasks until Release.
type Choice struct {
	WorkerID  string
	GatewayID string
	Release   func()
}

// liveWorkerStore reads the workers other processes hold streams for; store.Queries is the
// implementation.
type liveWorkerStore interface {
	ListRoutableWorkers(ctx context.Context, system store.SystemScope, engineID string, routes []store.WorkerRoute) ([][]store.RoutableWorker, error)
	ListRoutableQueues(ctx context.Context, system store.SystemScope) (domain.WorkerQueueAvailability, error)
}

var _ liveWorkerStore = (*store.Queries)(nil)

// LiveWorkers selects among the workers of every gateway, as their rows in the database describe
// them. The load of a worker is the open tasks other processes gave it, as of the last reading,
// and the ones this engine gave it, as of now. The routes a claimed batch asks for together are
// read by one statement.
type LiveWorkers struct {
	store    liveWorkerStore
	engineID string
	now      func() time.Time
	load     groupCommit[store.WorkerRoute, []store.RoutableWorker]

	mu     sync.Mutex
	routes map[store.WorkerRoute]knownRoute
	// sent counts the open tasks this engine gave each worker, keyed like the registry, and
	// sentTotal all of them.
	sent      map[string]int
	sentTotal int

	// queueMu is held while the queues are read, so claims that come together share one read.
	queueMu      sync.Mutex
	queues       domain.WorkerQueueAvailability
	queuesReadAt time.Time
	// queuesSent is sentTotal at the last read.
	queuesSent int
}

type knownRoute struct {
	workers []store.RoutableWorker
	readAt  time.Time
}

var _ Selector = (*LiveWorkers)(nil)

// NewLiveWorkers returns the selector of the engine called engineID.
func NewLiveWorkers(s liveWorkerStore, engineID string) *LiveWorkers {
	l := &LiveWorkers{
		store: s, engineID: engineID, now: time.Now,
		routes: map[store.WorkerRoute]knownRoute{}, sent: map[string]int{},
	}
	l.load.do = l.read
	return l
}

// Select picks the worker with the most free slots, at random among equals.
func (l *LiveWorkers) Select(ctx context.Context, route Route, refused map[string]bool) (Choice, error) {
	workers, err := l.workersOf(ctx, route.WorkerRoute)
	if err != nil {
		return Choice{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	var best *store.RoutableWorker
	mostFree, equals, anyFree := 0, 0, false
	for i := range workers {
		w := &workers[i]
		free := w.SlotsTotal - w.OpenTasks - l.sent[workerRegistryKey(w.ProjectID, w.WorkerID)]
		if free <= 0 || refused[w.WorkerID] {
			continue
		}
		anyFree = true
		if free < mostFree || !runsJob(w.JobSlugs, route.JobSlug) {
			continue
		}
		if free > mostFree {
			mostFree, equals = free, 0
		}
		equals++
		if rand.IntN(equals) == 0 { //nolint:gosec // spreads load, decides nothing a caller may not guess
			best = w
		}
	}
	if best == nil {
		if anyFree {
			return Choice{}, ErrNoWorkerForJob
		}
		return Choice{}, ErrNoWorkerForQueue
	}
	key := workerRegistryKey(best.ProjectID, best.WorkerID)
	l.sent[key]++
	l.sentTotal++
	return Choice{
		WorkerID: best.WorkerID, GatewayID: best.GatewayID,
		Release: sync.OnceFunc(func() { l.release(key) }),
	}, nil
}

// Forget makes the next Select of the route read its workers again.
func (l *LiveWorkers) Forget(route Route) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.routes, route.WorkerRoute)
}

// SnapshotWorkerQueues returns the queues of SnapshotWorkerQueueAvailability.
func (l *LiveWorkers) SnapshotWorkerQueues() []domain.WorkerQueueRef {
	return l.SnapshotWorkerQueueAvailability().Queues
}

// SnapshotWorkerQueueAvailability returns the queues this engine may claim runs from, so that it
// never claims a run no live worker can take. A read that fails returns none, and the runs stay
// queued.
func (l *LiveWorkers) SnapshotWorkerQueueAvailability() domain.WorkerQueueAvailability {
	l.queueMu.Lock()
	defer l.queueMu.Unlock()

	sent := l.openTasks()
	if now := l.now(); now.Sub(l.queuesReadAt) >= routeCacheTTL {
		ctx, cancel := context.WithTimeout(
			store.PlatformContext(context.Background(), store.PlatformExecutor), queueReadTimeout)
		defer cancel()
		queues, err := l.store.ListRoutableQueues(ctx, taskRoutingScope)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				slog.Warn("worker routing: live worker queues could not be read", fieldError, err)
			}
			queues = domain.WorkerQueueAvailability{}
		}
		l.queues, l.queuesReadAt, l.queuesSent = queues, now, sent
	}
	// The tasks sent since the read hold slots it did not see.
	free := l.queues.SlotsAvailable - max(sent-l.queuesSent, 0)
	if free <= 0 {
		return domain.WorkerQueueAvailability{}
	}
	return domain.WorkerQueueAvailability{Queues: slices.Clone(l.queues.Queues), SlotsAvailable: free}
}

func (l *LiveWorkers) release(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sentTotal--
	l.sent[key]--
	if l.sent[key] <= 0 {
		delete(l.sent, key)
	}
}

func (l *LiveWorkers) workersOf(ctx context.Context, route store.WorkerRoute) ([]store.RoutableWorker, error) {
	l.mu.Lock()
	known, ok := l.routes[route]
	l.mu.Unlock()
	if ok && l.now().Sub(known.readAt) < routeCacheTTL {
		return known.workers, nil
	}
	workers, err := l.load.add(ctx, route)
	if err != nil {
		return nil, fmt.Errorf("find a worker: %w", err)
	}
	return workers, nil
}

// read answers a batch of routes, each read once, and remembers the answers.
func (l *LiveWorkers) read(ctx context.Context, asked []store.WorkerRoute) ([][]store.RoutableWorker, error) {
	var routes []store.WorkerRoute
	index := make(map[store.WorkerRoute]int, len(asked))
	for _, r := range asked {
		if _, ok := index[r]; !ok {
			index[r] = len(routes)
			routes = append(routes, r)
		}
	}
	// Taken before the read, so the answer is never thought newer than it is.
	readAt := l.now()
	found, err := l.store.ListRoutableWorkers(ctx, taskRoutingScope, l.engineID, routes)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.routes) >= maxCachedRoutes {
		for r, known := range l.routes {
			if readAt.Sub(known.readAt) >= routeCacheTTL {
				delete(l.routes, r)
			}
		}
	}
	for i, r := range routes {
		l.routes[r] = knownRoute{workers: found[i], readAt: readAt}
	}
	answers := make([][]store.RoutableWorker, len(asked))
	for i, r := range asked {
		answers[i] = found[index[r]]
	}
	return answers, nil
}

func (l *LiveWorkers) openTasks() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.sentTotal
}
