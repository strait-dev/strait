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

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/groupcommit"
	"strait/internal/store"
)

const (
	// rowTrust is how long an engine sends tasks to a worker by one reading of its row. A choice by an
	// older one is confirmed first.
	rowTrust = 200 * time.Millisecond
	// fleetReadPerWorker is the time between two readings of the whole fleet for each worker in it, so
	// that they take the same small share of the database whatever its size. The time is at least
	// rowTrust and at most maxFleetAge. A worker that connected meanwhile gets its first task that much
	// later.
	fleetReadPerWorker = 100 * time.Microsecond
	maxFleetAge        = 5 * time.Second
	// maxConfirms is how many choices that turned out wrong one call makes before it waits for the next
	// reading of the fleet.
	maxConfirms = 4
	// fleetReadTimeout bounds a reading of the fleet, which the claim of an engine waits for.
	fleetReadTimeout = 5 * time.Second
)

// ErrNoWorkerForJob is returned when the queue has a live worker with a free slot and none of
// those takes the job. Asking again at once would get the same answer.
var ErrNoWorkerForJob = fmt.Errorf("none of them takes the job: %w", ErrNoWorkerForQueue)

// noJob stands alone in the jobs of a worker that runs none, here and in the row of the worker. No job has an empty
// slug and a registration may not name one, so nothing matches it, also in an engine of an earlier release.
const noJob = ""

// runsJob reports whether a worker that named jobs takes the job. One that named none takes all.
func runsJob(jobs []string, slug string) bool {
	return len(jobs) == 0 || (slug != noJob && slices.Contains(jobs, slug))
}

// Route is what a worker must serve to take a call: the job, or the workflow in a code version.
type Route struct {
	store.WorkerRoute

	JobSlug string
	// Workflow and CodeVersion are set for the call of a workflow run, and JobSlug is then empty. A
	// gateway sends such a call only to a worker that listed the workflow in that code version.
	Workflow, CodeVersion string
}

// takesRow reports whether a worker, as its row describes it, takes a call of the route.
func (r Route) takesRow(row *store.RoutableWorker) bool {
	if r.Workflow != "" {
		return row.CodeVersion == r.CodeVersion && slices.Contains(row.WorkflowSlugs, r.Workflow)
	}
	return runsJob(row.JobSlugs, r.JobSlug)
}

// takesStream reports whether a worker connected to this process takes a call of the route.
func (r Route) takesStream(w *ConnectedWorker) bool {
	if r.Workflow != "" {
		_, serves := w.Workflows[r.Workflow]
		return serves && w.CodeVersion == r.CodeVersion
	}
	return runsJob(w.JobSlugs, r.JobSlug)
}

// Selector picks the worker a task goes to. refused holds the ids of the workers that must not be
// picked again. It returns ErrNoWorkerForQueue when no worker is left. The caller releases the
// choice once the worker no longer has the task.
type Selector interface {
	Select(ctx context.Context, route Route, refused map[string]bool) (Choice, error)
	// Forget stops trusting what was read so far, after a choice turned out to be out of date.
	Forget()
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
	ListRoutableWorkers(ctx context.Context, system store.SystemScope, engineID string) ([]store.RoutableWorker, error)
	ConfirmWorkerChoices(ctx context.Context, system store.SystemScope, engineID string, choices []store.WorkerChoice) ([]*store.RoutableWorker, error)
}

var _ liveWorkerStore = (*store.Queries)(nil)

// LiveWorkers selects among the workers of every gateway, as their rows in the database describe
// them. The load of a worker is the open tasks other processes gave it and the slots that calls of its
// earlier streams hold, as of the last reading, and the tasks this engine gave it, as of now.
//
// The engine keeps the whole fleet in memory. Reading it costs the database the more the more workers
// there are, so it is read at a bounded rate (fleetReadPerWorker) and not for each batch of runs. The
// row of a chosen worker is read again before it gets the task unless that was just done, so what a
// batch costs depends on its runs only.
type LiveWorkers struct {
	store    liveWorkerStore
	engineID string
	reads    *groupcommit.Group[struct{}, struct{}]
	confirms *groupcommit.Group[store.WorkerChoice, *store.RoutableWorker]

	mu      sync.Mutex
	workers map[workerKey]*fleetWorker
	// fleet holds the workers of the last reading, and routes the same by what they registered for.
	// The environment of such a route is empty for the workers that serve every one.
	fleet  []*fleetWorker
	routes map[store.WorkerRoute][]*fleetWorker
	// readAt is when the last reading of the fleet began, zero when it failed, and nextRead when
	// the next may begin.
	readAt, nextRead time.Time
	// trustFrom is when Forget was last called. What was read before has to be confirmed.
	trustFrom time.Time
}

type workerKey struct{ projectID, workerID string }

// fleetWorker is what the engine knows about one worker. All but the key changes under the lock of
// LiveWorkers.
type fleetWorker struct {
	key workerKey
	row store.RoutableWorker
	// readAt is when the statement that read the row began.
	readAt time.Time
	// gone is true once a reading no longer found it.
	gone bool
	// sent counts the open tasks this engine gave it.
	sent int
}

func (w *fleetWorker) free() int { return w.row.SlotsTotal - w.row.Taken() - w.sent }

// serves looks at the row, because the worker may have connected for another environment or queue since
// the fleet was sorted by route.
func (w *fleetWorker) serves(route store.WorkerRoute) bool {
	return (w.row.EnvironmentID == "" || w.row.EnvironmentID == route.EnvironmentID) && slices.Contains(w.row.Queues, route.Queue)
}

var _ Selector = (*LiveWorkers)(nil)

// NewLiveWorkers returns the selector of the engine called engineID.
func NewLiveWorkers(s liveWorkerStore, engineID string) *LiveWorkers {
	l := &LiveWorkers{store: s, engineID: engineID, workers: map[workerKey]*fleetWorker{}}
	l.reads = groupcommit.New(l.readFleet)
	l.confirms = groupcommit.New(func(ctx context.Context, choices []store.WorkerChoice) ([]*store.RoutableWorker, error) {
		return s.ConfirmWorkerChoices(ctx, taskRoutingScope, engineID, choices)
	})
	return l
}

// Select picks the worker with the most free slots, at random among equals. It never says that none is
// left by a reading that is older than rowTrust and than the call: it waits for the next one first.
func (l *LiveWorkers) Select(ctx context.Context, route Route, refused map[string]bool) (Choice, error) {
	began := time.Now()
	for try := 1; ; try++ {
		picked, err := l.pick(ctx, route, refused, began)
		if err != nil {
			return Choice{}, err
		}
		last := try%maxConfirms == 0
		if picked.worker != nil {
			choice, ok, err := l.settle(ctx, route, picked, last)
			if ok || err != nil {
				return choice, err
			}
		}
		if picked.worker == nil || last {
			if err := l.awaitFleet(ctx); err != nil {
				return Choice{}, fmt.Errorf("find a worker: %w", err)
			}
		}
	}
}

// Forget makes the next choices be confirmed, and a worker that is missing be looked for again.
func (l *LiveWorkers) Forget() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.trustFrom = time.Now()
}

// SnapshotWorkerQueueAvailability returns the queues with a free slot on a live worker and how many
// slots are free in all, so that the engine never claims a run no live worker can take. A read that
// fails returns none, and the runs stay queued.
func (l *LiveWorkers) SnapshotWorkerQueueAvailability() domain.WorkerQueueAvailability {
	var available domain.WorkerQueueAvailability
	ctx := store.PlatformContext(context.Background(), store.PlatformExecutor)
	if err := l.keepFleet(ctx); err != nil {
		if !errors.Is(err, context.Canceled) {
			slog.Warn("worker routing: live workers could not be read", fieldError, err)
		}
		return available
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	available.Free = make(map[domain.WorkerQueueRef]int, len(l.routes))
	hasRoom := func(w *fleetWorker) bool { return !w.gone && w.free() > 0 }
	for _, w := range l.fleet {
		if hasRoom(w) {
			available.SlotsAvailable += w.free()
		}
	}
	for route, workers := range l.routes {
		free := lo.SumBy(lo.Filter(workers, func(w *fleetWorker, _ int) bool { return hasRoom(w) }), (*fleetWorker).free)
		if free > 0 {
			ref := domain.WorkerQueueRef{ProjectID: route.ProjectID, EnvironmentID: route.EnvironmentID, QueueName: route.Queue}
			available.Queues = append(available.Queues, ref)
			available.Free[ref] = free
		}
	}
	if len(available.Queues) == 0 {
		return domain.WorkerQueueAvailability{}
	}
	return available
}

// search looks for the worker with the most free slots.
type search struct {
	best             *fleetWorker
	mostFree, equals int
	// anyFree is true once a worker had a free slot, whatever jobs it runs.
	anyFree bool
}

func (s *search) among(workers []*fleetWorker, route Route, refused map[string]bool) {
	for _, w := range workers {
		free := w.free()
		if free <= 0 || w.gone || refused[w.key.workerID] || !w.serves(route.WorkerRoute) {
			continue
		}
		s.anyFree = true
		if free < s.mostFree || !route.takesRow(&w.row) {
			continue
		}
		if free > s.mostFree {
			s.mostFree, s.equals = free, 0
		}
		s.equals++
		if rand.IntN(s.equals) == 0 { //nolint:gosec // spreads load, decides nothing a caller may not guess
			s.best = w
		}
	}
}

// pickedWorker is a worker that holds a slot for a task, with what was known when it was picked.
type pickedWorker struct {
	worker    *fleetWorker
	gatewayID string
	// taken is how many of its slots others had.
	taken int
	// trusted is true for a worker whose row was read just now.
	trusted bool
}

// pick takes a slot of the best worker in memory. It returns no worker when none is left by a reading
// that is too old to say so, and an error when the reading is fresh or later than began.
func (l *LiveWorkers) pick(ctx context.Context, route Route, refused map[string]bool, began time.Time) (pickedWorker, error) {
	if err := l.keepFleet(ctx); err != nil {
		return pickedWorker{}, fmt.Errorf("find a worker: %w", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	var found search
	everywhere := route.WorkerRoute
	everywhere.EnvironmentID = ""
	found.among(l.routes[everywhere], route, refused)
	if route.EnvironmentID != "" {
		found.among(l.routes[route.WorkerRoute], route, refused)
	}
	if w := found.best; w != nil {
		w.sent++
		return pickedWorker{worker: w, gatewayID: w.row.GatewayID, taken: w.row.Taken(), trusted: l.trusts(w.readAt)}, nil
	}
	if l.readAt.Before(began) && !l.trusts(l.readAt) {
		return pickedWorker{}, nil
	}
	if found.anyFree {
		return pickedWorker{}, ErrNoWorkerForJob
	}
	return pickedWorker{}, ErrNoWorkerForQueue
}

// trusts reports whether a reading that began at readAt needs no confirmation. l.mu is held.
func (l *LiveWorkers) trusts(readAt time.Time) bool {
	return readAt.After(l.trustFrom) && time.Since(readAt) < rowTrust
}

// settle makes a choice of a picked worker. One that is not trusted is confirmed first, and gives its
// slot back when it is not chosen.
func (l *LiveWorkers) settle(ctx context.Context, route Route, p pickedWorker, anyFree bool) (choice Choice, ok bool, err error) {
	gatewayID := p.gatewayID
	if !p.trusted {
		gatewayID, ok, err = l.confirm(ctx, route, p, anyFree)
		if err != nil || !ok {
			l.release(p.worker)
			return Choice{}, false, err
		}
	}
	return Choice{
		WorkerID: p.worker.key.workerID, GatewayID: gatewayID,
		Release: sync.OnceFunc(func() { l.release(p.worker) }),
	}, true, nil
}

// confirm reads the row of a picked worker again. It returns its gateway and whether it still gets the
// task: it serves the route and others have no more of its slots than when it was picked. With anyFree
// one free slot is enough.
func (l *LiveWorkers) confirm(ctx context.Context, route Route, p pickedWorker, anyFree bool) (gatewayID string, ok bool, err error) {
	w := p.worker
	// Taken before the read, so the answer is never thought newer than it is.
	readAt := time.Now()
	now, err := l.confirms.Add(ctx, store.WorkerChoice{WorkerRoute: route.WorkerRoute, WorkerID: w.key.workerID})
	if err != nil {
		return "", false, fmt.Errorf("find a worker: %w", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if w.readAt.Before(readAt) {
		w.readAt, w.gone = readAt, now == nil
		if now != nil {
			w.row = *now
		}
	}
	if now == nil || !route.takesRow(now) {
		return "", false, nil
	}
	// The slot of this task is in w.sent already.
	return now.GatewayID, w.free() >= 0 && (anyFree || now.Taken() <= p.taken), nil
}

func (l *LiveWorkers) release(w *fleetWorker) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w.sent--
	if w.sent <= 0 && w.gone && l.workers[w.key] == w {
		delete(l.workers, w.key)
	}
}

// keepFleet reads the fleet when its time has come.
func (l *LiveWorkers) keepFleet(ctx context.Context) error {
	if l.untilNextRead() > 0 {
		return nil
	}
	_, err := l.reads.Add(ctx, struct{}{})
	return err
}

// awaitFleet waits until the fleet may be read again, but not for long: a task of this engine may end
// and free a slot meanwhile.
func (l *LiveWorkers) awaitFleet(ctx context.Context) error {
	wait := min(l.untilNextRead(), rowTrust)
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (l *LiveWorkers) untilNextRead() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return time.Until(l.nextRead)
}

// fleetAge is how long a reading of so many workers is kept.
func fleetAge(workers int) time.Duration {
	return min(max(time.Duration(workers)*fleetReadPerWorker, rowTrust), maxFleetAge)
}

// readFleet reads the workers of every gateway, once for all who asked together. Those who asked while
// another one was under way have their answer in that one.
func (l *LiveWorkers) readFleet(ctx context.Context, asked []struct{}) ([]struct{}, error) {
	if l.untilNextRead() > 0 {
		return asked, nil
	}
	ctx, cancel := context.WithTimeout(ctx, fleetReadTimeout)
	defer cancel()
	readAt := time.Now()
	found, err := l.store.ListRoutableWorkers(ctx, taskRoutingScope, l.engineID)

	l.mu.Lock()
	defer l.mu.Unlock()
	l.fleet, l.routes = nil, nil
	if err != nil {
		l.readAt, l.nextRead = time.Time{}, time.Now().Add(rowTrust)
		return nil, err
	}
	// From the end of this one, so that a slow database is not read without a pause.
	l.readAt, l.nextRead = readAt, time.Now().Add(fleetAge(len(found)))
	l.fleet, l.routes = make([]*fleetWorker, 0, len(found)), map[store.WorkerRoute][]*fleetWorker{}
	for i := range found {
		row := &found[i]
		key := workerKey{row.ProjectID, row.WorkerID}
		w := l.workers[key]
		if w == nil {
			w = &fleetWorker{key: key}
			l.workers[key] = w
		}
		// A confirmation that began later knows better.
		if w.readAt.Before(readAt) {
			w.row, w.readAt, w.gone = *row, readAt, false
		}
		l.fleet = append(l.fleet, w)
		for _, queue := range row.Queues {
			route := store.WorkerRoute{ProjectID: row.ProjectID, EnvironmentID: row.EnvironmentID, Queue: queue}
			l.routes[route] = append(l.routes[route], w)
		}
	}
	for key, w := range l.workers {
		if w.readAt.Before(readAt) {
			w.gone = true
			if w.sent <= 0 {
				delete(l.workers, key)
			}
		}
	}
	return asked, nil
}
