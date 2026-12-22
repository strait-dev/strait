package worker

import (
	"context"
	"maps"
	"sync"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
)

// workerSlots counts the worker-mode runs this process claimed that have not taken the slot of a worker yet.
// The worker plane does not know of them, so a claim that went by its count alone would claim for the
// same open slot again until they do.
type workerSlots struct {
	mu      sync.Mutex
	pending map[domain.WorkerQueueRef]int
	// short says a claim got less room because of them, so the next one that takes its slot has to ask
	// for another claim.
	short bool
}

// open returns what the snapshot leaves for another claim, and whether runs that wait for a slot made it
// less. Those are counted before the snapshot is taken: one that takes its slot in between is counted twice,
// which only makes this claim smaller.
func (s *workerSlots) open(snapshot func() domain.WorkerQueueAvailability) (available domain.WorkerQueueAvailability, short bool) {
	s.mu.Lock()
	held := maps.Clone(s.pending)
	s.short = len(held) > 0
	s.mu.Unlock()

	available = snapshot()
	for queue, n := range held {
		available.Take(queue, n)
	}
	return available, len(held) > 0
}

// hold counts a claimed run until the function it returns is called, the first time. That reports whether
// a claim was made smaller meanwhile.
func (s *workerSlots) hold(run *domain.JobRun) (release func() (short bool)) {
	queue := run.WorkerRoute
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		s.pending = make(map[domain.WorkerQueueRef]int)
	}
	s.pending[queue]++
	released := false
	return func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		if released {
			return false
		}
		released = true
		s.pending[queue]--
		if s.pending[queue] == 0 {
			delete(s.pending, queue)
		}
		short := s.short
		s.short = false
		return short
	}
}

// awaitSlot counts a claimed worker-mode run as waiting for a slot until its call takes one or done is called.
func (e *Executor) awaitSlot(ctx context.Context, run *domain.JobRun) (callCtx context.Context, done func()) {
	release := e.slots.hold(run)
	done = func() {
		if release() {
			//nolint:contextcheck,nolintlint // the drain outlives the run whose slot asked for it
			e.drain.request(context.Background())
		}
	}
	return workertask.WithSlotTaken(ctx, done), done
}
