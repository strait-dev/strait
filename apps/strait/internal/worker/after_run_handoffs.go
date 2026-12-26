package worker

import (
	"context"
	"sync"
	"time"

	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/pool"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	// handoffBatchLimit is how many finished runs a handoff worker takes from the
	// queue at once. The pipeline engine records the steps of one project's runs
	// of a batch in one transaction, at most this many (the group limit of
	// internal/pipelines), so a burst costs a transaction for each batch instead
	// of one for each run.
	handoffBatchLimit = 64
	// handoffQueueLimit and handoffQueueBytes bound the runs that wait for a
	// handoff worker, by count and by the payload and result they carry. Past
	// them a run waits handoffRoomWait for room, and then is left to the
	// step_advance timer its end wrote (store.StepAdvanceGrace), which is also
	// what hands it on after a crash.
	handoffQueueLimit = 4096
	handoffQueueBytes = 64 << 20
	// handoffRoomWait is how long the end of a run waits for room in a full
	// queue. It holds the goroutine that ended the run, which slows the claims
	// of this process while the handoffs catch up.
	handoffRoomWait = time.Second
)

// pipelineBatchCallback is a PipelineCallback that hands on many runs at once.
// pipelines.StepCallback is one: OnJobRunsTerminal records the steps of each
// project's runs together and hands each run that could not be recorded so on
// its own, so a failure of one run does not lose the others.
type pipelineBatchCallback interface {
	OnJobRunsTerminal(ctx context.Context, runs []*domain.JobRun) error
}

// handoffWorker marks the context of a handoff worker. A run that a handoff
// ends is queued without waiting for room: the worker would wait for itself.
type handoffWorker struct{}

// handoffQueue hands finished runs on to their pipelines off the completion
// path: afterRunLimit workers, each taking up to handoffBatchLimit runs from a
// bounded queue at once. The workers hold connections of the dispatch pool
// while they write, so their number, not the size of a batch, is what bounds
// the connections the handoffs take from the claims and the heartbeats. The
// zero value is ready to use.
//
// The queue lives in memory. A run is in it only after its end committed, and
// that commit wrote a step_advance timer for its step, so a run lost with the
// process, or left out of a full queue, is handed on by the timer. A handoff
// that runs twice changes nothing the second time: a step already final is
// left as it is.
type handoffQueue struct {
	mu      sync.Mutex
	pool    *pool.Pool
	hand    func(context.Context, []*domain.JobRun)
	runs    []*domain.JobRun // waiting, oldest first
	bytes   int              // the sizes of runs
	workers int              // worker tasks accepted by pool and not yet ended
	pending int              // runs accepted and not yet handed on
	idle    chan struct{}    // closed when pending gets to 0; nil while nobody waits
	room    chan struct{}    // closed when a worker takes runs; nil while nobody waits
}

// handoffSize is what a queued run holds in memory beyond its fixed fields.
func handoffSize(run *domain.JobRun) int {
	return len(run.Payload) + len(run.Result) + len(run.Error)
}

// Add queues run for hand, which every caller passes the same. It reports false
// when the queue stayed full for handoffRoomWait, or for a handoff worker at
// once, and run was not accepted.
func (q *handoffQueue) Add(ctx context.Context, run *domain.JobRun, hand func(context.Context, []*domain.JobRun)) bool {
	size := handoffSize(run)
	if !q.lockWithRoom(ctx, size) {
		return false
	}
	defer q.mu.Unlock()
	if q.pool == nil {
		q.pool = pool.New("pipeline handoff", pool.Policy{Workers: afterRunLimit, Queue: afterRunLimit})
		q.hand = hand
	}
	q.runs = append(q.runs, run)
	q.bytes += size
	q.pending++
	if q.workers >= afterRunLimit {
		return true
	}
	// The worker hands on the runs of other callers too, so it keeps no
	// transaction or read scope of this one. A worker started from inside a
	// worker inherits its mark, which is what a worker queueing more runs needs
	// anyway.
	_, err := q.pool.TryGo(store.ContextWithoutTx(context.WithoutCancel(ctx)), func(ctx context.Context) (tick.None, error) {
		q.work(context.WithValue(ctx, handoffWorker{}, true))
		return tick.None{}, nil
	})
	if err == nil {
		q.workers++
		return true
	}
	if q.workers > 0 {
		// A worker that runs takes the run with the others.
		return true
	}
	q.runs = q.runs[:len(q.runs)-1]
	q.bytes -= size
	q.settle(1)
	return false
}

// Wait returns nil once every run given to Add was handed on, or the error of
// ctx if that ends first. The handoffs then go on.
func (q *handoffQueue) Wait(ctx context.Context) error {
	q.mu.Lock()
	if q.pending == 0 {
		q.mu.Unlock()
		return nil
	}
	if q.idle == nil {
		q.idle = make(chan struct{})
	}
	idle := q.idle
	q.mu.Unlock()

	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// lockWithRoom takes the lock once the queue has room for a run of size, and
// reports true with the lock held. It reports false, without the lock, when no
// room came within handoffRoomWait, and at once for a handoff worker, which
// would wait for itself.
func (q *handoffQueue) lockWithRoom(ctx context.Context, size int) bool {
	var deadline *time.Timer
	defer func() {
		if deadline != nil {
			deadline.Stop()
		}
	}()
	for {
		q.mu.Lock()
		if q.fits(size) {
			return true
		}
		if ctx.Value(handoffWorker{}) != nil {
			q.mu.Unlock()
			return false
		}
		if deadline == nil {
			deadline = time.NewTimer(handoffRoomWait)
		}
		if q.room == nil {
			q.room = make(chan struct{})
		}
		room := q.room
		q.mu.Unlock()
		select {
		case <-room:
		case <-deadline.C:
			return false
		}
	}
}

// fits reports, under the lock, whether a run of size has room. One run fits an
// empty queue whatever its size.
func (q *handoffQueue) fits(size int) bool {
	if len(q.runs) == 0 {
		return true
	}
	return len(q.runs) < handoffQueueLimit && q.bytes+size <= handoffQueueBytes
}

// work hands on batches until the queue is empty.
func (q *handoffQueue) work(ctx context.Context) {
	for {
		batch := q.take()
		if batch == nil {
			return
		}
		telemetry.RunRecovered("pipeline handoff", func() { q.hand(ctx, batch) })
		q.mu.Lock()
		q.settle(len(batch))
		q.mu.Unlock()
	}
}

// take removes the next batch, or ends the worker when there is none.
func (q *handoffQueue) take() []*domain.JobRun {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.runs) == 0 {
		q.workers--
		return nil
	}
	n := min(len(q.runs), handoffBatchLimit)
	batch := make([]*domain.JobRun, n)
	copy(batch, q.runs)
	clear(q.runs[:n])
	q.runs = q.runs[n:]
	for _, run := range batch {
		q.bytes -= handoffSize(run)
	}
	if len(q.runs) == 0 {
		// Let the array go: a burst must not keep its size.
		q.runs = nil
	}
	if q.room != nil {
		close(q.room)
		q.room = nil
	}
	return batch
}

// settle counts n runs as handed on. The caller holds the lock.
func (q *handoffQueue) settle(n int) {
	q.pending -= n
	if q.pending == 0 && q.idle != nil {
		close(q.idle)
		q.idle = nil
	}
}
