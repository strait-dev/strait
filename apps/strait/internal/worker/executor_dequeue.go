package worker

import (
	"context"
	"slices"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/queue"
)

// workerQueueDequeuer claims worker-mode runs for specific queues.
type workerQueueDequeuer interface {
	DequeueForWorkerSlots(ctx context.Context, n int, slots domain.WorkerQueueAvailability) ([]domain.JobRun, error)
}

// QueueSnapshotter returns the environment-qualified queues whose workers this
// executor can send runs to: those connected to this process or to any gateway
// (workers.LocalFirst), or those of every gateway (workers.LiveWorkers).
type QueueSnapshotter interface {
	SnapshotWorkerQueueAvailability() domain.WorkerQueueAvailability
}

// dequeueRuns fetches up to capacity runs from the queue in two passes: the
// HTTP-eligible runs first, then the worker-eligible ones. In fair-share mode
// the HTTP pass round-robins across the partitions and both passes claim only
// their projects' runs. A pass that got all it asked for has probably left runs behind.
// capacity is the room for HTTP runs, and for both together unless the runs of workers have slots of their
// own in the pool.
func (e *Executor) dequeueRuns(ctx context.Context, capacity int) ([]domain.JobRun, claimMore, error) {
	// Pass 1: HTTP-eligible runs (any replica can dispatch these).
	claimed := newClaimedRunBatch(capacity)
	if !claimed.full() {
		runs, err := e.dequeueHTTPRuns(ctx, claimed.remaining())
		if err != nil {
			return nil, claimMore{}, err
		}
		claimed.append(runs)
	}
	// Pass 2: Worker-eligible runs, for the workers this replica can reach and what
	// capacity is left.
	more := claimMore{backlog: claimed.full(), refill: claimed.full()}
	if own := e.pool.hasWorkerCalls(); own || !claimed.full() {
		more = more.or(e.appendWorkerRuns(ctx, &claimed, own))
	}
	if unseen, ok := e.queue.(unseenEventReporter); ok && unseen.TakeUnseen() {
		more = claimMore{backlog: true, refill: true}
	}
	return claimed.runs, more, nil
}

// unseenEventReporter is a queue whose claim can end, with runs in hand, before it looked at the events
// that were there when it began. No other wake comes for those.
type unseenEventReporter interface {
	TakeUnseen() bool
}

func (e *Executor) dequeueHTTPRuns(ctx context.Context, n int) ([]domain.JobRun, error) {
	if len(e.partitionCycle) > 0 {
		return e.dequeueAcrossPartitions(ctx, n)
	}
	return e.queue.DequeueN(ctx, n)
}

// partitionWorkerQueues drops the queues of projects outside this executor's
// partitions.
func (e *Executor) partitionWorkerQueues(queues []domain.WorkerQueueRef) []domain.WorkerQueueRef {
	if len(e.partitionCycle) == 0 {
		return queues
	}
	return lo.Filter(queues, func(ref domain.WorkerQueueRef, _ int) bool {
		return slices.Contains(e.partitionCycle, ref.ProjectID)
	})
}

// appendWorkerRuns dequeues worker-mode runs and appends them to runs when
// connected workers are available and there is room for it: in the pool's slots for the calls of workers when own is
// set, and otherwise in what claimed has left.
func (e *Executor) appendWorkerRuns(ctx context.Context, claimed *claimedRunBatch, own bool) claimMore {
	if e.queueSnapshotter == nil {
		return claimMore{}
	}
	slots, short := e.slots.open(e.queueSnapshotter.SnapshotWorkerQueueAvailability)
	slots.Queues = e.partitionWorkerQueues(slots.Queues)
	open := slots.SlotsAvailable
	workerLimit, beyond := e.workerRoom(open, claimed.remaining(), own)
	wq, ok := e.queue.(workerQueueDequeuer)
	if !ok || len(slots.Queues) == 0 || workerLimit <= 0 {
		return claimMore{backlog: short || (own && open > 0)}
	}
	workerRuns, wErr := wq.DequeueForWorkerSlots(ctx, workerLimit, slots)
	// A scan that fails on a later route still returns what it claimed before it.
	claimed.append(workerRuns)
	if wErr != nil {
		// Log but don't block the HTTP pass result.
		e.logger.Warn("worker dequeue failed", "claimed", len(workerRuns), "error", wErr)
	}
	e.observeWorkerCalls(len(workerRuns), open)
	more := claimMore{backlog: short || filledAQueue(&slots, workerRuns)}
	if len(workerRuns) >= workerLimit {
		// Slots of the workers that are all taken open again only when a run ends.
		more = claimMore{backlog: true, refill: beyond > 0}
		if own {
			more.refill, more.workers = false, beyond
		}
	}
	return more
}

// observeWorkerCalls tells the limit what is going after a claim for the open slots of the workers.
func (e *Executor) observeWorkerCalls(claimed, open int) {
	if e.concurrencyLimit == nil || !e.pool.hasWorkerCalls() {
		return
	}
	active, _ := e.pool.workerSlots()
	e.concurrencyLimit.ObserveWorkers(active+claimed, active+open)
}

// workerRoom is how many runs one claim may take for the open slots of the workers, and how many more they have room for.
// The slots they have bound it, and the limit of the executor takes part only under database pressure.
// Without slots of their own in the pool, they have the shared room.
func (e *Executor) workerRoom(open, shared int, own bool) (room, beyond int) {
	if !own {
		room = max(min(open, shared), 0)
		return room, open - room
	}
	active, idle := e.pool.workerSlots()
	room = min(open, idle)
	if e.concurrencyLimit != nil {
		room = min(room, e.concurrencyLimit.WorkerShare(active+open)-active)
		e.concurrencyLimit.ObserveWorkers(active, active+open)
	}
	room = max(room, 0)
	if batch := e.maxDequeueBatchSize; batch > 0 && room > batch {
		return batch, room - batch
	}
	return room, 0
}

// filledAQueue reports whether the claim, which counted its runs in slots, took all the room of a queue.
func filledAQueue(slots *domain.WorkerQueueAvailability, runs []domain.JobRun) bool {
	if slots.Free == nil {
		return false
	}
	return slices.ContainsFunc(runs, func(run domain.JobRun) bool {
		return run.WorkerRoute != domain.WorkerQueueRef{} && slots.Room(run.WorkerRoute) == 0
	})
}

func (e *Executor) dequeueAcrossPartitions(ctx context.Context, capacity int) ([]domain.JobRun, error) {
	claimed := newClaimedRunBatch(capacity)
	if capacity <= 0 || len(e.partitionCycle) == 0 {
		return claimed.runs, nil
	}

	iterations := len(e.partitionCycle)
	qm, _ := queue.Metrics()
	for i := 0; i < iterations && !claimed.full(); i++ {
		partition := e.partitionCycle[e.nextPartition%len(e.partitionCycle)]
		e.nextPartition = (e.nextPartition + 1) % len(e.partitionCycle)

		partStart := time.Now()
		runs, err := e.queue.DequeueNByProject(ctx, claimed.remaining(), partition)
		if qm != nil {
			// Avoid attaching partition/project_id as a label here;
			// in fair-share mode that would explode Prometheus cardinality.
			qm.PartitionDequeueLag.Record(ctx, time.Since(partStart).Seconds())
		}
		if err != nil {
			if len(claimed.runs) == 0 {
				return nil, err
			}
			// Earlier partitions' runs are claimed already, so this poll still runs them.
			e.logger.Warn("partition dequeue failed after a partial claim",
				"claimed", len(claimed.runs), "error", err)
			break
		}
		if len(runs) == 0 {
			continue
		}

		claimed.append(runs)
	}

	return claimed.runs, nil
}

type claimedRunBatch struct {
	runs     []domain.JobRun
	capacity int
}

// newClaimedRunBatch starts empty. A domain.JobRun is several hundred bytes, so
// sizing the slice by capacity would allocate tens of kilobytes on every poll,
// including the idle ones that claim nothing. The slice grows with what the
// queue returns instead.
func newClaimedRunBatch(capacity int) claimedRunBatch {
	if capacity < 0 {
		capacity = 0
	}
	return claimedRunBatch{capacity: capacity}
}

func (b *claimedRunBatch) append(runs []domain.JobRun) {
	b.runs = append(b.runs, runs...)
}

func (b *claimedRunBatch) full() bool {
	return b.remaining() <= 0
}

func (b *claimedRunBatch) remaining() int {
	return max(b.capacity-len(b.runs), 0)
}
