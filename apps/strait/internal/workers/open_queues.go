package workers

import (
	"maps"
	"slices"

	"strait/internal/domain"
)

// openQueues is what a poll asks the registry: the queues that a worker with a free slot serves, and how
// many slots are free for each and in all. The registry keeps it in step with each worker under its lock, so a poll
// copies a list and a map and does not read the workers.
type openQueues struct {
	// refs are the queues, each once, in no order. A poll copies them, so they are kept as a slice.
	refs []domain.WorkerQueueRef
	// at holds, for each queue of refs, its place there and how many workers with a free slot serve it.
	at map[domain.WorkerQueueRef]openQueue
	// free is the free slots of the workers that serve each queue of refs. A worker counts in full for each.
	free  map[domain.WorkerQueueRef]int
	slots int
}

func newOpenQueues() openQueues {
	return openQueues{at: make(map[domain.WorkerQueueRef]openQueue), free: make(map[domain.WorkerQueueRef]int)}
}

type openQueue struct{ place, workers int }

// moved records that the worker went from before free slots it can be sent work for to after.
func (o *openQueues) moved(w *ConnectedWorker, before, after int) {
	if before == after {
		return
	}
	o.slots += after - before
	for _, queue := range w.Queues {
		ref := domain.WorkerQueueRef{ProjectID: w.ProjectID, QueueName: queue, EnvironmentID: w.EnvironmentID}
		o.free[ref] += after - before
		switch {
		case before == 0:
			o.open(ref)
		case after == 0:
			o.close(ref)
		}
	}
}

func (o *openQueues) open(ref domain.WorkerQueueRef) {
	queue, known := o.at[ref]
	if !known {
		queue.place = len(o.refs)
		o.refs = append(o.refs, ref)
	}
	queue.workers++
	o.at[ref] = queue
}

func (o *openQueues) close(ref domain.WorkerQueueRef) {
	queue, known := o.at[ref]
	if !known {
		return
	}
	if queue.workers > 1 {
		queue.workers--
		o.at[ref] = queue
		return
	}
	// The last queue takes the free place.
	last := len(o.refs) - 1
	if moved := o.refs[last]; moved != ref {
		o.refs[queue.place] = moved
		o.at[moved] = openQueue{place: queue.place, workers: o.at[moved].workers}
	}
	o.refs[last] = domain.WorkerQueueRef{}
	o.refs = o.refs[:last]
	delete(o.at, ref)
	delete(o.free, ref)
}

// availability is a copy for a poll. Its queues are nil when no worker has a free slot.
func (o *openQueues) availability() domain.WorkerQueueAvailability {
	if len(o.refs) == 0 {
		return domain.WorkerQueueAvailability{}
	}
	return domain.WorkerQueueAvailability{Queues: slices.Clone(o.refs), SlotsAvailable: o.slots, Free: maps.Clone(o.free)}
}
