package workers

import (
	"slices"

	"strait/internal/domain"
)

// openQueues is what a poll asks the registry: the queues that a worker with a free slot serves, and how
// many slots are free in all. The registry keeps it in step with each worker under its lock, so a poll
// copies a list and does not read the workers.
type openQueues struct {
	// refs are the queues, each once, in no order. A poll copies them, so they are kept as a slice.
	refs []domain.WorkerQueueRef
	// at holds, for each queue of refs, its place there and how many workers with a free slot serve it.
	at    map[domain.WorkerQueueRef]openQueue
	slots int
}

type openQueue struct{ place, workers int }

// moved records that the worker went from before free slots it can be sent work for to after.
func (o *openQueues) moved(w *ConnectedWorker, before, after int) {
	o.slots += after - before
	if (before > 0) == (after > 0) {
		return
	}
	for _, queue := range w.Queues {
		ref := domain.WorkerQueueRef{ProjectID: w.ProjectID, QueueName: queue, EnvironmentID: w.EnvironmentID}
		if after > 0 {
			o.open(ref)
		} else {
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
}

// availability is a copy for a poll. Its queues are nil when no worker has a free slot.
func (o *openQueues) availability() domain.WorkerQueueAvailability {
	if len(o.refs) == 0 {
		return domain.WorkerQueueAvailability{}
	}
	return domain.WorkerQueueAvailability{Queues: slices.Clone(o.refs), SlotsAvailable: o.slots}
}
