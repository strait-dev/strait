package workers

import (
	"context"
	"errors"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
)

// LocalFirst sends runs to the workers connected to this process, and to those of gateways when none of
// this process takes the run. A local call costs no row change and no notification beyond its own
// task row, so it is tried first (specs/gatewayroute covers only the other kind).
type LocalFirst struct {
	registry *ConnectionRegistry
	local    *WorkerDispatcher
	live     *LiveWorkers
	remote   *Sender
}

// NewLocalFirst returns the dispatcher of a process that has streams of its own and is an engine for
// gateways too.
func NewLocalFirst(registry *ConnectionRegistry, local *WorkerDispatcher, live *LiveWorkers, remote *Sender) *LocalFirst {
	return &LocalFirst{registry: registry, local: local, live: live, remote: remote}
}

// SnapshotWorkerQueues returns the queues of SnapshotWorkerQueueAvailability.
func (l *LocalFirst) SnapshotWorkerQueues() []domain.WorkerQueueRef {
	return l.SnapshotWorkerQueueAvailability().Queues
}

// SnapshotWorkerQueueAvailability returns the queues a worker of this process or of a gateway serves.
func (l *LocalFirst) SnapshotWorkerQueueAvailability() domain.WorkerQueueAvailability {
	here, elsewhere := l.registry.SnapshotWorkerQueueAvailability(), l.live.SnapshotWorkerQueueAvailability()
	seen := make(map[domain.WorkerQueueRef]struct{}, len(here.Queues))
	for _, ref := range here.Queues {
		seen[ref] = struct{}{}
	}
	for _, ref := range elsewhere.Queues {
		if _, ok := seen[ref]; !ok {
			here.Queues = append(here.Queues, ref)
		}
	}
	here.SlotsAvailable += elsewhere.SlotsAvailable
	return here
}

// WorkerDispatch sends the run to a worker and waits for its result.
func (l *LocalFirst) WorkerDispatch(ctx context.Context, run *domain.JobRun, job *domain.Job) (*workertask.Result, error) {
	result, err := l.local.WorkerDispatch(ctx, run, job)
	if !errors.Is(err, ErrNoWorkerForQueue) {
		return result, err
	}
	// Nothing was sent, and nothing was written.
	refusedHere := errors.Is(err, ErrNoWorkerForJob)
	result, err = l.remote.WorkerDispatch(ctx, run, job)
	if refusedHere && errors.Is(err, ErrNoWorkerForQueue) {
		return nil, ErrNoWorkerForJob
	}
	return result, err
}

// CompleteWorkerTask closes the task of a result once the run holds it.
func (l *LocalFirst) CompleteWorkerTask(ctx context.Context, result *workertask.Result, status domain.WorkerTaskStatus) error {
	return l.local.CompleteWorkerTask(ctx, result, status)
}
