package workers

import (
	"context"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
)

var taskRoutingScope = store.NewSystemScope("worker-routing")

// taskRecordStore writes the rows of worker tasks; store.Queries is the implementation.
type taskRecordStore interface {
	CreateWorkerTask(ctx context.Context, task *domain.WorkerTask) error
	CreateWorkerTasks(ctx context.Context, system store.SystemScope, tasks []*domain.WorkerTask) ([]bool, error)
}

var _ taskRecordStore = (*store.Queries)(nil)

// taskRecorder writes the row of a task right before the task is sent. A claim starts several runs
// together, so most rows share their statement with others.
type taskRecorder struct {
	store taskRecordStore
	group groupCommit[*domain.WorkerTask, bool]
}

func newTaskRecorder(s taskRecordStore) *taskRecorder {
	r := &taskRecorder{store: s}
	// Even a row alone in its batch uses the statement that never waits for a lock: the rows that
	// arrive meanwhile wait for it.
	r.group.do = func(ctx context.Context, tasks []*domain.WorkerTask) ([]bool, error) {
		return s.CreateWorkerTasks(ctx, taskRoutingScope, tasks)
	}
	return r
}

// record writes the row of task. It returns domain.ErrRunCanceled, and writes nothing, for a run
// canceled since its claim.
func (r *taskRecorder) record(ctx context.Context, task *domain.WorkerTask) error {
	created, err := r.group.add(ctx, task)
	if err != nil {
		if ctx.Err() != nil {
			return err
		}
		// The batch failed as a whole, most often because another transaction holds one of its
		// attempts. Each row is then written on its own, and only the one that is locked waits.
		// A row the failed statement did write after all is refused as a duplicate.
		if err := r.store.CreateWorkerTask(ctx, task); err != nil {
			return err
		}
		created = true
	}
	if !created {
		return domain.ErrRunCanceled
	}
	crashpoint.Hit(crashpoint.WorkersAfterTaskRow)
	return nil
}
