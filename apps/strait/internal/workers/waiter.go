package workers

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
)

const (
	// taskPollInterval is how often an engine looks at the tasks it waits for when nothing wakes
	// it. It bounds what a lost notification costs.
	taskPollInterval = time.Second
	// taskPollTimeout bounds one look.
	taskPollTimeout = 10 * time.Second
	// claimPatience is how long a gateway whose worker still looks alive may leave a task
	// unclaimed. It polls twice a second, so one that takes this long is stuck or cut off.
	claimPatience = 5 * time.Second
)

// verdict is what an engine does about a task it waits for.
type verdict int

const (
	// keepWaiting: the worker has the task, or its gateway still may take it.
	keepWaiting verdict = iota
	// answered: the worker reported its result.
	answered
	// declined: the gateway did not send the task, so it goes to another worker.
	declined
	// takeBack: no gateway claimed the task and none will. It goes to another worker once the row
	// is withdrawn, which fails if a gateway claims it first.
	takeBack
	// lost: the task was sent and the lease of its worker ended, so nobody will answer it.
	lost
	// closed: another process closed the task without an answer.
	closed
)

// judge decides about one task from its row and its worker's row.
func judge(t store.AwaitedTask) verdict {
	open := t.Status == domain.WorkerTaskStatusAssigned || t.Status == domain.WorkerTaskStatusAccepted
	switch {
	case t.Result != nil:
		return answered
	case t.Declined:
		return declined
	case !open:
		return closed
	case !t.Delivered && (t.LeaseEnded || t.Moved || t.Age > claimPatience):
		return takeBack
	case t.Delivered && t.LeaseEnded:
		return lost
	default:
		return keepWaiting
	}
}

type awaitedTaskStore interface {
	ListAwaitedTasks(ctx context.Context, system store.SystemScope, taskIDs []string, closedOnly bool) ([]store.AwaitedTask, error)
}

// taskWaiter watches the rows of every task this engine waits for, with one query for all of them.
// A wake reads only what was closed. The poll reads every task with the state of its worker, which
// is how an engine learns that a gateway died.
type taskWaiter struct {
	store awaitedTaskStore
	wake  <-chan struct{}
	poll  time.Duration

	mu      sync.Mutex
	waiting map[string]chan store.AwaitedTask
}

func newTaskWaiter(s awaitedTaskStore, wake <-chan struct{}) *taskWaiter {
	return &taskWaiter{store: s, wake: wake, poll: taskPollInterval, waiting: map[string]chan store.AwaitedTask{}}
}

// watch returns a channel that gets the task whenever judge asks for something to be done about
// it. The caller calls stop when it no longer waits.
func (w *taskWaiter) watch(taskID string) (seen <-chan store.AwaitedTask, stop func()) {
	ch := make(chan store.AwaitedTask, 1)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.waiting[taskID] = ch
	return ch, func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		delete(w.waiting, taskID)
	}
}

// run looks at the tasks until ctx ends.
func (w *taskWaiter) run(ctx context.Context) {
	ticker := time.NewTicker(w.poll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.wake:
			w.pass(ctx, true)
		case <-ticker.C:
			w.pass(ctx, false)
		}
	}
}

// pass is one look that outlives its panic: without another, no call of this engine would return.
func (w *taskWaiter) pass(ctx context.Context, closedOnly bool) {
	telemetry.RunRecovered("worker task waiter", func() { w.look(ctx, closedOnly) })
}

func (w *taskWaiter) look(ctx context.Context, closedOnly bool) {
	w.mu.Lock()
	ids := slices.Collect(maps.Keys(w.waiting))
	w.mu.Unlock()
	if len(ids) == 0 {
		return
	}
	lookCtx, cancel := context.WithTimeout(ctx, taskPollTimeout)
	defer cancel()
	tasks, err := w.store.ListAwaitedTasks(lookCtx, taskRoutingScope, ids, closedOnly)
	if err != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "worker routing: tasks could not be read", "tasks", len(ids), fieldError, err)
		}
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, task := range tasks {
		if judge(task) == keepWaiting {
			continue
		}
		// A task its sender has not dealt with yet is seen again at the next poll.
		select {
		case w.waiting[task.ID] <- task:
		default:
		}
	}
}
