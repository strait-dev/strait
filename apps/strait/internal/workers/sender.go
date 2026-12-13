package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/wake"
)

const (
	// maxReroutes is how many more workers one attempt is offered to after the first.
	maxReroutes = 3
	// closeTaskTimeout bounds the statements that close a task whose engine stops waiting.
	closeTaskTimeout = 5 * time.Second
)

// ErrWorkerGone is returned when the worker that had the task will not answer.
var ErrWorkerGone = errors.New("the worker is gone")

// ErrCallNotSent is returned when the call reached no worker: each one it was offered to refused it, or
// the database did not take its task. Nothing was done, so it costs no attempt, and asking again at once
// would most likely end the same way.
var ErrCallNotSent = errors.New("the call reached no worker")

// ErrWorkerLost is ErrWorkerGone for a worker that was sent the task, so the call may have been made.
var ErrWorkerLost = fmt.Errorf("%w with its task", ErrWorkerGone)

// EngineChannel is the channel on which the engine called engineID learns that a task it waits for
// was closed.
func EngineChannel(engineID string) string { return wake.NodeChannel("engine", engineID) }

// GatewayChannel is the channel on which the gateway called gatewayID learns that a task or a
// cancel waits for it.
func GatewayChannel(gatewayID string) string { return wake.NodeChannel("gateway", gatewayID) }

// Call is one attempt of a run that goes to a worker. Its idempotency key travels on the context.
type Call struct {
	Run *domain.JobRun
	Job *domain.Job
}

// senderStore is what a Sender writes and reads; store.Queries is the implementation.
type senderStore interface {
	taskRecordStore
	awaitedTaskStore
	callWithdrawer
	WithdrawWorkerTask(ctx context.Context, scope store.ProjectScope, taskID string) (bool, error)
	CloseLostWorkerTask(ctx context.Context, scope store.ProjectScope, taskID string) (bool, error)
	CancelWorkerTask(ctx context.Context, scope store.ProjectScope, taskID string) (store.CanceledTask, error)
	UpdateWorkerTaskStatus(ctx context.Context, taskID string, status domain.WorkerTaskStatus) error
}

var _ senderStore = (*store.Queries)(nil)

// Sender sends runs to workers whose streams end in other processes. It writes a task row
// addressed to the gateway that holds the stream, wakes that gateway, and waits for the answer in
// the row. It holds no transaction and no connection while it waits. specs/gatewayroute is its
// model.
type Sender struct {
	engineID string
	store    senderStore
	selector Selector
	recorder *taskRecorder
	waiter   *taskWaiter
	// notify tells another process that a row waits for it. It is a hint.
	notify func(channel string)
}

// NewSender returns the sender of the engine called engineID. woken gets a token whenever
// EngineChannel(engineID) is notified, and notify sends a notification. Run has to be running for
// any call to return.
func NewSender(s senderStore, selector Selector, engineID string, woken <-chan struct{}, notify func(channel string)) *Sender {
	return &Sender{
		engineID: engineID, store: s, selector: selector,
		recorder: newTaskRecorder(s), waiter: newTaskWaiter(s, woken), notify: notify,
	}
}

// Run watches the tasks the sender waits for until ctx ends.
func (s *Sender) Run(ctx context.Context) { s.waiter.run(ctx) }

// WorkerDispatch sends a run to a worker of any gateway and waits for its result.
func (s *Sender) WorkerDispatch(ctx context.Context, run *domain.JobRun, job *domain.Job) (*workertask.Result, error) {
	started := time.Now()
	trace := newDispatchTrace(run, job)
	result, err := s.Send(ctx, s.selector, Call{Run: run, Job: job})
	if err == nil {
		trace.TaskID = result.AssignmentID
		recordGRPCDispatchE2E(ctx, started)
	}
	//nolint:contextcheck // the trace is logged even when the dispatch context is canceled
	trace.finish(err)
	return result, err
}

// CompleteWorkerTask closes the task of a result once the run holds it.
func (s *Sender) CompleteWorkerTask(ctx context.Context, result *workertask.Result, status domain.WorkerTaskStatus) error {
	if result == nil || result.AssignmentID == "" {
		return nil
	}
	if !isTerminalWorkerTaskCompletionStatus(status) {
		return fmt.Errorf("worker dispatch: unsupported terminal worker task status %q", status)
	}
	return s.store.UpdateWorkerTaskStatus(ctx, result.AssignmentID, status)
}

// Send gives the call to a worker the selector picks and returns what it answered.
//
// A task that reached no worker is offered to another one, at most maxReroutes times, inside the
// same attempt. A task that was sent never is: the worker may have done the work, so whether it is
// done again is for the job's retry policy to say.
//
// It returns ErrNoWorkerForQueue when there is no worker to offer the call to, and ErrCallNotSent when
// the call was refused by those it was offered to or the database failed before it was sent. Neither
// costs an attempt. It returns ErrWorkerLost when the attempt is over, because a worker was sent the
// task, and the error of ctx when the caller stopped waiting and the worker had not answered by then.
func (s *Sender) Send(ctx context.Context, selector Selector, call Call) (*workertask.Result, error) {
	run, job := call.Run, call.Job
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return nil, fmt.Errorf("worker dispatch: %w", err)
	}
	key, err := assignmentIdempotencyKey(ctx, run)
	if err != nil {
		return nil, err
	}
	what := callOf(run, job, key, time.Now())
	route := Route{ProjectID: run.ProjectID, EnvironmentID: job.EnvironmentID, Queue: job.Queue, JobSlug: job.Slug}
	refused := map[string]bool{}
	for try := 0; ; try++ {
		if try > maxReroutes {
			withdrawCall(ctx, s.store, run)
			return nil, fmt.Errorf("worker dispatch: %d workers did not take the task: %w", try, ErrCallNotSent)
		}
		choice, err := selector.Select(ctx, route, refused)
		if err != nil {
			return nil, s.notOffered(ctx, run, try, err)
		}
		task := &domain.WorkerTask{
			ID:        uuid.Must(uuid.NewV7()).String(),
			WorkerID:  choice.WorkerID,
			RunID:     run.ID,
			ProjectID: run.ProjectID,
			Attempt:   max(run.Attempt, 1),
			Status:    domain.WorkerTaskStatusAssigned,
			GatewayID: choice.GatewayID,
			EngineID:  s.engineID,
			Call:      &what,
		}
		result, next, err := s.sendTask(ctx, scope, run, task)
		choice.Release()
		switch next {
		case sendEnded:
			return result, err
		case sendAnotherWorker:
			refused[choice.WorkerID] = true
		case sendSameWorker:
		}
		selector.Forget()
	}
}

// notOffered ends a call that found no worker to offer it to, after others had refused it refusals times.
func (s *Sender) notOffered(ctx context.Context, run *domain.JobRun, refusals int, err error) error {
	if refusals > 0 {
		withdrawCall(ctx, s.store, run)
	}
	if ctx.Err() != nil || (refusals == 0 && errors.Is(err, ErrNoWorkerForQueue)) {
		return err
	}
	return fmt.Errorf("worker dispatch: %w: %w", ErrCallNotSent, err)
}

// nextSend is what follows one task.
type nextSend int

const (
	// sendEnded: the call has its result or its error.
	sendEnded nextSend = iota
	// sendAnotherWorker: the task reached no worker, and this one is not to be asked again.
	sendAnotherWorker
	// sendSameWorker: the task reached no worker because it moved to another gateway.
	sendSameWorker
)

// sendTask writes one task, tells its gateway and waits until the task is over.
func (s *Sender) sendTask(ctx context.Context, scope store.ProjectScope, run *domain.JobRun, task *domain.WorkerTask) (*workertask.Result, nextSend, error) {
	// Before the row exists, because a poll of its gateway may have it answered at once.
	seen, stop := s.waiter.watch(task.ID)
	defer stop()
	if err := s.recorder.record(ctx, task); err != nil {
		err = fmt.Errorf("worker dispatch: record task: %w", err)
		if errors.Is(err, domain.ErrRunCanceled) {
			return nil, sendEnded, err
		}
		// The row may have been written before the statement failed, and claimed since.
		stopped := s.stopTask(ctx, scope, run, task.ID)
		switch {
		case stopped.answer != nil:
			return stopped.answer, sendEnded, nil
		case !stopped.maybeSent && ctx.Err() == nil:
			err = fmt.Errorf("%w: %w", ErrCallNotSent, err)
		}
		return nil, sendEnded, err
	}
	s.notify(GatewayChannel(task.GatewayID))

	for {
		select {
		case <-ctx.Done():
			if answer := s.stopTask(ctx, scope, run, task.ID).answer; answer != nil {
				return answer, sendEnded, nil
			}
			return nil, sendEnded, ctx.Err()
		case awaited := <-seen:
			result, next, over, err := s.settle(ctx, scope, task.ID, awaited)
			if over {
				return result, next, err
			}
		}
	}
}

// settle does what judge asks for. It reports over once the task needs no more waiting. A statement
// that fails, or that finds the row changed, leaves the task for the next look.
func (s *Sender) settle(ctx context.Context, scope store.ProjectScope, taskID string, t store.AwaitedTask) (result *workertask.Result, next nextSend, over bool, err error) {
	switch judge(t) {
	case answered:
		return storedTaskResult(taskID, t.Result), sendEnded, true, nil
	case declined:
		return nil, sendAfterRefusal(t), true, nil
	case takeBack:
		if s.closed(ctx, scope, taskID, s.store.WithdrawWorkerTask) {
			return nil, sendAfterRefusal(t), true, nil
		}
	case lost:
		if s.closed(ctx, scope, taskID, s.store.CloseLostWorkerTask) {
			return nil, sendEnded, true, fmt.Errorf("worker dispatch: its lease ended before it answered: %w", ErrWorkerLost)
		}
	case closed:
		return nil, sendEnded, true, fmt.Errorf("worker dispatch: the task was closed before it was answered: %w", ErrWorkerLost)
	case keepWaiting:
	}
	return nil, sendEnded, false, nil
}

// sendAfterRefusal is where a task goes that its worker never got: to the same worker when that one only
// moved to another gateway, else to another worker.
func sendAfterRefusal(t store.AwaitedTask) nextSend {
	if t.Moved && !t.LeaseEnded {
		return sendSameWorker
	}
	return sendAnotherWorker
}

func (s *Sender) closed(ctx context.Context, scope store.ProjectScope, taskID string, closeTask func(context.Context, store.ProjectScope, string) (bool, error)) bool {
	done, err := closeTask(ctx, scope, taskID)
	if err != nil && ctx.Err() == nil {
		slog.WarnContext(ctx, "worker dispatch: task could not be closed, trying again", "task_id", taskID, fieldError, err)
	}
	return err == nil && done
}

// stoppedTask is what stopTask found.
type stoppedTask struct {
	// answer is not nil when the worker answered before the task could be closed.
	answer *workertask.Result
	// maybeSent is true when a worker may have got the call, which it may have while the database
	// cannot say.
	maybeSent bool
}

// stopTask closes a task nobody waits for any more and has the worker told, if it got the task. An
// answer that comes later is refused. One that came first is returned: the work is done, and dropping
// its answer would have it done again.
func (s *Sender) stopTask(ctx context.Context, scope store.ProjectScope, run *domain.JobRun, taskID string) stoppedTask {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTaskTimeout)
	defer cancel()
	var canceled store.CanceledTask
	var answer *workertask.Result
	if err := retryResultWrite(ctx, time.Now().Add(closeTaskTimeout), func(ctx context.Context) (err error) {
		canceled, err = s.store.CancelWorkerTask(ctx, scope, taskID)
		if err == nil && !canceled.Closed && canceled.Delivered {
			answer, err = s.storedAnswer(ctx, taskID)
		}
		return err
	}); err != nil {
		slog.WarnContext(ctx, "worker dispatch: canceled task could not be closed", "task_id", taskID, "run_id", run.ID, fieldError, err)
		return stoppedTask{maybeSent: true}
	}
	if canceled.GatewayID != "" {
		s.notify(GatewayChannel(canceled.GatewayID))
	}
	if !canceled.Delivered {
		withdrawCall(ctx, s.store, run)
	}
	return stoppedTask{answer: answer, maybeSent: canceled.Delivered}
}

// storedAnswer reads the answer of a closed task, and nil when it was closed without one.
func (s *Sender) storedAnswer(ctx context.Context, taskID string) (*workertask.Result, error) {
	tasks, err := s.store.ListAwaitedTasks(ctx, taskRoutingScope, []string{taskID}, true)
	if err != nil || len(tasks) == 0 || tasks[0].Result == nil {
		return nil, err
	}
	return storedTaskResult(taskID, tasks[0].Result), nil
}

// storedTaskResult is taskResult for an answer another process stored.
func storedTaskResult(taskID string, r *domain.WorkerTaskResult) *workertask.Result {
	return &workertask.Result{AssignmentID: taskID, Status: r.Status, Error: r.Error, Output: r.Output}
}
