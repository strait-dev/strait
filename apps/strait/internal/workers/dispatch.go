package workers

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/store"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// WorkerDispatcher picks a connected worker, sends a TaskAssignment over the
// gRPC stream, and awaits the TaskResult via a per-run result channel.
// It is called from the executor dispatch path when job.ExecutionMode == "worker".
//
// On no available worker for the run's queue, WorkerDispatch returns
// ErrNoWorkerForQueue so the caller can leave the run queued for the next tick.
type WorkerDispatcher struct {
	registry        *ConnectionRegistry
	queries         workerDispatchQueries
	jwtSigningKey   string
	resultChannels  *ResultChannelRegistry
	secretDecryptor SecretDecryptor
	// cancelEnqueueTimeout bounds how long a cancel waits for room in a full
	// worker send queue before the stream is closed. Zero uses the default.
	cancelEnqueueTimeout time.Duration
	// lostStreamGrace is how long a sent assignment stays open after its stream
	// was lost. Zero uses the default.
	lostStreamGrace time.Duration
	// readyRunQueue re-announces a run this dispatcher requeues. Optional.
	readyRunQueue ReadyRunEnqueuer
	// recorder writes the task rows of runs dispatched together in one statement. Without one,
	// each row has its own.
	recorder *taskRecorder
}

// defaultCancelEnqueueTimeout is how long a cancel waits for room in a full
// worker send queue before the worker's stream is closed.
const defaultCancelEnqueueTimeout = 5 * time.Second

// defaultLostStreamGrace is how long a worker whose result could not be stored
// has to reconnect and report it again before its assignments go back to the
// queue.
const defaultLostStreamGrace = 30 * time.Second

type SecretDecryptor interface {
	Decrypt(ciphertext []byte) ([]byte, error)
}

type workerDispatchQueries interface {
	callSecrets
	CreateWorkerTask(ctx context.Context, task *domain.WorkerTask) error
	WithdrawCall(ctx context.Context, scope store.ProjectScope, runID string, claim int64, via store.CallVia) error
	WithdrawUnsentTask(ctx context.Context, scope store.ProjectScope, taskID string) (bool, error)
	UpdateWorkerTaskStatus(ctx context.Context, taskID string, status domain.WorkerTaskStatus) error
	CloseUnansweredWorkerTask(ctx context.Context, scope store.ProjectScope, taskID string) error
}

// ResultChannelRegistry manages per-run result channels shared between the
// stream recv loop (which writes) and WorkerDispatch (which reads).
//
// Each registered channel is bound to the project ID of the run that owns it.
// Send rejects deliveries from any other project, preventing a worker
// authenticated to project A from completing a run owned by project B with
// forged status / output_json (cross-tenant integrity attack).
type ResultChannelRegistry struct {
	mu       sync.Mutex
	channels map[string]resultChannelEntry
	// byWorker indexes the waiting runs by project and worker, so a disconnect
	// does not scan every run in flight.
	byWorker map[string]map[string]struct{}
	// runLocks holds the lock of each run that has a holder or a waiter. A result is
	// written to the database under it, so no two runs share one.
	runLocks map[string]*resultRunLock
}

// resultRunLock is the lock of one run. users counts its holder and its waiters.
type resultRunLock struct {
	sync.Mutex

	users int
}

type resultChannelEntry struct {
	ch           chan *taskAnswer
	projectID    string
	workerID     string
	assignmentID string
	attempt      int
}

var ErrResultChannelAlreadyRegistered = errors.New("result channel already registered")

// ErrWorkerTaskRequeued is returned by WorkerDispatch when the worker's stream
// ended and the disconnect cleanup already requeued the run. The run needs no
// further transition from the caller.
var ErrWorkerTaskRequeued = errors.New("worker disconnected and its task was requeued")

// NewResultChannelRegistry creates an empty registry.
func NewResultChannelRegistry() *ResultChannelRegistry {
	return &ResultChannelRegistry{
		channels: make(map[string]resultChannelEntry),
		runLocks: make(map[string]*resultRunLock),
		byWorker: make(map[string]map[string]struct{}),
	}
}

// NewWorkerDispatcher creates a WorkerDispatcher. The resultChannels registry
// must be shared with the workerService so TaskResult messages received on the
// stream are routed to the waiting WorkerDispatch call.
func NewWorkerDispatcher(
	registry *ConnectionRegistry,
	queries *store.Queries,
	jwtSigningKey string,
	resultChannels *ResultChannelRegistry,
) *WorkerDispatcher {
	return &WorkerDispatcher{
		registry:       registry,
		queries:        queries,
		jwtSigningKey:  jwtSigningKey,
		resultChannels: resultChannels,
		recorder:       newTaskRecorder(queries),
	}
}

func (d *WorkerDispatcher) WithSecretDecryptor(dec SecretDecryptor) *WorkerDispatcher {
	d.secretDecryptor = dec
	return d
}

// DeregisterAssignment removes the channel for runID only when it still belongs
// to the given assignment. A dispatcher whose wait was aborted by a disconnect
// must not remove the channel of the dispatch that replaced it.
func (r *ResultChannelRegistry) DeregisterAssignment(runID, assignmentID string) {
	defer r.lockRun(runID)()

	r.mu.Lock()
	defer r.mu.Unlock()
	if entry, ok := r.channels[runID]; ok && entry.assignmentID == assignmentID {
		r.removeLocked(runID)
	}
}

// AbortWorker closes and removes the result channel of every run waiting on
// the given worker, so each waiting dispatcher returns at once and the run can
// be dispatched again. A result already buffered in a channel is still
// delivered before the close is seen. It returns the aborted run IDs.
func (r *ResultChannelRegistry) AbortWorker(projectID, workerID string) []string {
	r.mu.Lock()
	waiting := r.byWorker[workerRegistryKey(projectID, workerID)]
	runIDs := make([]string, 0, len(waiting))
	for runID := range waiting {
		runIDs = append(runIDs, runID)
	}
	r.mu.Unlock()

	for _, runID := range runIDs {
		unlock := r.lockRun(runID)
		r.mu.Lock()
		if entry, ok := r.channels[runID]; ok && entry.workerID == workerID && entry.projectID == projectID {
			r.removeLocked(runID)
			close(entry.ch)
		}
		r.mu.Unlock()
		unlock()
	}
	return runIDs
}

// SendAfterHandoff delivers an answer to the dispatch waiting for the run, ONLY
// if the sender's project, worker, assignment and attempt are the ones the channel
// was registered with. It reserves delivery, runs the caller's durable handoff,
// then publishes the answer before disconnect cleanup can observe the task as
// requeueable. It reports false on a missing channel, a mismatch, an already
// buffered result, or a handoff that stored nothing.
func (r *ResultChannelRegistry) SendAfterHandoff(
	runID, projectID, workerID string,
	answer *taskAnswer,
	handoff func() (bool, error),
) (bool, error) {
	defer r.lockRun(runID)()

	r.mu.Lock()
	entry, ok := r.channels[runID]
	r.mu.Unlock()
	if !ok || !entry.matches(projectID, workerID, answer) {
		return false, nil
	}
	if len(entry.ch) == cap(entry.ch) {
		return false, nil
	}

	handedOff, err := handoff()
	if err != nil || !handedOff {
		return false, err
	}

	select {
	case entry.ch <- answer:
		return true, nil
	default:
		return false, nil
	}
}

// SendResult is SendAfterHandoff for the result a worker sent, judged as its stream does.
func (r *ResultChannelRegistry) SendResult(
	projectID, workerID string,
	result *workerv1.TaskResult,
	handoff func() (bool, error),
) (bool, error) {
	answer, _ := judgeReport(workerID, reportOfResult(result)) // An answer that is refused carries the refusal.
	return r.SendAfterHandoff(result.GetRunId(), projectID, workerID, &answer, handoff)
}

// tryRegister creates a result channel unless the run already has an active
// waiter. Duplicate registration is rejected so concurrent dispatch attempts
// for the same run cannot overwrite the original channel and orphan its
// dispatcher.
func (r *ResultChannelRegistry) tryRegister(runID, projectID, workerID, assignmentID string, attempt int) (chan *taskAnswer, bool) {
	ch := make(chan *taskAnswer, 1)
	defer r.lockRun(runID)()

	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.channels[runID]; exists {
		return nil, false
	}
	r.channels[runID] = resultChannelEntry{
		ch:           ch,
		projectID:    projectID,
		workerID:     workerID,
		assignmentID: assignmentID,
		attempt:      attempt,
	}
	key := workerRegistryKey(projectID, workerID)
	if r.byWorker[key] == nil {
		r.byWorker[key] = make(map[string]struct{})
	}
	r.byWorker[key][runID] = struct{}{}
	return ch, true
}

// removeLocked drops the run's channel and its index entry. Caller holds r.mu.
func (r *ResultChannelRegistry) removeLocked(runID string) {
	entry, ok := r.channels[runID]
	if !ok {
		return
	}
	delete(r.channels, runID)
	key := workerRegistryKey(entry.projectID, entry.workerID)
	delete(r.byWorker[key], runID)
	if len(r.byWorker[key]) == 0 {
		delete(r.byWorker, key)
	}
}

// lockRun takes the lock of a run and returns what releases it.
func (r *ResultChannelRegistry) lockRun(runID string) (unlock func()) {
	r.mu.Lock()
	lock := r.runLocks[runID]
	if lock == nil {
		lock = &resultRunLock{}
		r.runLocks[runID] = lock
	}
	lock.users++
	r.mu.Unlock()

	lock.Lock()
	return func() {
		lock.Unlock()
		r.mu.Lock()
		defer r.mu.Unlock()
		lock.users--
		if lock.users == 0 {
			delete(r.runLocks, runID)
		}
	}
}

func (e resultChannelEntry) matches(projectID, workerID string, answer *taskAnswer) bool {
	if answer == nil {
		return false
	}
	return e.projectID == projectID &&
		e.workerID == workerID &&
		e.assignmentID != "" &&
		answer.taskID == e.assignmentID &&
		e.attempt > 0 &&
		answer.attempt == e.attempt
}

const (
	invalidWorkerOutputError    = "worker returned invalid output_json"
	unstorableWorkerResultError = "worker returned a result that cannot be stored, such as one with a NUL character"
)

// WorkerDispatch assigns a run to the least-loaded active worker for the
// run's queue and project. It:
//  1. Takes a slot on the least-loaded worker.
//  2. Inserts a worker_tasks row.
//  3. Sends TaskAssignment over the worker's send channel.
//  4. Waits for TaskResult via the per-run buffered result channel.
//  5. On ctx.Done(), sends CancelTask and returns ctx.Err().
//
// Callers are responsible for marking the run terminal and recording cost
// after WorkerDispatch returns.
func (d *WorkerDispatcher) WorkerDispatch(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
) (*workertask.Result, error) {
	return d.dispatch(ctx, run, job, jobRoute(run, job), nil)
}

// CompleteWorkerTask closes the assignment of a result once the run holds it.
func (d *WorkerDispatcher) CompleteWorkerTask(ctx context.Context, result *workertask.Result, status domain.WorkerTaskStatus) error {
	if d.queries == nil {
		return nil
	}
	return completeWorkerTask(ctx, d.queries, result, status)
}

// dispatch is WorkerDispatch for a call of route: a job, or the workflow of workflow, which the task then
// carries. A workflow call takes the same reservation, task row, wait and cancel as a job's.
//
//nolint:gocognit,gocyclo,maintidx,cyclop // Reservation, assignment and finalization of a run are one durability path.
func (d *WorkerDispatcher) dispatch(
	ctx context.Context,
	run *domain.JobRun,
	job *domain.Job,
	route Route,
	workflow *domain.WorkerWorkflowCall,
) (out *workertask.Result, err error) {
	started := time.Now()
	trace := newDispatchTrace(run, job)
	defer func() {
		if err == nil {
			recordGRPCDispatchE2E(ctx, started)
		}
		//nolint:contextcheck // the trace is logged even when the dispatch context is canceled.
		trace.finish(err)
	}()

	key, err := assignmentIdempotencyKey(ctx, run)
	if err != nil {
		return nil, err
	}

	// Atomic pick + slot reservation under the registry write lock. Without
	// this, N concurrent dispatchers can all see SlotsAvailable=1 on the
	// same worker, all decrement, and oversubscribe a single-slot worker.
	reserved, err := d.registry.reserveRoute(route)
	workerID, sendCh, handoff := reserved.workerID, reserved.sendCh, reserved.handoff
	trace.WorkerID = workerID
	if err != nil {
		trace.Decision = "no_worker"
		return nil, err
	}
	trace.Decision = "worker_reserved"
	workertask.SlotTaken(ctx)
	if sendCh == nil {
		// Defensive: a worker entry without a send channel should never be
		// pickable, but if one slipped through, release the reservation.
		d.registry.IncrementProjectSlots(run.ProjectID, workerID)
		trace.Result = "nil_send_channel"
		return nil, ErrNoWorkerForQueue
	}

	// The row says which claim of the run the worker answers, for whoever applies a late answer.
	call := withWorkflow(callOf(ctx, run, job, key, time.Now()), workflow)
	// Insert worker_tasks record so the reaper can pick it up if the
	// worker disconnects without reporting a result.
	attempt := run.Attempt
	if attempt <= 0 {
		attempt = 1
	}
	task := &domain.WorkerTask{
		ID:        domain.NewIDString(),
		WorkerID:  workerID,
		RunID:     run.ID,
		ProjectID: run.ProjectID,
		Attempt:   attempt,
		Status:    domain.WorkerTaskStatusAssigned,
		// The stream ends in this process, so the row is written claimed and no gateway looks at it.
		Delivered: true,
		Call:      &call,
	}
	if err := d.recordTask(ctx, task); err != nil {
		d.registry.giveBack(run.ProjectID, reserved, task.ID, false)
		trace.TaskID = task.ID
		trace.Result = "task_record_failed"
		err = fmt.Errorf("worker dispatch: record task: %w", err)
		if errors.Is(err, domain.ErrRunCanceled) {
			return nil, err
		}
		// The row may have been written before the statement failed. The run keeps its attempt, so a row
		// that stays open would count for the next claim of it.
		d.closeUnansweredTask(ctx, run, task.ID)
		d.withdrawCall(ctx, run)
		if ctx.Err() == nil {
			err = fmt.Errorf("%w: %w", ErrCallNotSent, err)
		}
		return nil, err
	}
	trace.TaskID = task.ID

	// Register the result channel before sending the assignment so we can
	// never miss a TaskResult that arrives before we start waiting. The
	// channel is bound to run.ProjectID so any TaskResult arriving from a
	// worker authenticated to a different project is dropped on the floor.
	resultCh, registered := d.resultChannels.tryRegister(run.ID, run.ProjectID, workerID, task.ID, task.Attempt)
	if !registered {
		d.closeUnansweredTask(ctx, run, task.ID)
		d.registry.giveBack(run.ProjectID, reserved, task.ID, false)
		trace.Result = "result_channel_duplicate"
		return nil, ErrResultChannelAlreadyRegistered
	}
	defer d.resultChannels.DeregisterAssignment(run.ID, task.ID)
	// From here until the dispatch ends, the stream's log lines for the run need
	// no ownership query.
	reserved.runs.add(run.ID, task.ID)
	defer reserved.runs.remove(run.ID, task.ID)

	// Build and send the TaskAssignment.
	assignment, err := d.buildAssignment(run, job, task)
	if err == nil && workflow != nil {
		assignment, err = signCall(ctx, d.queries, assignment, reserved.signing, time.Now())
	}
	if errors.Is(err, errAssignmentTooLarge) {
		d.withdrawCall(ctx, run)
		d.registry.giveBack(run.ProjectID, reserved, task.ID, false)
		trace.Result = "assignment_too_large"
		return &workertask.Result{AssignmentID: task.ID, Status: workertask.StatusRefused, Error: err.Error()}, nil
	}
	if err != nil {
		d.closeUnansweredTask(ctx, run, task.ID)
		d.withdrawCall(ctx, run)
		d.registry.giveBack(run.ProjectID, reserved, task.ID, false)
		if errors.Is(err, errSecretsNotRead) && ctx.Err() == nil {
			err = fmt.Errorf("%w: %w", ErrCallNotSent, err)
		}
		return nil, err
	}
	msg := &workerv1.ServerMessage{
		Payload: &workerv1.ServerMessage_TaskAssignment{
			TaskAssignment: assignment,
		},
	}

	// Queue the assignment, then wait for the TaskResult, a replaced stream, or context cancellation. All of
	// them end the wait for room in the queue as well: a stream that stalls or ends never makes any.
	queue := sendCh
	defer handoff.forget(task.ID)
	replaced, draining, ended := handoff.replacedCh(), handoff.drainingCh(), ctx.Done()
	grace := d.lostStreamGrace
	if grace <= 0 {
		grace = defaultLostStreamGrace
	}
	giveBack := time.NewTimer(grace)
	giveBack.Stop()
	defer giveBack.Stop()
	for {
		select {
		case queue <- msg:
			queue = nil
			trace.Result = "assignment_queued"

		case <-replaced:
			replaced = nil
			// The stream that ends closes its worker's tasks too. When it closed this one, it moved the run.
			if queue != nil && d.withdrawUnsentTask(ctx, run, task.ID) {
				d.withdrawCall(ctx, run)
				trace.Result = "stream_superseded"
				return nil, fmt.Errorf("%w: its worker's stream ended first", ErrCallNotSent)
			}
			queue = nil
			// An assignment the replaced stream sent may still be answered on
			// the new one. One it never sent cannot be.
			if !handoff.sent(task.ID) && d.requeueSupersededTask(ctx, run, workerID, task.ID, supersededTaskReason) {
				d.withdrawCall(ctx, run)
				// The reserved slot belonged to the replaced stream.
				trace.Result = "stream_superseded"
				return nil, ErrWorkerTaskRequeued
			}
			// The worker names the calls it still runs when it connects again. One that it does not name in
			// time is gone with the process that had it.
			giveBack.Reset(grace)

		case <-draining:
			draining, queue = nil, nil
			// The stream goes on for what it has sent. An assignment it has not sent never will be, so the
			// run looks for another worker and spends no attempt. With the task still open the dispatch
			// waits on: the end of the stream closes it and moves the run.
			if !handoff.sent(task.ID) && d.withdrawUnsentTask(ctx, run, task.ID) {
				d.withdrawCall(ctx, run)
				d.registry.giveBack(run.ProjectID, reserved, task.ID, false)
				trace.Result = "stream_draining"
				return nil, ErrNoWorkerForQueue
			}

		case <-giveBack.C:
			if len(resultCh) > 0 {
				continue
			}
			// The worker is back and still runs the call. Its stream may end again, so this is asked again.
			if d.registry.runsCall(run.ProjectID, workerID, task.ID) {
				giveBack.Reset(grace)
				continue
			}
			if !d.requeueSupersededTask(ctx, run, workerID, task.ID, lostTaskReason) {
				giveBack.Reset(grace)
				continue
			}
			if !handoff.sent(task.ID) {
				d.withdrawCall(ctx, run)
			}
			// The reserved slot belonged to the lost stream.
			trace.Result = "stream_lost"
			return nil, ErrWorkerTaskRequeued

		case answer, open := <-resultCh:
			if !open {
				// The worker's stream ended and the disconnect cleanup requeued the
				// run. The slot belonged to that stream, so it is not credited.
				if !handoff.sent(task.ID) {
					d.withdrawCall(ctx, run)
				}
				trace.Result = "worker_disconnected"
				return nil, ErrWorkerTaskRequeued
			}
			d.registry.giveBack(run.ProjectID, reserved, task.ID, true)
			if answer == nil {
				trace.Result = "result_channel_closed"
				return nil, fmt.Errorf("worker dispatch: result channel closed for run %s", run.ID)
			}
			// The assignment ID stays attached so the executor marks worker_tasks
			// terminal only after run result persistence succeeds.
			trace.Result = "result_received"
			result := answer.result()
			return &result, nil

		case <-ended:
			if queue != nil {
				d.closeUnansweredTask(ctx, run, task.ID)
				d.withdrawCall(ctx, run)
				d.registry.giveBack(run.ProjectID, reserved, task.ID, false)
				trace.Result = "send_cancelled"
				return nil, ctx.Err()
			}
			// No answer can be handed over after this, and one that is being stored is waited for. The work
			// of an answer that is there is done, and dropping it would have it done again.
			d.resultChannels.DeregisterAssignment(run.ID, task.ID)
			if len(resultCh) > 0 {
				ended = nil
				continue
			}
			// The task closes first so a result the worker still sends is rejected
			// as unassigned. A cancel that cannot be queued closes the stream, so
			// the worker reconnects and reconciles instead of running a canceled
			// run to completion.
			d.closeUnansweredTask(ctx, run, task.ID)
			// The worker may have connected again since it was sent the call. A stream that registers after
			// the task is closed is told when it is settled.
			currentCh, token := d.registry.currentStream(run.ProjectID, workerID)
			if !d.sendCancel(currentCh, cancelMessage(run.ID, task.ID, cancelTaskReason(ctx))) {
				slog.Warn("worker dispatch: cancel could not be queued; closing the worker stream",
					"run_id", run.ID,
					fieldWorkerID, workerID,
					fieldProjectID, run.ProjectID,
				)
				d.registry.abortRegistration(run.ProjectID, workerID, token, errCancelUndeliverable)
			}
			d.registry.giveBack(run.ProjectID, reserved, task.ID, false)
			trace.Result = "wait_cancelled"
			return nil, ctx.Err()
		}
	}
}

type dispatchTrace struct {
	Started   time.Time
	RunID     string
	JobID     string
	Queue     string
	ProjectID string
	WorkerID  string
	TaskID    string
	Decision  string
	Result    string
}

func newDispatchTrace(run *domain.JobRun, job *domain.Job) *dispatchTrace {
	trace := &dispatchTrace{Started: time.Now()}
	if run != nil {
		trace.RunID = run.ID
		trace.ProjectID = run.ProjectID
		trace.JobID = run.JobID
	}
	if job != nil {
		if trace.JobID == "" {
			trace.JobID = job.ID
		}
		trace.Queue = job.Queue
	}
	return trace
}

func (t *dispatchTrace) finish(err error) {
	if t == nil {
		return
	}
	logger := slog.Default()
	if !logger.Enabled(context.Background(), slog.LevelDebug) {
		return
	}
	result := t.Result
	if result == "" {
		if err != nil {
			result = fieldError
		} else {
			result = "success"
		}
	}
	args := []any{
		"run_id", t.RunID,
		"job_id", t.JobID,
		"queue", t.Queue,
		fieldProjectID, t.ProjectID,
		fieldWorkerID, t.WorkerID,
		"task_id", t.TaskID,
		"decision", t.Decision,
		"result", result,
		"duration_ms", time.Since(t.Started).Milliseconds(),
	}
	if err != nil {
		args = append(args, fieldError, err)
	}
	logger.Debug("worker dispatch trace", args...)
}

// cancelTaskReason says why the server stopped waiting. The worker reads it, so
// it is one of these fixed texts and never an error string.
func cancelTaskReason(ctx context.Context) string {
	switch {
	case errors.Is(context.Cause(ctx), domain.ErrRunCanceled):
		return cancelReasonRunCanceled
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return cancelReasonTimedOut
	default:
		return cancelReasonStopped
	}
}

const (
	cancelReasonRunCanceled = "run canceled"
	cancelReasonTimedOut    = "attempt timed out"
	cancelReasonStopped     = "context cancelled"
	cancelReasonClosed      = "call is not open"
)

// assignmentTimeoutSecs is how long the server waits for this attempt, in the whole seconds the
// protocol carries: the pipeline step's timeout or else the job's, cut short by what is left of
// the run timeout. It is rounded up and is never zero.
func assignmentTimeoutSecs(run *domain.JobRun, job *domain.Job, now time.Time) int32 {
	timeout := time.Duration(cmp.Or(run.TimeoutSecsOverride, job.TimeoutSecs)) * time.Second
	return wholeSeconds(run.AttemptDeadline(now, timeout).Sub(now))
}

type taskStatusStore interface {
	UpdateWorkerTaskStatus(ctx context.Context, taskID string, status domain.WorkerTaskStatus) error
}

// completeWorkerTask closes the task of a result. A result without a task has none to close.
func completeWorkerTask(ctx context.Context, tasks taskStatusStore, result *workertask.Result, status domain.WorkerTaskStatus) error {
	if result == nil || result.AssignmentID == "" {
		return nil
	}
	if !isTerminalWorkerTaskCompletionStatus(status) {
		return fmt.Errorf("worker dispatch: unsupported terminal worker task status %q", status)
	}
	return tasks.UpdateWorkerTaskStatus(ctx, result.AssignmentID, status)
}

// recordTask writes the row of a task, together with others when the dispatcher has a recorder.
func (d *WorkerDispatcher) recordTask(ctx context.Context, task *domain.WorkerTask) error {
	if d.recorder != nil {
		return d.recorder.record(ctx, task)
	}
	return d.queries.CreateWorkerTask(ctx, task)
}

// closeUnansweredTask closes the task of a dispatch that stops waiting. An answer that was stored since
// the dispatch looked stays, for the sweep to find when nobody applies it.
func (d *WorkerDispatcher) closeUnansweredTask(ctx context.Context, run *domain.JobRun, taskID string) {
	if d.queries == nil || taskID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTaskTimeout)
	defer cancel()
	scope, err := store.NewProjectScope(run.ProjectID)
	if err == nil {
		err = d.queries.CloseUnansweredWorkerTask(ctx, scope, taskID)
	}
	if err != nil {
		slog.Warn("worker dispatch: the task of a call nobody waits for is not closed",
			"task_id", taskID, "run_id", run.ID, fieldError, err)
	}
}

// withdrawUnsentTask closes the task of an assignment its stream will not send. It reports false when
// the task is still open, or was closed by someone who has moved the run.
func (d *WorkerDispatcher) withdrawUnsentTask(ctx context.Context, run *domain.JobRun, taskID string) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTaskTimeout)
	defer cancel()
	scope, err := store.NewProjectScope(run.ProjectID)
	closed := false
	if err == nil {
		closed, err = d.queries.WithdrawUnsentTask(ctx, scope, taskID)
	}
	if err != nil {
		slog.Warn("worker dispatch: an unsent task could not be taken back", "run_id", run.ID, "task_id", taskID, fieldError, err)
	}
	return closed
}

// sendCancel queues a CancelTask message for the worker. It tries without
// waiting first, then waits up to the cancel enqueue timeout for room in a full
// send queue. It reports false when the cancel could not be queued, so the
// caller closes the stream and the cancel is never lost silently.
func (d *WorkerDispatcher) sendCancel(sendCh chan<- *workerv1.ServerMessage, cancelMsg *workerv1.ServerMessage) bool {
	if sendCh == nil {
		return true
	}
	select {
	case sendCh <- cancelMsg:
		return true
	default:
	}
	wait := d.cancelEnqueueTimeout
	if wait <= 0 {
		wait = defaultCancelEnqueueTimeout
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case sendCh <- cancelMsg:
		return true
	case <-timer.C:
		return false
	}
}

// withdrawCall takes back what the assignment record says of a call, for an assignment that never
// reached the worker's stream, so the run is not charged for it.
func (d *WorkerDispatcher) withdrawCall(ctx context.Context, run *domain.JobRun) {
	withdrawCall(ctx, d.queries, run)
}

type callWithdrawer interface {
	WithdrawCall(ctx context.Context, scope store.ProjectScope, runID string, claim int64, via store.CallVia) error
}

func withdrawCall(ctx context.Context, queries callWithdrawer, run *domain.JobRun) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeTaskTimeout)
	defer cancel()
	scope, err := store.NewProjectScope(run.ProjectID)
	if err == nil {
		err = queries.WithdrawCall(ctx, scope, run.ID, run.ClaimGeneration, store.CallWorker)
	}
	if err != nil {
		slog.Warn("worker dispatch: failed to withdraw a call that was not sent", "run_id", run.ID, fieldError, err)
	}
}

// buildAssignment is the message that gives a run to a worker of this process.
func (d *WorkerDispatcher) buildAssignment(run *domain.JobRun, job *domain.Job, task *domain.WorkerTask) (*workerv1.TaskAssignment, error) {
	signer := assignmentSigner{jwtSigningKey: d.jwtSigningKey, decryptor: d.secretDecryptor}
	return signer.assignment(store.GatewayTask{
		ID: task.ID, RunID: run.ID, ProjectID: run.ProjectID, Attempt: task.Attempt,
		Call: *task.Call, Payload: run.Payload, SigningSecret: job.EndpointSigningSecret,
	}, time.Now())
}

func isTerminalWorkerTaskCompletionStatus(status domain.WorkerTaskStatus) bool {
	switch status {
	case domain.WorkerTaskStatusCompleted, domain.WorkerTaskStatusFailed:
		return true
	default:
		return false
	}
}
