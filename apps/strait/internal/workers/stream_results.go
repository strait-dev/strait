package workers

import (
	"context"
	"encoding/json"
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

// maxExtraResultWrites bounds the results of this node that are stored beside the
// receive loop of their stream. Each holds at most one connection of the dispatch
// pool. A result that finds none free is stored by the receive loop itself, so a
// node never holds more than one connection for each stream and these.
const maxExtraResultWrites = 4

// takeResultWrite takes one of the node's extra result writes if one is free.
func (s *workerService) takeResultWrite() bool {
	select {
	case s.resultWrites <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *workerService) endResultWrite() { <-s.resultWrites }

// storingResults knows the results of one stream that are being stored beside its
// receive loop, so that nothing else of the same run overtakes them.
type storingResults struct {
	mu    sync.Mutex
	byRun map[string]chan struct{}
}

// begin notes that a result of the run is being stored, until the returned
// function is called. The caller has waited for an earlier one.
func (r *storingResults) begin(runID string) (end func()) {
	stored := make(chan struct{})
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byRun == nil {
		r.byRun = make(map[string]chan struct{})
	}
	r.byRun[runID] = stored
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.byRun, runID)
		close(stored)
	}
}

// wait returns once no result of the run is being stored.
func (r *storingResults) wait(runID string) {
	r.mu.Lock()
	stored, storing := r.byRun[runID]
	r.mu.Unlock()
	if storing {
		<-stored
	}
}

// runIDOf is the run a message belongs to, or empty.
func runIDOf(msg *workerv1.WorkerMessage) string {
	switch p := msg.GetPayload().(type) {
	case *workerv1.WorkerMessage_TaskResult:
		return p.TaskResult.GetRunId()
	case *workerv1.WorkerMessage_LogLine:
		return p.LogLine.GetRunId()
	case *workerv1.WorkerMessage_Ack:
		return p.Ack.GetId()
	default:
		return ""
	}
}

type workerAckQueries interface {
	AcknowledgeWorkerTask(ctx context.Context, scope store.ProjectScope, workerID, runID, taskID string) error
}

const (
	// taskResultWriteTimeout bounds one try to store a received task result.
	taskResultWriteTimeout = 10 * time.Second
	// defaultResultRetryWindow is how long after the first try another may still
	// start. The stream reads nothing else meanwhile, so the window and one last
	// try together stay under the heartbeat timeout, which ends a silent stream.
	defaultResultRetryWindow = 15 * time.Second
	firstResultRetryWait     = 100 * time.Millisecond
	maxResultRetryWait       = 2 * time.Second
)

// resultRetryUntil returns the time after which no new try to store a result starts.
func (s *workerService) resultRetryUntil() time.Time {
	if s.resultRetryWindow > 0 {
		return time.Now().Add(s.resultRetryWindow)
	}
	return time.Now().Add(defaultResultRetryWindow)
}

// retryResultWrite calls write until it succeeds, until has passed or ctx ends.
// A value the database refuses is not tried again: it would be refused each time.
func retryResultWrite(ctx context.Context, until time.Time, write func(context.Context) error) error {
	for wait := firstResultRetryWait; ; wait = min(wait*2, maxResultRetryWait) {
		err := tryResultWrite(ctx, write)
		if err == nil || valueRefused(err) || time.Now().Add(wait).After(until) {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return err
		}
	}
}

// storeResultOrFail is retryResultWrite for a result whose value the database may
// refuse, such as a text with a NUL character. It would be refused each time, and
// the run would wait for its timeout, so fail then makes the result a failure
// with a text the database takes, and that is stored instead.
func storeResultOrFail(
	ctx context.Context, until time.Time, workerID, runID string, write func(context.Context) error, fail func(),
) error {
	err := retryResultWrite(ctx, until, write)
	if !valueRefused(err) {
		return err
	}
	slog.Warn("grpc worker result: the database refuses its value - treating as failure",
		fieldWorkerID, workerID, "run_id", runID, fieldError, err)
	fail()
	return retryResultWrite(ctx, until, write)
}

func tryResultWrite(ctx context.Context, write func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, taskResultWriteTimeout)
	defer cancel()
	return write(ctx)
}

// valueRefused reports whether the database refused a value it was given, which no repeat changes.
func valueRefused(err error) bool {
	_, _, refused := store.RefusalOf(err)
	return refused
}

func (s *workerService) handleAck(ctx context.Context, workerID, projectID string, ack *workerv1.Acknowledged) error {
	ctx, span := s.startMessageSpan(ctx, workerMessageAck, projectID, workerID, ack.GetId())
	defer span.End()
	err := handleWorkerAck(ctx, s.queries, workerID, projectID, ack)
	failMessageSpan(span, err)
	return err
}

func handleWorkerAck(ctx context.Context, q workerAckQueries, workerID, projectID string, ack *workerv1.Acknowledged) error {
	if ack == nil || ack.GetId() == "" {
		return nil
	}
	if len(ack.GetId()) > maxRunIDLen {
		slog.Warn("grpc ack: run_id exceeds bound, rejecting",
			fieldWorkerID, workerID, "run_id_len", len(ack.GetId()))
		return nil
	}
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return fmt.Errorf("acknowledge worker task: %w", err)
	}
	return q.AcknowledgeWorkerTask(ctx, scope, workerID, ack.GetId(), ack.GetAssignmentId())
}

// handleHeartbeat only notes the time. The liveness flush renews the stream
// lease from it, so a heartbeat costs no round trip. The slot hint in hb is
// informational; the server is authoritative on slot accounting.
func (s *workerService) handleHeartbeat(workerID, projectID string, hb *workerv1.Heartbeat) {
	if hb == nil {
		return
	}
	s.registry.recordHeartbeat(projectID, workerID, time.Now())
}

// handleTaskResult reconciles a completed/failed run from the worker.
// If a WorkerDispatch call is waiting on this run, the result is routed via
// the ResultChannelRegistry so the dispatch goroutine can handle terminal
// state transitions (status update, cost recording). If no channel is
// registered (e.g. the dispatcher timed out), settleUnawaitedResult takes it.
//
// A result the database does not take is tried again for a while. It returns
// errTaskResultNotStored when that did not help, and the stream then closes.
func (s *workerService) handleTaskResult(ctx context.Context, workerID, projectID string, tr *workerv1.TaskResult) (err error) {
	if tr == nil || tr.GetRunId() == "" {
		return nil
	}
	ctx, span := s.startMessageSpan(ctx, workerMessageTaskResult, projectID, workerID, tr.GetRunId())
	defer func() {
		failMessageSpan(span, err)
		span.End()
	}()
	// A worker may close the stream right after it sends a result, which
	// cancels the stream context. The result is already received, so its
	// durable write must not depend on the stream staying open.
	ctx = context.WithoutCancel(ctx)
	// Bound RunId so a malicious worker can't use it as a pubsub-channel
	// amplifier or DB-key blow-up vector.
	if len(tr.GetRunId()) > maxRunIDLen {
		slog.Warn("grpc task result: run_id exceeds bound, rejecting",
			fieldWorkerID, workerID, "run_id_len", len(tr.GetRunId()))
		return nil
	}
	if tr.GetAssignmentId() == "" || tr.GetAttempt() <= 0 {
		slog.Warn("grpc task result: missing assignment identity - rejecting",
			fieldWorkerID, workerID,
			"run_id", tr.GetRunId(),
		)
		return nil
	}
	// The run's last log lines reach subscribers before its result does.
	drainCtx, cancelDrain := context.WithTimeout(ctx, taskResultWriteTimeout)
	s.logs.drain(drainCtx, grpcWorkerLogChannel(tr.GetRunId()))
	cancelDrain()
	refusal := judgeResult(workerID, "task_result", tr)

	err = storeResultOrFail(ctx, s.resultRetryUntil(), workerID, tr.GetRunId(), func(ctx context.Context) error {
		return s.storeTaskResult(ctx, workerID, projectID, tr)
	}, func() { failUnstorable(tr) })
	if err == nil {
		s.tellRefusal(projectID, workerID, refusal)
		return nil
	}
	slog.Warn("grpc task result: not stored",
		fieldWorkerID, workerID,
		"run_id", tr.GetRunId(),
		"refused", valueRefused(err),
		fieldError, err,
	)
	if valueRefused(err) {
		return nil
	}
	return errTaskResultNotStored
}

// judgeResult gives a result the status it is stored with, and returns what the worker has to be told of
// its output, or nil.
func judgeResult(workerID, message string, tr *workerv1.TaskResult) *workerv1.ErrorDetail {
	if tr.GetWorkflowOutcome() != nil {
		tr.ErrorMessage = truncateWithMarker(tr.GetErrorMessage(), maxErrorMsgBytes)
		return judgeWorkflowResult(message, tr)
	}
	// Cap error message so a worker can't bloat DB rows or page logs.
	tr.ErrorMessage = truncateWithMarker(tr.GetErrorMessage(), maxErrorMsgBytes)
	if tr.GetStatus() == workertask.StatusDeclared || tr.GetStatus() == workertask.StatusReference {
		// Only declareError and referOutput give these, next to what they stand for.
		tr.Status = wordFailed
	}
	failed := tr.GetStatus() == wordFailed
	tr.Status = endedStatus(tr.GetStatus(), tr.GetFailureReason())
	refusal := refuseResultOutput(message, tr)
	referOutput(tr)
	if failed {
		declareError(tr)
	}
	if taskResultOutputInvalid(tr.GetStatus(), tr.GetOutputJson()) {
		slog.Warn("grpc task result: invalid output_json for success result - treating as failure",
			fieldWorkerID, workerID,
			"run_id", tr.GetRunId(),
		)
		tr.Status, tr.ErrorMessage, tr.OutputJson = wordFailed, invalidWorkerOutputError, nil
	}
	return refusal
}

// storeTaskResult makes one try at storing a result. An error means the result
// is not stored and another try may store it; a result the worker may not give
// is dropped without one. Every try checks the project, the assignment and the
// attempt again, and the run's handoff lock is held only for the try.
func (s *workerService) storeTaskResult(ctx context.Context, workerID, projectID string, tr *workerv1.TaskResult) error {
	if s.delivery != nil {
		return s.takeGatewayAnswer(ctx, workerID, projectID, tr)
	}
	// Route result to a waiting WorkerDispatch call if one exists.
	// The dispatch goroutine is responsible for slot accounting in that path.
	// The result channel is project-scoped so a worker authenticated to a
	// different project cannot deliver a forged TaskResult into another
	// project's dispatch goroutine: Send drops the message on project mismatch.
	if sent, err := s.handOffResult(ctx, workerID, projectID, tr); err != nil || sent {
		// Successfully delivered to the waiting dispatcher - it owns the rest.
		return err
	}

	if err := s.storeUnawaitedResult(ctx, workerID, projectID, tr); err != nil {
		return err
	}
	// The call may have come over an earlier stream, here or from another process, and hold a slot that no
	// dispatch gives back. One whose dispatch did holds none any more.
	s.registry.answered(projectID, workerID, tr.GetAssignmentId())
	return nil
}

// storeUnawaitedResult is storeTaskResult for a result no dispatch of this process waits for.
func (s *workerService) storeUnawaitedResult(ctx context.Context, workerID, projectID string, tr *workerv1.TaskResult) error {
	// No dispatcher is waiting (e.g. timed out or disconnected mid-flight)
	// OR the message was dropped above due to a project mismatch.
	// Adversarial guard: the run is read and written inside the worker's own
	// project. Without it, a worker authenticated to project A could mark runs
	// in project B if it knew (or guessed) the run ID. A run of another project
	// is not found, the same as an id with no row.
	scope, scopeErr := store.NewProjectScope(projectID)
	if scopeErr != nil {
		slog.Warn("grpc task result: worker has no project scope",
			fieldWorkerID, workerID, "run_id", tr.GetRunId(), fieldError, scopeErr)
		return nil
	}
	run, err := s.queries.GetRunScoped(ctx, scope, tr.GetRunId())
	if err != nil && !errors.Is(err, store.ErrRunNotFound) {
		return fmt.Errorf("load run: %w", err)
	}
	if err != nil || run == nil {
		slog.Warn("grpc task result: run not found in the worker's project",
			fieldWorkerID, workerID, "run_id", tr.GetRunId(), "worker_project", projectID, fieldError, err)
		s.tellStale(projectID, workerID, tr)
		return nil
	}

	// Ownership guard: confirm the worker_tasks row exists and belongs to this
	// worker. This mirrors handleLogLine so a worker cannot mark runs it was
	// never assigned. The row also gives us the task ID needed to drive the
	// worker_tasks transition below.
	taskRow, taskErr := s.queries.GetOpenWorkerTaskByAssignment(ctx, tr.GetAssignmentId(), workerID, projectID, tr.GetRunId(), int(tr.GetAttempt()))
	if taskErr != nil {
		return fmt.Errorf("ownership lookup: %w", taskErr)
	}
	if taskRow == nil {
		return s.keepLateAnswer(ctx, workerID, projectID, tr)
	}
	return s.settleUnawaitedResult(ctx, taskRow, tr)
}

// answerOf is the row a result is stored as. gatewayID is empty for a stream of this process only.
func answerOf(tr *workerv1.TaskResult, workerID, projectID, gatewayID string) store.WorkerAnswer {
	return store.WorkerAnswer{
		TaskID: tr.GetAssignmentId(), WorkerID: workerID, ProjectID: projectID, RunID: tr.GetRunId(),
		Attempt: int(tr.GetAttempt()), Claim: tr.GetClaimGeneration(), GatewayID: gatewayID,
		Status: tr.GetStatus(), Error: tr.GetErrorMessage(), Output: copyJSONBytes(tr.GetOutputJson()), DurationMS: tr.GetDurationMs(),
	}
}

// handOffResult stores a result with its assignment and gives it to the dispatch
// waiting for it. It reports false when none is.
func (s *workerService) handOffResult(ctx context.Context, workerID, projectID string, tr *workerv1.TaskResult) (bool, error) {
	if s.resultChannels == nil {
		return false, nil
	}
	sent, err := s.resultChannels.SendAfterHandoff(tr.GetRunId(), projectID, workerID, tr, func() (bool, error) {
		receipt, err := s.queries.RecordWorkerAnswer(ctx, answerOf(tr, workerID, projectID, ""))
		return receipt.Stored, err
	})
	if err != nil {
		return false, fmt.Errorf("result handoff: %w", err)
	}
	if sent {
		s.registry.runsOf(projectID, workerID).closed(tr.GetRunId())
	}
	return sent, nil
}

// settleUnawaitedResult applies a result no dispatch is waiting for. It stores
// the result with its assignment, then has the executor, which owns the run's
// move, finalize it. The sweep finalizes a stored result when the executor fails
// or is not wired yet, which is a moment at startup. So an error means only that
// the result is not stored, and a finalizer is never called twice for one.
func (s *workerService) settleUnawaitedResult(ctx context.Context, task *domain.WorkerTask, tr *workerv1.TaskResult) error {
	receipt, err := s.queries.RecordWorkerAnswer(ctx, answerOf(tr, task.WorkerID, task.ProjectID, ""))
	if err != nil {
		return err
	}
	s.registry.runsOf(task.ProjectID, task.WorkerID).closed(task.RunID)
	if !receipt.Stored {
		// The assignment was closed since it was read, or had another claim.
		return s.keepLateAnswer(ctx, task.WorkerID, task.ProjectID, tr)
	}
	if receipt.EngineID != "" {
		// The engine that sent the task from another process waits for the answer and moves the run.
		wakeEngines(s.notifyEngine, []string{receipt.EngineID})
		return nil
	}
	s.finalizeStored(ctx, *task, tr)
	return nil
}

// reconcileInFlightTasks handles runs that the worker was executing at the time
// of (re)connection. It applies the correct terminal transition per status and,
// for failed/abandoned runs, schedules a retry per the job's retry policy
// (mirroring the executor's handleFailure path).
//
// Adversarial guard: before reconciling, the run is validated against
// worker_tasks to confirm it was actually assigned to this worker. Mismatches
// are logged and skipped; this prevents a malicious or buggy worker from
// marking runs it doesn't own.
//
// A result the database does not take is tried again, all of them within one
// window. It returns errTaskResultNotStored when that did not help: the worker
// still holds its results, so refusing the registration makes it report them again.
//
//nolint:gocognit // The ownership checks and recovery of in-flight runs stay together.
func (s *workerService) reconcileInFlightTasks(ctx context.Context, workerID, projectID string, tasks []*workerv1.InFlightTask) error {
	scope, scopeErr := store.NewProjectScope(projectID)
	if scopeErr != nil {
		slog.Warn("grpc reconcile: worker has no project scope - skipping",
			fieldWorkerID, workerID, fieldError, scopeErr)
		return nil
	}
	retryUntil := s.resultRetryUntil()
	for _, t := range tasks {
		if t == nil || t.GetRunId() == "" {
			continue
		}
		if len(t.GetRunId()) > maxRunIDLen {
			slog.Warn("grpc reconcile: run_id exceeds bound, skipping",
				fieldWorkerID, workerID, "run_id_len", len(t.GetRunId()))
			continue
		}
		if t.GetAssignmentId() == "" || t.GetAttempt() <= 0 {
			slog.Warn("grpc reconcile: missing assignment identity - skipping",
				fieldWorkerID, workerID,
				"run_id", t.GetRunId(),
			)
			continue
		}
		result, ended := inFlightTaskResult(t)
		if !ended {
			if t.GetStatus() != statusRunning {
				slog.Warn("grpc reconcile: unknown in-flight task status",
					fieldWorkerID, workerID, "run_id", t.GetRunId(), "status", t.GetStatus())
			}
			continue
		}
		refusal := judgeResult(workerID, "registration.in_flight_tasks", result)
		err := storeResultOrFail(ctx, retryUntil, workerID, t.GetRunId(), func(ctx context.Context) error {
			return s.reconcileInFlightTask(ctx, scope, workerID, projectID, result)
		}, func() { failUnstorable(result) })
		if err == nil {
			s.tellRefusal(projectID, workerID, refusal)
			continue
		}
		slog.Warn("grpc reconcile: result not stored",
			fieldWorkerID, workerID,
			"run_id", t.GetRunId(),
			"refused", valueRefused(err),
			fieldError, err,
		)
		if !valueRefused(err) {
			return errTaskResultNotStored
		}
	}
	return nil
}

// failUnstorable makes tr a failure whose text the database takes.
func failUnstorable(tr *workerv1.TaskResult) {
	declared := tr.GetDeclaredError()
	if tr.GetStatus() == workertask.StatusDeclared && declared != nil && declared.Retry != nil && !declared.GetRetry() {
		// Without the error the status that still stops the retries is this one.
		tr.Status = workertask.StatusRefused
	}
	tr.Status, tr.ErrorMessage, tr.OutputJson = unstorableStatus(tr.GetStatus()), unstorableWorkerResultError, nil
}

// reconcileInFlightTask makes one try at settling a task the worker reports. An
// error means its result is not stored and another try may store it.
func (s *workerService) reconcileInFlightTask(ctx context.Context, scope store.ProjectScope, workerID, projectID string, result *workerv1.TaskResult) error {
	if s.delivery != nil {
		return s.storeGatewayResult(ctx, workerID, projectID, result)
	}
	// Adversarial guard: verify ownership via worker_tasks.
	taskRow, err := s.queries.GetOpenWorkerTaskByAssignment(ctx, result.GetAssignmentId(), workerID, projectID, result.GetRunId(), int(result.GetAttempt()))
	if err != nil {
		return fmt.Errorf("ownership lookup: %w", err)
	}
	if taskRow == nil {
		return s.keepLateAnswer(ctx, workerID, projectID, result)
	}
	// The run must be in the worker's own project: the executor loads it by
	// id alone.
	run, err := s.queries.GetRunScoped(ctx, scope, result.GetRunId())
	if err != nil && !errors.Is(err, store.ErrRunNotFound) {
		return fmt.Errorf("load run: %w", err)
	}
	if err != nil || run == nil {
		slog.Warn("grpc reconcile: run not found in the worker's project",
			fieldWorkerID, workerID, "run_id", result.GetRunId(), "worker_project", projectID, fieldError, err)
		s.tellStale(projectID, workerID, result)
		return nil
	}

	// A dispatch that outlived the previous stream still waits for the answer.
	if sent, err := s.handOffResult(ctx, workerID, projectID, result); err != nil || sent {
		return err
	}
	return s.settleUnawaitedResult(ctx, taskRow, result)
}

// statusRunning is the status of an in-flight task whose worker still works on it. Every status that
// names no outcome is treated the same.
const statusRunning = "running"

// inFlightTaskResult returns the result an in-flight task reports. It is false
// for a task that has none yet.
func inFlightTaskResult(t *workerv1.InFlightTask) (*workerv1.TaskResult, bool) {
	result := &workerv1.TaskResult{
		RunId: t.GetRunId(), AssignmentId: t.GetAssignmentId(), Attempt: t.GetAttempt(), ClaimGeneration: t.GetClaimGeneration(),
		FailureReason: t.GetFailureReason(), DeclaredError: t.GetDeclaredError(),
	}
	if outcome := t.GetWorkflowOutcome(); outcome != nil && t.GetStatus() != statusRunning {
		// A workflow call that ended: judgeResult turns the outcome and the output into the outcome document.
		result.Status, result.WorkflowOutcome = workertask.StatusSuccess, outcome
		result.OutputJson, result.OutputRef, result.ErrorMessage = t.GetOutputJson(), t.GetOutputRef(), t.GetErrorMessage()
		return result, true
	}
	switch t.GetStatus() {
	case "completed":
		result.Status, result.OutputJson, result.OutputRef = workertask.StatusSuccess, t.GetOutputJson(), t.GetOutputRef()
	case wordFailed, workertask.StatusAbandoned, workertask.StatusRefused:
		result.Status, result.ErrorMessage = t.GetStatus(), t.GetErrorMessage()
	default:
		return nil, false
	}
	return result, true
}

func (s *workerService) finalizer() WorkerRunResultFinalizer {
	if s.runFinalizer == nil {
		return nil
	}
	v := s.runFinalizer.Load()
	if v == nil {
		return nil
	}
	finalizer, _ := v.(WorkerRunResultFinalizer)
	return finalizer
}

func copyJSONBytes(in []byte) json.RawMessage {
	if len(in) == 0 {
		return nil
	}
	out := make([]byte, len(in))
	copy(out, in)
	return json.RawMessage(out)
}
