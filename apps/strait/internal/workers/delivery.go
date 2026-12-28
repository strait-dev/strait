package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"strait/internal/crashpoint"
	"strait/internal/dispatch/workertask"
	"strait/internal/store"
	"strait/internal/telemetry"
	workerv1 "strait/internal/workers/proto/workerv1"
)

const (
	// deliveryPollInterval is how often a gateway looks for tasks when nothing wakes it. It bounds
	// what a lost notification costs.
	deliveryPollInterval = 500 * time.Millisecond
	// deliveryStatementTimeout bounds each statement of the loop. A worker that connects waits for
	// the claim under way, so it bounds that wait too.
	deliveryStatementTimeout = 5 * time.Second
	// deliveryBatch is how many tasks or cancels one statement takes.
	deliveryBatch = 256
	// orphanWatch is how long after a failed claim or decline the gateway looks for tasks the
	// database says it claimed and that no stream of it has.
	orphanWatch = 15 * time.Second

	unbuildableAssignmentError = "the server could not build the assignment; see its log"
)

// deliveryStore is what the loop reads and writes; store.Queries is the implementation.
type deliveryStore interface {
	callSecrets
	ClaimGatewayTasks(ctx context.Context, system store.SystemScope, gatewayID string, limit int) ([]store.GatewayTask, error)
	DeclineGatewayTasks(ctx context.Context, system store.SystemScope, gatewayID string, taskIDs []string) ([]string, error)
	DeclineUnclaimedGatewayTasks(ctx context.Context, system store.SystemScope, gatewayID string) ([]string, error)
	MarkGatewayDraining(ctx context.Context, system store.SystemScope, gatewayID string) error
	ListClaimedGatewayTasks(ctx context.Context, system store.SystemScope, gatewayID string) ([]store.ClaimedTask, error)
	ListGatewayCancels(ctx context.Context, system store.SystemScope, gatewayID string, full []store.ActiveWorkerRef, limit int) ([]store.GatewayCancel, error)
	FinishGatewayCancels(ctx context.Context, system store.SystemScope, gatewayID string, taskIDs []string) error
	RecordWorkerAnswer(ctx context.Context, answer store.WorkerAnswer) (store.WorkerTaskReceipt, error)
}

var _ deliveryStore = (*store.Queries)(nil)

// delivery sends the workers of this gateway the tasks that engines addressed to it. One goroutine
// claims them in the order they were written and queues each on its worker's stream, so a worker
// gets its tasks one at a time and in that order. A claimed task is queued or declined before the
// next claim. specs/gatewayroute is its model.
type delivery struct {
	gatewayID string
	store     deliveryStore
	registry  *ConnectionRegistry
	signer    assignmentSigner
	woken     <-chan struct{}
	// notify tells an engine that a task it waits for is closed. It is a hint.
	notify func(channel string)
	poll   time.Duration

	// claiming is held from a claim until its tasks are queued or declined. A worker that connects read
	// locks it while it settles the tasks of its earlier streams, and the end of a stream while it
	// closes those of the worker. So neither sees a task that is claimed and that no stream has yet. A pass
	// over the cancels holds it too, or a registration could take a task over as open that the pass ended.
	claiming sync.RWMutex

	// orphansUntil is the unix-nanosecond time at which the loop stops looking for claimed tasks
	// that no stream has.
	orphansUntil atomic.Int64

	// told are the cancels the worker got and whose row may still ask for them. It belongs to the loop.
	told map[string]struct{}

	// givingBack is closed in a drain once engines know that the workers are out of service. Nothing is
	// given back between the start of a drain and that moment, or engines would offer it here again.
	givingBack     chan struct{}
	givingBackOnce sync.Once
}

func (d *delivery) run(ctx context.Context) {
	ticker := time.NewTicker(d.poll)
	defer ticker.Stop()
	for {
		polled := false
		select {
		case <-ctx.Done():
			return
		case <-d.woken:
		case <-ticker.C:
			polled = true
		}
		telemetry.RunRecovered("grpc worker delivery", func() { d.pass(ctx, polled) })
	}
}

// pass delivers what waits. A wake that found tasks was about those, so cancels wait for the next
// wake or poll then. In a drain it claims nothing.
func (d *delivery) pass(ctx context.Context, polled bool) {
	if d.registry.isDraining() {
		d.passInDrain(ctx, polled)
		return
	}
	claimed := 0
	for {
		n := d.deliver(ctx)
		claimed += n
		if n < deliveryBatch {
			break
		}
	}
	if polled || claimed == 0 {
		d.passOnCancels(ctx)
	}
	if polled && time.Now().UnixNano() < d.orphansUntil.Load() {
		d.declineOrphans(ctx)
	}
}

// passInDrain gives back what engines still address to this gateway and passes on cancels.
func (d *delivery) passInDrain(ctx context.Context, polled bool) {
	d.passOnCancels(ctx)
	select {
	case <-d.givingBack:
	default:
		return
	}
	d.giveBack(ctx)
	if polled && time.Now().UnixNano() < d.orphansUntil.Load() {
		d.declineOrphans(ctx)
	}
}

func (d *delivery) startGivingBack() { d.givingBackOnce.Do(func() { close(d.givingBack) }) }

// awaitGivingBack returns when tasks may be declined. Outside of a drain that is at once.
func (d *delivery) awaitGivingBack(ctx context.Context) {
	if !d.registry.isDraining() {
		return
	}
	select {
	case <-d.givingBack:
	case <-ctx.Done():
	}
}

// giveBack declines every task that is addressed to this gateway and not claimed.
func (d *delivery) giveBack(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	defer cancel()
	engines, err := d.store.DeclineUnclaimedGatewayTasks(ctx, taskRoutingScope, d.gatewayID)
	if err != nil {
		d.failed(ctx, "give back", err)
		return
	}
	d.wakeEngines(engines)
}

// deliver claims one batch and queues it. It returns how many tasks it claimed.
func (d *delivery) deliver(ctx context.Context) int {
	d.claiming.Lock()
	defer d.claiming.Unlock()
	if d.registry.isDraining() {
		return 0
	}

	claimCtx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	tasks, err := d.store.ClaimGatewayTasks(claimCtx, taskRoutingScope, d.gatewayID, deliveryBatch)
	cancel()
	if err != nil {
		// The claim may have committed before its answer was lost.
		d.failed(ctx, "claim", err)
		return 0
	}
	if len(tasks) == 0 {
		return 0
	}
	crashpoint.Hit(crashpoint.WorkersAfterDeliveryClaim)

	var undelivered []string
	secrets := readOnce(d.store)
	// One limit for the secrets of the whole batch: streams that connect or end wait for this pass.
	signCtx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	defer cancel()
	for i := range tasks {
		task := &tasks[i]
		assignment, err := d.signer.assignment(*task, time.Now())
		signing := d.registry.signing(task.ProjectID, task.WorkerID)
		if err == nil && task.Call.Workflow != nil {
			assignment, err = signCall(signCtx, secrets, assignment, signing, time.Now())
		}
		if errors.Is(err, errSecretsNotRead) {
			slog.WarnContext(ctx, "grpc worker delivery: the signing secret of a worker could not be read",
				"task_id", task.ID, fieldError, err)
			recordGatewayDelivery(ctx, err)
			undelivered = append(undelivered, task.ID)
			continue
		}
		if err != nil {
			d.refuse(ctx, task, err)
			continue
		}
		err = d.registry.deliver(task, signing, &workerv1.ServerMessage{
			Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: assignment},
		})
		recordGatewayDelivery(ctx, err)
		if err != nil {
			undelivered = append(undelivered, task.ID)
		}
	}
	d.decline(ctx, undelivered)
	return len(tasks)
}

// decline gives tasks no worker got back to their engines, which look for other workers.
func (d *delivery) decline(ctx context.Context, taskIDs []string) {
	if len(taskIDs) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	defer cancel()
	engines, err := d.store.DeclineGatewayTasks(ctx, taskRoutingScope, d.gatewayID, taskIDs)
	if err != nil {
		d.failed(ctx, "decline", err)
		return
	}
	d.wakeEngines(engines)
}

// refuse ends the attempt of a task whose assignment cannot be built. No other gateway can build it
// either, so it is an answer and not a decline.
func (d *delivery) refuse(ctx context.Context, task *store.GatewayTask, cause error) {
	slog.ErrorContext(ctx, "grpc worker delivery: assignment could not be built",
		"task_id", task.ID, "run_id", task.RunID, fieldError, cause)
	recordGatewayDelivery(ctx, cause)
	status, message := workertask.StatusFailed, unbuildableAssignmentError
	if errors.Is(cause, errAssignmentTooLarge) {
		status, message = workertask.StatusRefused, cause.Error()
	}
	ctx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	defer cancel()
	receipt, err := d.store.RecordWorkerAnswer(ctx, store.WorkerAnswer{
		TaskID: task.ID, WorkerID: task.WorkerID, ProjectID: task.ProjectID, RunID: task.RunID, Attempt: task.Attempt,
		Claim: task.Call.Claim, GatewayID: d.gatewayID, Status: string(status), Error: message,
	})
	if err != nil {
		d.failed(ctx, "refuse", err)
		return
	}
	d.wakeEngines([]string{receipt.EngineID})
}

// passOnCancels tells workers which tasks to stop. A worker whose queue is full is told at a later
// pass, and one that is not connected needs no telling. The cancels that have to wait would fill every
// page of the oldest ones, so the pass reads on without the workers it could not tell.
func (d *delivery) passOnCancels(ctx context.Context) {
	var full []store.ActiveWorkerRef
	for {
		blocked, more := d.passOnCancelPage(ctx, full)
		if len(blocked) == 0 || !more {
			return
		}
		full = append(full, blocked...)
	}
}

// passOnCancelPage passes on the oldest cancels of the workers that are not in full. It returns the
// workers it could not tell, and whether there may be more cancels.
func (d *delivery) passOnCancelPage(ctx context.Context, full []store.ActiveWorkerRef) (blocked []store.ActiveWorkerRef, more bool) {
	d.claiming.Lock()
	defer d.claiming.Unlock()
	ctx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	defer cancel()
	cancels, err := d.store.ListGatewayCancels(ctx, taskRoutingScope, d.gatewayID, full, deliveryBatch)
	if err != nil {
		d.failed(ctx, "list cancels", err)
		return nil, false
	}
	if len(cancels) == 0 {
		if len(full) == 0 {
			clear(d.told)
		}
		return nil, false
	}
	var finished []string
	waiting := map[store.ActiveWorkerRef]struct{}{}
	for _, c := range cancels {
		if _, told := d.told[c.TaskID]; !told {
			err := d.registry.cancel(c.ProjectID, c.WorkerID, c.TaskID, cancelMessage(c.RunID, c.TaskID, cancelReasonStopped))
			if errors.Is(err, errSendQueueFull) {
				waiting[store.ActiveWorkerRef{WorkerID: c.WorkerID, ProjectID: c.ProjectID}] = struct{}{}
				continue
			}
			d.told[c.TaskID] = struct{}{}
		}
		finished = append(finished, c.TaskID)
	}
	if !d.finishCancels(ctx, finished) {
		return nil, false
	}
	return slices.Collect(maps.Keys(waiting)), len(cancels) == deliveryBatch
}

// finishCancels records that the workers of these tasks were told. It reports false when that failed,
// and then a later pass finds the rows again.
func (d *delivery) finishCancels(ctx context.Context, taskIDs []string) bool {
	if len(taskIDs) == 0 {
		return true
	}
	if err := d.store.FinishGatewayCancels(ctx, taskRoutingScope, d.gatewayID, taskIDs); err != nil {
		d.failed(ctx, "finish cancels", err)
		return false
	}
	for _, id := range taskIDs {
		delete(d.told, id)
	}
	return true
}

// declineOrphans gives back the tasks of a claim whose answer was lost, and those whose decline
// failed. Only this loop claims, so a task the database says is claimed was queued before, by this
// loop, or never will be.
func (d *delivery) declineOrphans(ctx context.Context) {
	d.claiming.Lock()
	defer d.claiming.Unlock()
	listCtx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	tasks, err := d.store.ListClaimedGatewayTasks(listCtx, taskRoutingScope, d.gatewayID)
	cancel()
	if err != nil {
		d.failed(ctx, "list claimed", err)
		return
	}
	d.decline(ctx, d.registry.unknown(tasks))
}

func (d *delivery) failed(ctx context.Context, step string, err error) {
	d.orphansUntil.Store(time.Now().Add(orphanWatch).UnixNano())
	if ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled) {
		return
	}
	recordGatewayDeliveryError(ctx, step)
	slog.WarnContext(ctx, "grpc worker delivery: statement failed, trying again", "step", step, fieldError, err)
}

func (d *delivery) wakeEngines(engines []string) { wakeEngines(d.notify, engines) }

// wakeEngines tells each engine that a task it waits for is closed. Without notify they find out by
// polling.
func wakeEngines(notify func(channel string), engines []string) {
	if notify == nil {
		return
	}
	for _, engine := range engines {
		if engine != "" {
			notify(EngineChannel(engine))
		}
	}
}

// cancelMessage tells a worker to stop one task.
func cancelMessage(runID, taskID, reason string) *workerv1.ServerMessage {
	return &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_CancelTask{
		CancelTask: &workerv1.CancelTask{RunId: publicRunID(runID), AssignmentId: taskID, Reason: reason},
	}}
}

// settleEarlierTasks ends the tasks of the worker's earlier streams that it no longer has, before the
// new stream is sent anything the worker does not expect. reported are the tasks the worker named
// when it registered. It returns those of them that the worker still runs although they are closed.
func (s *workerService) settleEarlierTasks(
	ctx context.Context, w *ConnectedWorker, reported []*workerv1.InFlightTask,
) (closed []*workerv1.InFlightTask, err error) {
	if s.delivery != nil {
		s.delivery.claiming.RLock()
		defer s.delivery.claiming.RUnlock()
	}
	ids := make([]string, 0, len(reported))
	for _, t := range reported {
		// The worker may name any text. One that is no task id names a call it does not have, and the
		// statement would fail on one the database does not store.
		if _, err := uuid.Parse(t.GetAssignmentId()); err == nil {
			ids = append(ids, t.GetAssignmentId())
		}
	}
	ctx, cancel := context.WithTimeout(ctx, deliveryStatementTimeout)
	defer cancel()
	over, err := s.queries.TakeOverWorkerTasks(ctx, store.WorkerHandover{
		WorkerID: w.WorkerID, ProjectID: w.ProjectID, GatewayID: s.gatewayID(), Reported: ids, Handed: s.registry.tasksOf(w),
	})
	if err != nil {
		return nil, err
	}
	wakeEngines(s.notifyEngine, over.Engines)
	s.registry.tookOver(w, over.Open)
	for _, t := range reported {
		if stillRuns(t) && !slices.Contains(over.Open, t.GetAssignmentId()) && !slices.Contains(over.OwnOpen, t.GetAssignmentId()) {
			closed = append(closed, t)
		}
	}
	return closed, nil
}

// stillRuns reports whether the worker says that it has the call and no answer to it.
func stillRuns(t *workerv1.InFlightTask) bool {
	if t.GetAssignmentId() == "" || len(t.GetAssignmentId()) > maxRunIDLen || t.GetRunId() == "" || len(t.GetRunId()) > maxRunIDLen {
		return false
	}
	_, ended := reportOfInFlight(t)
	return !ended
}

// stopClosedCalls tells a worker that has just connected to stop the calls it reported that are closed.
// The answer is the same for a call that does not exist and for one that is not the worker's. It is
// sent before the send loop starts, so none of them is lost to a full queue.
func (s *workerService) stopClosedCalls(stream workerv1.WorkerService_StreamTasksServer, w *ConnectedWorker, closed []*workerv1.InFlightTask) {
	for _, t := range closed {
		s.registry.dropCarried(w, t.GetAssignmentId())
		_ = stream.Send(cancelMessage(t.GetRunId(), t.GetAssignmentId(), cancelReasonClosed))
	}
}

// gatewayID is the name of this process as a gateway, empty when it delivers for no other process.
func (s *workerService) gatewayID() string {
	if s.delivery == nil {
		return ""
	}
	return s.delivery.gatewayID
}

// takeGatewayAnswer makes one try at storing an answer that came on the stream, and gives the task's
// slot back once it is settled.
func (s *workerService) takeGatewayAnswer(ctx context.Context, workerID, projectID string, answer *taskAnswer) error {
	if err := s.storeGatewayResult(ctx, workerID, projectID, answer); err != nil {
		return err
	}
	s.registry.answered(projectID, workerID, answer.taskID)
	return nil
}

// storeGatewayResult makes one try at storing what a worker of this gateway answered. The engine that
// waits for it moves the run. It gives no slot back: a task the worker reports as finished when it
// registers takes none of the new stream's.
func (s *workerService) storeGatewayResult(ctx context.Context, workerID, projectID string, answer *taskAnswer) error {
	receipt, err := s.recordAnswer(ctx, answer.row(workerID, projectID, s.gatewayID()))
	if err != nil {
		return err
	}
	s.registry.runsOf(projectID, workerID).closed(answer.runID)
	if !receipt.Stored {
		done, err := s.answers.alone(ctx)
		if err != nil {
			return fmt.Errorf("late result: %w", err)
		}
		defer done()
		return s.keepLateAnswer(ctx, workerID, projectID, answer)
	}
	crashpoint.Hit(crashpoint.WorkersAfterResultRow)
	wakeEngines(s.notifyEngine, []string{receipt.EngineID})
	return nil
}

// endStream takes the worker out of service once its stream is over. It closes the tasks the worker got
// and did not answer. One of a claim that is under way has not been sent, and that pass declines it
// once it finds no stream, so the end of the stream waits for the pass.
func (s *workerService) endStream(w *ConnectedWorker, grace time.Duration) error {
	if s.delivery != nil {
		s.delivery.claiming.RLock()
		defer s.delivery.claiming.RUnlock()
	}
	ctx, cancel := context.WithTimeout(store.ProjectScopedContext(context.Background(), w.ProjectID), deliveryStatementTimeout)
	defer cancel()
	engines, err := s.queries.EndWorkerStream(ctx, store.WorkerStreamEnd{
		WorkerID: w.WorkerID, ProjectID: w.ProjectID, GatewayID: s.gatewayID(), Grace: grace,
		Registrations: w.names(),
	})
	if err != nil {
		return err
	}
	wakeEngines(s.notifyEngine, engines)
	return nil
}
