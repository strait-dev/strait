package workflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	// timerBatchSize is how many due timers one transaction fires.
	timerBatchSize = 500
	// timerReportTimeout bounds what a committed batch still has to report when
	// the process is asked to stop.
	timerReportTimeout = 30 * time.Second

	costGateApprovalPrefix = "costgate:"
	costGateTimeoutActor   = "system:cost-gate-timeout"
)

// TimerDriver fires the timers table. One process at a time leads: it fires what
// is due in batches, then sleeps until the next due time or until a sooner timer
// is added. A batch's rows are deleted by the transaction that applies their
// effects and advances the pipelines they settle, and every effect applies only
// to a subject still waiting, so a timer fires at least once and a second firing
// changes nothing. A timer that keeps failing ends as a dead letter.
type TimerDriver struct {
	queries    *store.Queries
	callback   *StepCallback
	sessionURL string
	logger     *slog.Logger
	batch      int
}

// NewTimerDriver returns a driver that hands finished steps to callback.
// sessionURL must reach PostgreSQL without a transaction-mode pooler: the leader
// holds its lock and listens on one session there.
func NewTimerDriver(queries *store.Queries, callback *StepCallback, sessionURL string, logger *slog.Logger) *TimerDriver {
	if logger == nil {
		logger = slog.Default()
	}
	return &TimerDriver{queries: queries, callback: callback, sessionURL: sessionURL, logger: logger, batch: timerBatchSize}
}

// Run leads when it can and fires timers until ctx ends.
func (d *TimerDriver) Run(ctx context.Context) {
	for ctx.Err() == nil {
		session, leader, err := store.LeadTimers(ctx, d.sessionURL)
		if err != nil && ctx.Err() == nil {
			d.logger.Warn("timer leadership failed", "error", err)
		}
		if leader {
			d.lead(ctx, session)
			if err := session.Close(ctx); err != nil {
				d.logger.Warn("timer session close failed", "error", err)
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(store.TimerIdleInterval):
		}
	}
}

// lead fires until ctx ends or the leader's session is lost.
func (d *TimerDriver) lead(ctx context.Context, session *store.TimerSession) {
	for ctx.Err() == nil {
		// A leader that fires without pause sends nothing on its own session.
		if err := session.Keepalive(ctx); err != nil {
			if ctx.Err() == nil {
				d.logger.Warn("timer session lost", "error", err)
			}
			return
		}
		taken, err := d.FireDue(ctx)
		if err != nil && ctx.Err() == nil {
			d.logger.Error("firing timers failed", "error", err)
		}
		if err == nil && taken >= d.batch {
			continue
		}
		wait := store.TimerIdleInterval
		if err == nil {
			delay, ok, nextErr := d.queries.NextTimerDelay(ctx)
			switch {
			case nextErr != nil:
				d.logger.Warn("reading the next timer failed", "error", nextErr)
			case ok && delay <= 0:
				continue
			case ok:
				wait = min(wait, delay)
			}
		}
		if err := session.Wait(ctx, wait); err != nil {
			if ctx.Err() == nil {
				d.logger.Warn("timer session lost", "error", err)
			}
			return
		}
	}
}

// FireDue fires one batch of due timers and returns how many it took. When the
// batch's transaction fails, each of its timers is fired alone, so one that
// cannot be applied delays only itself.
func (d *TimerDriver) FireDue(ctx context.Context) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "workflow.FireDueTimers")
	defer span.End()

	var taken []store.Timer
	err := d.fire(ctx, func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
		var err error
		taken, err = q.TakeDueTimers(ctx, d.batch)
		return taken, err
	})
	if err == nil {
		if len(taken) > 0 {
			workflowMetrics.timerBatch.Record(ctx, int64(len(taken)))
		}
		return len(taken), nil
	}
	if len(taken) == 0 || ctx.Err() != nil {
		return 0, fmt.Errorf("fire due timers: %w", err)
	}
	d.logger.Warn("timer batch failed, firing one at a time", "timers", len(taken), "error", err)
	for _, timer := range taken {
		if ctx.Err() != nil {
			break
		}
		d.fireOne(ctx, timer)
	}
	return len(taken), nil
}

// fire takes timers and applies them in one transaction, then reports them.
func (d *TimerDriver) fire(ctx context.Context, take func(context.Context, *store.Queries) ([]store.Timer, error)) error {
	var taken []store.Timer
	var fired firedTimers
	var pending *effects
	err := runTransaction(ctx, d.queries, d.callback.runQueue(), func(ctx context.Context, q *store.Queries) error {
		// This runs again after a serialization failure or an unprepared route.
		fired, pending = firedTimers{}, &effects{}
		var err error
		if taken, err = take(ctx, q); err != nil || len(taken) == 0 {
			return err
		}
		if err := q.LockWorkflowRunsOfTimers(ctx, taken); err != nil {
			return err
		}
		if err := d.apply(ctx, q, taken, &fired); err != nil {
			return err
		}
		bound, err := d.callback.bind(ctx, q, pending)
		if err != nil {
			return err
		}
		if err := d.advance(ctx, q, bound, &fired); err != nil {
			return err
		}
		crashpoint.Hit(crashpoint.TimersBeforeCommit)
		return nil
	})
	if err != nil {
		return err
	}
	// The batch is committed, so a stopping process still reports it.
	report, cancel := context.WithTimeout(context.WithoutCancel(ctx), timerReportTimeout)
	defer cancel()
	d.recordFired(report, taken)
	pending.flush(report)
	d.report(report, &fired)
	return nil
}

func (d *TimerDriver) fireOne(ctx context.Context, due store.Timer) {
	err := d.fire(ctx, func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
		timer, ok, err := q.TakeTimer(ctx, due.Kind, due.SubjectID)
		if err != nil || !ok {
			return nil, err
		}
		return []store.Timer{timer}, nil
	})
	if err == nil {
		return
	}
	if ctx.Err() != nil {
		return
	}
	d.failed(ctx, due, err)
}

// failed delays a timer that could not be applied, or makes it a dead letter
// when its last retry is used up.
func (d *TimerDriver) failed(ctx context.Context, due store.Timer, cause error) {
	failures, delay := retryAfter(due.Attempts, cause)
	d.logger.Error("firing timer failed", "kind", due.Kind, "subject_id", due.SubjectID,
		"project_id", due.ProjectID, "attempt", due.Attempts+failures, "error", cause)
	kind := attribute.String("kind", string(due.Kind))
	workflowMetrics.timersFired.Add(ctx, 1, metric.WithAttributes(kind, attribute.String("outcome", "error")))
	if due.Attempts+failures <= maxRetries {
		if err := d.queries.DelayTimer(ctx, due.Kind, due.SubjectID, failures, cause.Error(), delay); err != nil {
			d.logger.Error("delaying failed timer", "kind", due.Kind, "subject_id", due.SubjectID, "error", err)
		}
		return
	}
	letter, err := d.queries.DeadLetterTimer(ctx, due.Kind, due.SubjectID, cause.Error())
	if err != nil {
		d.logger.Error("dead lettering failed timer", "kind", due.Kind, "subject_id", due.SubjectID, "error", err)
		return
	}
	if letter == nil {
		return
	}
	workflowMetrics.deadLetters.Add(ctx, 1, metric.WithAttributes(kind))
	d.logger.Error("workflow event moved to the dead letters", "dead_letter_id", letter.ID, "kind", letter.Kind,
		"subject_id", letter.SubjectID, "project_id", letter.ProjectID, "workflow_run_id", letter.WorkflowRunID,
		"attempts", letter.Attempts)
}

func (d *TimerDriver) recordFired(ctx context.Context, taken []store.Timer) {
	for _, timer := range taken {
		kind := attribute.String("kind", string(timer.Kind))
		workflowMetrics.timerLag.Record(ctx, timer.Lag.Seconds(), metric.WithAttributes(kind))
		workflowMetrics.timersFired.Add(ctx, 1, metric.WithAttributes(kind, attribute.String("outcome", "fired")))
	}
}

// firedTimers is what the effects of a batch settled.
type firedTimers struct {
	sleeps       []domain.EventTrigger
	timedOutWait []domain.EventTrigger
	approvals    []domain.WorkflowStepApproval
	autoApprove  []store.Timer
	runs         []domain.JobRun
	workflows    []timedOutWorkflow
	stepAdvances []string
}

type timedOutWorkflow struct {
	run  domain.WorkflowRun
	from domain.WorkflowRunStatus
}

// apply runs the effects of taken on q, the transaction that deleted them.
func (d *TimerDriver) apply(ctx context.Context, q *store.Queries, taken []store.Timer, fired *firedTimers) error {
	subjects := make(map[store.TimerKind][]string, len(taken))
	var costGates []store.Timer
	for _, timer := range taken {
		if timer.Kind == store.TimerApprovalTimeout && strings.HasPrefix(timer.SubjectID, costGateApprovalPrefix) {
			costGates = append(costGates, timer)
			continue
		}
		subjects[timer.Kind] = append(subjects[timer.Kind], timer.SubjectID)
	}
	// A fixed order keeps two transactions from taking the same rows crosswise.
	for _, ids := range subjects {
		slices.Sort(ids)
	}

	fired.stepAdvances = subjects[store.TimerStepAdvance]

	var err error
	if ids := subjects[store.TimerSleep]; len(ids) > 0 {
		if fired.sleeps, err = q.FinishSleeps(ctx, ids); err != nil {
			return err
		}
	}
	for _, timer := range costGates {
		if err := d.expireCostGate(ctx, q, timer, fired, subjects); err != nil {
			return err
		}
	}
	if ids := subjects[store.TimerApprovalTimeout]; len(ids) > 0 {
		if fired.approvals, err = q.TimeOutApprovals(ctx, ids); err != nil {
			return err
		}
	}
	if ids := subjects[store.TimerEventTimeout]; len(ids) > 0 {
		if err := d.timeOutWaits(ctx, q, ids, fired); err != nil {
			return err
		}
	}
	if ids := subjects[store.TimerRunDeadline]; len(ids) > 0 {
		if err := d.timeOutRuns(ctx, q, ids, fired); err != nil {
			return err
		}
	}
	for _, id := range subjects[store.TimerWorkflowTimeout] {
		if err := d.timeOutWorkflow(ctx, q, id, fired); err != nil {
			return err
		}
	}
	return nil
}

func (d *TimerDriver) timeOutWaits(ctx context.Context, q *store.Queries, ids []string, fired *firedTimers) error {
	if err := q.LockRunsOfEventWaits(ctx, ids); err != nil {
		return err
	}
	triggers, err := q.TimeOutEventWaits(ctx, ids)
	if err != nil {
		return err
	}
	fired.timedOutWait = triggers
	for _, trigger := range triggers {
		if trigger.SourceType != domain.EventSourceJobRun || trigger.JobRunID == "" {
			continue
		}
		run, err := q.GetRun(ctx, trigger.JobRunID)
		if errors.Is(err, store.ErrRunNotFound) {
			continue
		}
		if err != nil {
			return fmt.Errorf("load waiting run: %w", err)
		}
		// Only a run the wait still holds is ended: one that was queued or claimed
		// again has moved on.
		if run.Status != domain.RunStateWaiting && run.Status != domain.RunStatePaused {
			continue
		}
		now := time.Now()
		crashpoint.Hit(crashpoint.TimersBeforeWaitedRunTimeout)
		if err := q.UpdateRunStatus(ctx, run.ID, run.Status, domain.RunStateTimedOut, map[string]any{
			"finished_at": now,
			"error":       "event trigger timed out",
		}); err != nil {
			return fmt.Errorf("time out waiting run: %w", err)
		}
		run.Status, run.FinishedAt = domain.RunStateTimedOut, &now
		fired.runs = append(fired.runs, *run)
	}
	return nil
}

// expireCostGate approves a cost gate whose step says to approve on timeout, and
// otherwise leaves it to time out with the other approvals.
func (d *TimerDriver) expireCostGate(ctx context.Context, q *store.Queries, timer store.Timer, fired *firedTimers, subjects map[store.TimerKind][]string) error {
	stepRunID := strings.TrimPrefix(timer.SubjectID, costGateApprovalPrefix)
	action, err := q.GetCostGateDefaultAction(ctx, stepRunID)
	if err != nil {
		return fmt.Errorf("cost gate default action: %w", err)
	}
	if action == "approve" {
		fired.autoApprove = append(fired.autoApprove, timer)
		return nil
	}
	subjects[store.TimerApprovalTimeout] = append(subjects[store.TimerApprovalTimeout], timer.SubjectID)
	return nil
}

// timeOutRuns ends the runs whose run timeout passed, wherever they wait: queued
// between attempts, running, waiting or paused. A run that leaves the state read
// here fails the batch, so its timer stays and finds it again.
func (d *TimerDriver) timeOutRuns(ctx context.Context, q *store.Queries, ids []string, fired *firedTimers) error {
	runs, err := q.GetRunsByIDs(ctx, ids)
	if err != nil {
		return fmt.Errorf("load runs past their timeout: %w", err)
	}
	now := time.Now()
	var moves []store.RunMove
	var parents []string
	var ending []*domain.JobRun
	for _, id := range ids {
		run, ok := runs[id]
		if !ok {
			continue
		}
		switch run.Status {
		case domain.RunStateQueued, domain.RunStateRunning, domain.RunStateWaiting, domain.RunStatePaused:
		default:
			continue
		}
		move := store.RunMove{
			RunID: run.ID, From: run.Status, To: domain.RunStateTimedOut,
			Fields: map[string]any{"finished_at": now, "next_retry_at": nil, "error": "run timeout exceeded"},
		}
		// The executor watches the same deadline and charges the run when it ends it
		// first, so a running run owes the same cost whichever of the two wins.
		if run.Status == domain.RunStateRunning {
			move.CostOwed = store.FlatRunCostOwed(run.ExecutionMode)
		}
		moves = append(moves, move)
		parents = append(parents, run.ID)
		ending = append(ending, run)
	}
	if len(moves) == 0 {
		return nil
	}
	results, err := q.MoveRuns(ctx, moves)
	if err == nil {
		err = errors.Join(results...)
	}
	if err != nil {
		return fmt.Errorf("time out runs: %w", err)
	}
	if _, err := q.CancelDescendantsOfRuns(ctx, parents, now, "parent run timed out"); err != nil {
		return fmt.Errorf("cancel children of timed out runs: %w", err)
	}
	for _, run := range ending {
		d.logger.Warn("run timed out", "run_id", run.ID, "job_id", run.JobID, "from_status", run.Status)
		run.Status, run.FinishedAt = domain.RunStateTimedOut, &now
		fired.runs = append(fired.runs, *run)
	}
	return nil
}

func (d *TimerDriver) timeOutWorkflow(ctx context.Context, q *store.Queries, workflowRunID string, fired *firedTimers) error {
	run, err := q.GetWorkflowRun(ctx, workflowRunID)
	if errors.Is(err, store.ErrWorkflowRunNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load pipeline run past its timeout: %w", err)
	}
	if run.Status != domain.WfStatusRunning && run.Status != domain.WfStatusPaused {
		return nil
	}
	scope, err := projectScopeOf(run.ProjectID)
	if err != nil {
		return err
	}
	from, now := run.Status, time.Now()
	if err := q.UpdateWorkflowRunStatusScoped(ctx, scope, run.ID, from, domain.WfStatusTimedOut, map[string]any{
		"finished_at": now,
		"error":       "workflow timed out",
	}); err != nil {
		return fmt.Errorf("time out pipeline run: %w", err)
	}
	if _, err := q.CancelNonTerminalStepRunsScoped(ctx, scope, run.ID, now, "workflow timed out"); err != nil {
		return fmt.Errorf("cancel steps of a timed out pipeline run: %w", err)
	}
	if _, err := q.CancelJobRunsByWorkflowRunScoped(ctx, scope, run.ID, now, "workflow timed out"); err != nil {
		return fmt.Errorf("cancel runs of a timed out pipeline run: %w", err)
	}
	if _, err := q.CancelEventTriggersByWorkflowRun(ctx, run.ID); err != nil {
		return fmt.Errorf("cancel waits of a timed out pipeline run: %w", err)
	}
	run.Status, run.FinishedAt = domain.WfStatusTimedOut, &now
	fired.workflows = append(fired.workflows, timedOutWorkflow{run: *run, from: from})
	return nil
}

// advance moves the pipelines whose steps and runs the batch ended, in the
// batch's transaction.
func (d *TimerDriver) advance(ctx context.Context, q *store.Queries, callback *StepCallback, fired *firedTimers) error {
	var ended []string
	for i := range fired.sleeps {
		if trigger := &fired.sleeps[i]; trigger.WorkflowRunID != "" && trigger.WorkflowStepRunID != "" {
			ended = append(ended, trigger.WorkflowStepRunID)
		}
	}
	for i := range fired.timedOutWait {
		trigger := &fired.timedOutWait[i]
		if trigger.SourceType == domain.EventSourceWorkflowStep && trigger.WorkflowRunID != "" && trigger.WorkflowStepRunID != "" {
			ended = append(ended, trigger.WorkflowStepRunID)
		}
	}
	for i := range fired.approvals {
		ended = append(ended, fired.approvals[i].WorkflowStepRunID)
	}
	if err := callback.advanceEndedSteps(ctx, ended); err != nil {
		return fmt.Errorf("advance ended steps: %w", err)
	}
	for _, stepRunID := range fired.stepAdvances {
		if err := retryStepAdvance(ctx, q, callback, stepRunID); err != nil {
			return fmt.Errorf("advance step again: %w", err)
		}
	}
	for _, timer := range fired.autoApprove {
		if err := approveCostGate(ctx, callback, strings.TrimPrefix(timer.SubjectID, costGateApprovalPrefix)); err != nil {
			return fmt.Errorf("auto-approve cost gate on timeout: %w", err)
		}
	}
	for i := range fired.runs {
		if err := callback.OnJobRunTerminal(ctx, &fired.runs[i]); err != nil {
			return fmt.Errorf("advance pipeline after run timeout: %w", err)
		}
	}
	for i := range fired.workflows {
		timedOut := &fired.workflows[i]
		projectID := timedOut.run.ProjectID
		callback.after(ctx, func(ctx context.Context) { recordWorkflowActiveRunDelta(ctx, projectID, -1) })
		if err := callback.propagateToParent(ctx, &timedOut.run, nil); err != nil {
			return fmt.Errorf("propagate pipeline timeout to its parent: %w", err)
		}
	}
	return nil
}

// report tells the world about the waits and approvals a committed batch ended.
func (d *TimerDriver) report(ctx context.Context, fired *firedTimers) {
	now := time.Now()
	for i := range fired.sleeps {
		d.recordWait(ctx, &fired.sleeps[i], now)
	}
	for i := range fired.timedOutWait {
		d.recordWait(ctx, &fired.timedOutWait[i], now)
	}
	for i := range fired.approvals {
		d.approvalExpired(ctx, &fired.approvals[i], now)
	}
}

// recordWait reports a wait that a timer ended: a sleep that is over, or a wait
// that timed out.
func (d *TimerDriver) recordWait(ctx context.Context, trigger *domain.EventTrigger, now time.Time) {
	waited := now.Sub(trigger.RequestedAt)
	if d.callback.metrics == nil {
		return
	}
	attrs := []attribute.KeyValue{attribute.String("source_type", trigger.SourceType)}
	if trigger.Status == domain.EventTriggerStatusTimedOut {
		d.callback.metrics.EventTriggersTimedOut.Add(ctx, 1, metric.WithAttributes(attrs...))
	} else {
		attrs = append(attrs, attribute.String("trigger_type", trigger.TriggerType))
	}
	d.callback.metrics.EventTriggerWaitDuration.Record(ctx, waited.Seconds(), metric.WithAttributes(attrs...))
}

func (d *TimerDriver) approvalExpired(ctx context.Context, approval *domain.WorkflowStepApproval, now time.Time) {
	run, err := d.queries.GetWorkflowRun(ctx, approval.WorkflowRunID)
	if err != nil {
		d.logger.Warn("failed to get pipeline run for approval notification", "workflow_run_id", approval.WorkflowRunID, "error", err)
	} else {
		d.callback.engine.enqueueApprovalNotification(ctx, run.ProjectID, domain.NotificationEventApprovalExpired, map[string]any{
			"approval_id":     approval.ID,
			"workflow_run_id": approval.WorkflowRunID,
			"workflow_id":     run.WorkflowID,
			"step_run_id":     approval.WorkflowStepRunID,
			"expired_at":      now,
		})
	}
}

// approveCostGate does nothing for a gate somebody already decided.
func approveCostGate(ctx context.Context, callback *StepCallback, stepRunID string) error {
	approval, err := callback.store.GetWorkflowStepApprovalByStepRunID(ctx, stepRunID)
	if err != nil || approval == nil || approval.Status != domain.ApprovalStatusPending {
		return err
	}
	stepRun, err := callback.store.GetWorkflowStepRun(ctx, stepRunID)
	if err != nil || stepRun == nil || stepRun.Status.IsTerminal() {
		return err
	}
	return callback.ApproveStep(ctx, stepRun.WorkflowRunID, stepRun.StepRef, costGateTimeoutActor)
}
