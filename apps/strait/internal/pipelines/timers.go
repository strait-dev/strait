package pipelines

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
)

const (
	// timerBatchSize is how many due timers one transaction fires.
	timerBatchSize = 500
	// timerReportTimeout bounds what a committed batch still has to report when
	// the process is asked to stop.
	timerReportTimeout = 30 * time.Second
	// unhandledTimersInterval is how often the leader looks for due timers of a
	// kind it does not know.
	unhandledTimersInterval = time.Minute

	// pipelineTimedOut is the error of a pipeline run whose deadline passed.
	pipelineTimedOut = "pipeline timed out"
)

// timerKinds are the kinds apply knows. A timer that is of neither these nor the
// kinds of an owner stays in the table and is reported: a process of an older version must not drop the timers of
// a newer one.
var timerKinds = []store.TimerKind{
	store.TimerSleep, store.TimerEventTimeout, store.TimerEventDelivery, store.TimerEventMatch,
	store.TimerRunDeadline, store.TimerPipelineTimeout, store.TimerStepAdvance,
	store.TimerUndo,
}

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
	owners     []TimerOwner
	// kinds are every kind the driver or an owner fires.
	kinds []store.TimerKind
	// waitEnded, when set, hears of every event wait that ended, after the commit.
	waitEnded func(context.Context, *domain.EventTrigger)
}

// TakeTimers takes timers out of the table in the transaction q is bound to.
type TakeTimers func(ctx context.Context, q *store.Queries) ([]store.Timer, error)

// TimerOwner is a module whose timers the driver fires beside its own. The driver
// decides when, and what happens to a timer that fails; the owner brings the
// transaction, so its locks keep their own order.
type TimerOwner interface {
	// TimerKinds are the kinds the owner fires.
	TimerKinds() []store.TimerKind
	// FireTaken calls take and applies what it returns in one transaction. It
	// returns the timers of the last try, also with an error.
	FireTaken(ctx context.Context, take func(context.Context, *store.Queries) ([]store.Timer, error)) ([]store.Timer, error)
}

// jobsEnder is an owner that ends job runs no callback is told of, such as by a cancel. It tells released of their
// jobs once the transaction has committed, so that the runs that wait for one of them go on.
type jobsEnder interface {
	OnJobsEnded(released func(ctx context.Context, jobIDs ...string))
}

// NewTimerDriver returns a driver that hands finished steps to callback.
// sessionURL must reach PostgreSQL without a transaction-mode pooler: the leader
// holds its lock and listens on one session there.
func NewTimerDriver(
	queries *store.Queries, callback *StepCallback, sessionURL string, logger *slog.Logger, owners ...TimerOwner,
) *TimerDriver {
	if logger == nil {
		logger = slog.Default()
	}
	kinds := slices.Clone(timerKinds)
	for _, owner := range owners {
		kinds = append(kinds, owner.TimerKinds()...)
		if ender, ok := owner.(jobsEnder); ok && callback != nil {
			ender.OnJobsEnded(callback.ReleaseDependents)
		}
	}
	return &TimerDriver{
		queries: queries, callback: callback, sessionURL: sessionURL, logger: logger, batch: timerBatchSize,
		owners: slices.Clone(owners), kinds: kinds,
	}
}

// OnWaitEnded makes the driver tell listen of every event wait that an event or its timeout ended,
// once that is committed. A process that dies in between tells nobody.
func (d *TimerDriver) OnWaitEnded(listen func(context.Context, *domain.EventTrigger)) *TimerDriver {
	d.waitEnded = listen
	return d
}

// Run leads when it can and fires timers until ctx ends.
func (d *TimerDriver) Run(ctx context.Context) {
	timer := time.NewTimer(0)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()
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
		timer.Reset(store.TimerIdleInterval)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
}

// FireDue fires one batch of due timers, and one of each owner that has some, and
// returns how many it took. When the transaction of a batch fails, the batch is
// fired in halves until the timer that cannot be applied stands alone, so it
// delays only itself.
func (d *TimerDriver) FireDue(ctx context.Context) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "pipeline.FireDueTimers")
	defer span.End()

	total, err := d.fireBatch(ctx, timerKinds, d.fire)
	for _, owner := range d.owners {
		taken, ownerErr := d.fireOwned(ctx, owner)
		total, err = total+taken, errors.Join(err, ownerErr)
	}
	return total, err
}

// ReportUnhandled logs and counts the due timers of a kind this process does not
// know. They stay in the table until a process that knows them leads.
func (d *TimerDriver) ReportUnhandled(ctx context.Context) error {
	found, err := d.queries.ListUnhandledTimers(ctx, d.kinds)
	if err != nil {
		return err
	}
	var total int64
	for _, timers := range found {
		total += timers.Count
		d.logger.Error("due timers have a kind this process does not know and stay", "kind", timers.Kind,
			"timers", timers.Count, "oldest_overdue", timers.Oldest)
	}
	pipelineMetrics.unhandledTimers.Record(ctx, total)
	return nil
}

// fireOwned fires a batch of owner. An owner with nothing due costs one read.
func (d *TimerDriver) fireOwned(ctx context.Context, owner TimerOwner) (int, error) {
	kinds := owner.TimerKinds()
	delay, waits, err := d.queries.NextTimerDelay(ctx, kinds)
	if err != nil || !waits || delay > 0 {
		return 0, err
	}
	return d.fireBatch(ctx, kinds, func(ctx context.Context, take TakeTimers) error {
		taken, err := owner.FireTaken(ctx, take)
		if err == nil {
			d.recordFired(context.WithoutCancel(ctx), taken)
		}
		return err
	})
}

// firing takes timers and applies them in one transaction.
type firing func(ctx context.Context, take TakeTimers) error

func (d *TimerDriver) fireBatch(ctx context.Context, kinds []store.TimerKind, fire firing) (int, error) {
	var taken []store.Timer
	err := fire(ctx, func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
		var err error
		taken, err = q.TakeDueTimers(ctx, kinds, d.batch)
		return taken, err
	})
	if err == nil {
		if len(taken) > 0 {
			pipelineMetrics.timerBatch.Record(ctx, int64(len(taken)))
		}
		return len(taken), nil
	}
	if len(taken) == 0 || ctx.Err() != nil {
		return 0, fmt.Errorf("fire due timers: %w", err)
	}
	d.fireApart(ctx, fire, taken, err)
	return len(taken), nil
}

// fireApart handles timers whose transaction failed with cause: it halves them
// until a timer that was refused stands alone. One such timer among n costs
// about 2 log n transactions and not n. A timer alone is fired once more before
// the failure counts, because what failed it may be a write that raced it.
func (d *TimerDriver) fireApart(ctx context.Context, fire firing, timers []store.Timer, cause error) {
	if len(timers) == 1 {
		if err := fireNamed(ctx, fire, timers); err != nil && ctx.Err() == nil {
			d.failed(ctx, timers[0], err)
		}
		return
	}
	d.logger.Warn("timer batch failed, firing it in halves", "timers", len(timers), "error", cause)
	half := len(timers) / 2
	for _, part := range [][]store.Timer{timers[:half], timers[half:]} {
		err := fireNamed(ctx, fire, part)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			d.fireApart(ctx, fire, part, err)
		}
	}
}

func fireNamed(ctx context.Context, fire firing, timers []store.Timer) error {
	return fire(ctx, func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
		return q.TakeTimers(ctx, timers)
	})
}

// lead fires until ctx ends or the leader's session is lost.
//
//nolint:cyclop,gocognit,gocyclo // The timer leader loop holds the session lock; it stays whole.
func (d *TimerDriver) lead(ctx context.Context, session *store.TimerSession) {
	var looked time.Time
	for ctx.Err() == nil {
		// A leader that fires without pause sends nothing on its own session.
		if err := session.Keepalive(ctx); err != nil {
			if ctx.Err() == nil {
				d.logger.Warn("timer session lost", "error", err)
			}
			return
		}
		if time.Since(looked) >= unhandledTimersInterval {
			looked = time.Now()
			if err := d.ReportUnhandled(ctx); err != nil && ctx.Err() == nil {
				d.logger.Warn("looking for unhandled timers failed", "error", err)
			}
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
			delay, ok, nextErr := d.queries.NextTimerDelay(ctx, d.kinds)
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

// fire takes timers and applies them in one transaction, then reports them.
func (d *TimerDriver) fire(ctx context.Context, take TakeTimers) error {
	var taken []store.Timer
	var fired firedTimers
	var pending *effects
	values := d.callback.valueSession()
	err := runTransaction(ctx, d.queries, d.callback.runQueue(), values, func(ctx context.Context, q *store.Queries) error {
		// This runs again after a serialization failure or an unprepared route.
		fired, pending = firedTimers{}, &effects{}
		var err error
		if taken, err = take(ctx, q); err != nil || len(taken) == 0 {
			return err
		}
		// A batch that needs large values is fired in halves: what one timer waits for delays no other.
		values.together = len(taken) > 1
		wakes, err := d.wakesOf(ctx, q, taken)
		if err != nil {
			return err
		}
		if err := q.LockPipelineRunsOfTimers(ctx, slices.Concat(taken, wakes.timers())); err != nil {
			return err
		}
		if err := d.apply(ctx, q, taken, &wakes, &fired); err != nil {
			return err
		}
		return d.settle(ctx, q, &fired, transition{effects: pending, queries: q, values: values})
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

// settle moves what the timers settled: the job runs back to the queue and the pipelines on. It is
// the last of the transaction.
func (d *TimerDriver) settle(ctx context.Context, q *store.Queries, fired *firedTimers, in transition) error {
	bound, err := d.callback.bind(ctx, q, in)
	if err != nil {
		return err
	}
	if len(fired.records) > 0 {
		in.effects.appender, in.effects.audit = q, append(in.effects.audit, fired.records...)
	}
	if err := d.announceQueued(ctx, q, bound, fired.queued); err != nil {
		return err
	}
	if err := d.advance(ctx, q, bound, fired); err != nil {
		return err
	}
	if err := in.effects.beforeCommit(ctx); err != nil {
		return err
	}
	crashpoint.Hit(crashpoint.TimersBeforeCommit)
	return nil
}

// failed delays a timer that could not be applied, or makes it a dead letter
// when its last retry is used up. Dead letters are about pipelines, so the timer
// of an owner is delayed for as long as it fails.
func (d *TimerDriver) failed(ctx context.Context, due store.Timer, cause error) {
	failures, delay := retryAfter(due.Attempts, cause)
	d.logger.Error("firing timer failed", "kind", due.Kind, "subject_id", due.SubjectID,
		"project_id", due.ProjectID, "attempt", due.Attempts+failures, "error", cause)
	kind := attribute.String("kind", string(due.Kind))
	pipelineMetrics.timersFired.Add(ctx, 1, metric.WithAttributes(kind, attribute.String("outcome", "error")))
	delivery := due.Kind == store.TimerEventDelivery
	if delivery {
		// The next try gives each wait a timer of its own. The event is never given up.
		failures = max(failures, 1)
	}
	if delivery || due.Attempts+failures <= maxRetries || !slices.Contains(timerKinds, due.Kind) {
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
	pipelineMetrics.deadLetters.Add(ctx, 1, metric.WithAttributes(kind))
	d.logger.Error("pipeline event moved to the dead letters", "dead_letter_id", letter.ID, "kind", letter.Kind,
		"subject_id", letter.SubjectID, "project_id", letter.ProjectID, "pipeline_run_id", letter.PipelineRunID,
		"attempts", letter.Attempts)
}

func (d *TimerDriver) recordFired(ctx context.Context, taken []store.Timer) {
	for _, timer := range taken {
		kind := attribute.String("kind", string(timer.Kind))
		pipelineMetrics.timerLag.Record(ctx, timer.Lag.Seconds(), metric.WithAttributes(kind))
		pipelineMetrics.timersFired.Add(ctx, 1, metric.WithAttributes(kind, attribute.String("outcome", "fired")))
	}
}

// firedTimers is what the effects of a batch settled.
type firedTimers struct {
	sleeps       []domain.EventTrigger
	timedOutWait []domain.EventTrigger
	// received are the waits an event ended, and queued the job runs among them.
	received []domain.EventTrigger
	queued   []string
	runs     []domain.JobRun
	// jobsBelow are the jobs of the runs canceled below them, whose dependents may go on.
	jobsBelow []string
	// records are the Record entries of the runs among them that have one, appended last.
	records      []*domain.AuditEvent
	pipelines    []closedRun
	stepAdvances []string
	undos        []string
}

// apply runs the effects of taken on q, the transaction that deleted them.
func (d *TimerDriver) apply(ctx context.Context, q *store.Queries, taken []store.Timer, wakes *eventWakes, fired *firedTimers) error {
	subjects := make(map[store.TimerKind][]string, len(taken))
	for _, timer := range taken {
		subjects[timer.Kind] = append(subjects[timer.Kind], timer.SubjectID)
	}
	// A fixed order keeps two transactions from taking the same rows crosswise.
	for _, ids := range subjects {
		slices.Sort(ids)
	}

	fired.stepAdvances = subjects[store.TimerStepAdvance]
	fired.undos = subjects[store.TimerUndo]

	var err error
	if ids := subjects[store.TimerSleep]; len(ids) > 0 {
		if fired.sleeps, err = q.FinishSleeps(ctx, ids); err != nil {
			return err
		}
	}
	if err := d.matchEvents(ctx, q, wakes, fired); err != nil {
		return err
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
	for _, id := range subjects[store.TimerPipelineTimeout] {
		if err := d.timeOutPipeline(ctx, q, id, fired); err != nil {
			return err
		}
	}
	return nil
}

func (d *TimerDriver) timeOutWaits(ctx context.Context, q *store.Queries, ids []string, fired *firedTimers) error {
	triggers, err := q.TimeOutEventWaits(ctx, ids)
	if err != nil {
		return err
	}
	fired.timedOutWait = triggers
	waiting := map[string][]string{}
	for i := range triggers {
		if trigger := &triggers[i]; trigger.SourceType == domain.EventSourceJobRun && trigger.JobRunID != "" {
			waiting[trigger.ProjectID] = append(waiting[trigger.ProjectID], trigger.JobRunID)
		}
	}
	projects := lo.Keys(waiting)
	slices.Sort(projects)
	now := time.Now()
	for _, project := range projects {
		ended, err := timeOutWaitingRuns(ctx, q, project, waiting[project], now)
		if err != nil {
			return err
		}
		fired.runs = append(fired.runs, ended...)
	}
	parents := lo.Map(fired.runs, func(run domain.JobRun, _ int) string { return run.ID })
	below, err := q.CancelDescendantsOfRuns(ctx, parents, now, reasonParentTimedOut)
	if err != nil {
		return fmt.Errorf("cancel children of runs whose wait timed out: %w", err)
	}
	fired.jobsBelow = append(fired.jobsBelow, below.JobIDs...)
	return nil
}

// timeOutWaitingRuns ends the runs of one project that their timed out waits still hold, and returns them. Runs that
// were queued or claimed again have moved on.
func timeOutWaitingRuns(ctx context.Context, q *store.Queries, project string, ids []string, now time.Time) ([]domain.JobRun, error) {
	scope, err := projectScopeOf(project)
	if err != nil {
		return nil, err
	}
	ids = lo.Uniq(ids)
	slices.Sort(ids)
	// The runs and those below them are locked before the first one moves (specs/lockorder, CancelLocksTreeFirst).
	if err := q.LockRunTreesScoped(ctx, scope, ids); err != nil {
		return nil, fmt.Errorf("lock waiting runs: %w", err)
	}
	found, err := q.GetRunsByIDs(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("load waiting runs: %w", err)
	}
	var ended []domain.JobRun
	for _, id := range ids {
		run := found[id]
		if run == nil || run.Status != domain.RunStateWaiting && run.Status != domain.RunStatePaused {
			continue
		}
		crashpoint.Hit(crashpoint.TimersBeforeWaitedRunTimeout)
		if err := q.UpdateRunStatus(ctx, run.ID, run.Status, domain.RunStateTimedOut, map[string]any{
			fieldFinishedAt: now,
			fieldError:      "event trigger timed out",
		}); err != nil {
			return nil, fmt.Errorf("time out waiting run: %w", err)
		}
		run.Status, run.FinishedAt = domain.RunStateTimedOut, &now
		ended = append(ended, *run)
	}
	return ended, nil
}

// timeOutRuns ends the runs whose run timeout passed, wherever they wait: queued
// between attempts, running, waiting or paused. A run that leaves the state read
// here fails the batch, so its timer stays and finds it again.
//
// A worker that finds the timeout itself ends the run first and cancels the runs below it after that commit.
// The timer of such a run is still there, so it cancels what the worker left, because its cancel failed or
// because it stopped in between, and is fired again until that holds.
func (d *TimerDriver) timeOutRuns(ctx context.Context, q *store.Queries, ids []string, fired *firedTimers) error {
	runs, err := q.GetRunsByIDs(ctx, ids)
	if err != nil {
		return fmt.Errorf("load runs past their timeout: %w", err)
	}
	now := time.Now()
	ending, parents := runsPastTimeout(ids, runs)
	if len(ending) > 0 {
		moves := lo.Map(ending, func(run *domain.JobRun, _ int) store.RunMove {
			return store.RunMove{
				RunID: run.ID, From: run.Status, To: domain.RunStateTimedOut,
				Fields: store.RunFields{
					FinishedAt: store.WriteTime(now), NextRetryAt: store.ClearTime(), Error: store.WriteValue("run timeout exceeded"),
				},
			}
		})
		results, err := q.MoveRuns(ctx, moves)
		if err == nil {
			err = errors.Join(results...)
		}
		if err != nil {
			return fmt.Errorf("time out runs: %w", err)
		}
	}
	below, err := q.CancelDescendantsOfRuns(ctx, parents, now, reasonParentTimedOut)
	if err != nil {
		return fmt.Errorf("cancel children of timed out runs: %w", err)
	}
	fired.jobsBelow = append(fired.jobsBelow, below.JobIDs...)
	if fired.records, err = tellTimedOutCleanups(ctx, q, ending); err != nil {
		return err
	}
	for _, run := range ending {
		d.logger.Warn("run timed out", "run_id", run.ID, "job_id", run.JobID, "from_status", run.Status)
		run.Status, run.FinishedAt = domain.RunStateTimedOut, &now
		fired.runs = append(fired.runs, *run)
	}
	return nil
}

// runsPastTimeout picks, in the order of ids, the runs that still have to end, and the runs whose runs below are to
// be canceled: those and the ones a worker already timed out.
func runsPastTimeout(ids []string, runs map[string]*domain.JobRun) (ending []*domain.JobRun, parents []string) {
	for _, id := range ids {
		run, ok := runs[id]
		if !ok {
			continue
		}
		switch run.Status {
		case domain.RunStateQueued, domain.RunStateRunning, domain.RunStateWaiting, domain.RunStatePaused:
			ending = append(ending, run)
		case domain.RunStateTimedOut:
		default:
			continue
		}
		parents = append(parents, run.ID)
	}
	return ending, parents
}

// tellTimedOutCleanups writes the cleanup.failed event of each cleanup run among ended, and returns their Record
// entries: a cleanup run that its deadline ends left a cleanup undone (specs/workflowcleanup, Deadline).
func tellTimedOutCleanups(ctx context.Context, q *store.Queries, ended []*domain.JobRun) ([]*domain.AuditEvent, error) {
	cleanups := lo.FilterMap(ended, func(run *domain.JobRun, _ int) (string, bool) {
		return run.ID, run.TriggeredBy == store.WorkflowCleanupTrigger
	})
	return q.PublishCleanupsFailed(ctx, store.NewSystemScope("run deadlines"), cleanups)
}

func (d *TimerDriver) timeOutPipeline(ctx context.Context, q *store.Queries, pipelineRunID string, fired *firedTimers) error {
	run, err := q.GetPipelineRun(ctx, pipelineRunID)
	if errors.Is(err, store.ErrPipelineRunNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load pipeline run past its timeout: %w", err)
	}
	end := domain.PipelineRunEnd{
		Status: domain.WfStatusTimedOut,
		Error:  pipelineTimedOut,
		From:   []domain.PipelineRunStatus{domain.WfStatusRunning, domain.WfStatusPaused},
	}
	if !end.Applies(run.Status) {
		return nil
	}
	scope, err := projectScopeOf(run.ProjectID)
	if err != nil {
		return err
	}
	closed, err := closeRunTrees(ctx, q, scope, []string{run.ID}, end)
	if err != nil {
		return err
	}
	fired.pipelines = append(fired.pipelines, closed...)
	return nil
}

// advance moves the pipelines whose steps and runs the batch ended, in the
// batch's transaction.
//
//nolint:cyclop,gocognit,gocyclo // Advances the runs of fired timers in the same transaction.
func (d *TimerDriver) advance(ctx context.Context, q *store.Queries, callback *StepCallback, fired *firedTimers) error {
	var ended []string
	for i := range fired.sleeps {
		if trigger := &fired.sleeps[i]; trigger.PipelineRunID != "" && trigger.PipelineStepRunID != "" {
			ended = append(ended, trigger.PipelineStepRunID)
		}
	}
	for i := range fired.timedOutWait {
		trigger := &fired.timedOutWait[i]
		if trigger.SourceType == domain.EventSourcePipelineStep && trigger.PipelineRunID != "" && trigger.PipelineStepRunID != "" {
			ended = append(ended, trigger.PipelineStepRunID)
		}
	}
	for i := range fired.received {
		if id := fired.received[i].PipelineStepRunID; id != "" {
			ended = append(ended, id)
		}
	}
	if err := callback.advanceEndedSteps(ctx, ended); err != nil {
		return fmt.Errorf("advance ended steps: %w", err)
	}
	for _, stepRunID := range fired.stepAdvances {
		if err := retryStepAdvance(ctx, q, callback, stepRunID); err != nil {
			return fmt.Errorf("advance step again: %w", err)
		}
	}
	for i := range fired.runs {
		if err := callback.OnJobRunTerminal(ctx, &fired.runs[i]); err != nil {
			return fmt.Errorf("advance pipeline after run timeout: %w", err)
		}
	}
	callback.ReleaseDependents(ctx, fired.jobsBelow...)
	for i := range fired.pipelines {
		if err := callback.reportClosedRun(ctx, &fired.pipelines[i]); err != nil {
			return err
		}
	}
	for _, id := range fired.undos {
		if err := callback.advanceUndo(ctx, id); err != nil {
			return fmt.Errorf("undo pipeline run: %w", err)
		}
	}
	return nil
}

// report tells the world about the waits a committed batch ended.
func (d *TimerDriver) report(ctx context.Context, fired *firedTimers) {
	now := time.Now()
	for i := range fired.sleeps {
		d.recordWait(ctx, &fired.sleeps[i], now)
	}
	for i := range fired.timedOutWait {
		d.recordWait(ctx, &fired.timedOutWait[i], now)
	}
	for i := range fired.received {
		d.recordWait(ctx, &fired.received[i], now)
	}
	if d.waitEnded != nil {
		for _, waits := range [][]domain.EventTrigger{fired.timedOutWait, fired.received} {
			for i := range waits {
				d.waitEnded(ctx, &waits[i])
			}
		}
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
		if trigger.TriggerType != domain.TriggerTypeSleep {
			d.callback.metrics.EventTriggersReceived.Add(ctx, 1, metric.WithAttributes(attrs...))
		}
		attrs = append(attrs, attribute.String("trigger_type", trigger.TriggerType))
	}
	d.callback.metrics.EventTriggerWaitDuration.Record(ctx, waited.Seconds(), metric.WithAttributes(attrs...))
}
