package workflows

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/samber/lo"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
)

// WaitTimers fires the timers of workflow waits for the timer driver: sleeps that end, event waits that time out,
// stored events that may end open waits, children to start, and children that ended. One batch is one
// transaction: it takes the timers, waits until no opening on an event key is under way, locks the runs by id,
// reads their open waits again, and resolves them. A timer that fires twice, or late, finds its wait closed and
// changes nothing (specs/workflowwait).
type WaitTimers struct {
	queries *store.Queries
	filter  EventFilter
	logger  *slog.Logger
	// admit holds the run limits of the child of an invoke; nil starts every child.
	admit store.WorkflowChildAdmit
	// meter counts the children that start; nil counts none.
	meter store.WorkflowChildMeter
}

// NewWaitTimers returns the owner of the timers of workflow waits. filter evaluates the filters of event waits;
// nil fits only waits without a filter.
func NewWaitTimers(queries *store.Queries, filter EventFilter, logger *slog.Logger) *WaitTimers {
	if logger == nil {
		logger = slog.Default()
	}
	return &WaitTimers{queries: queries, filter: filter, logger: logger}
}

// AdmitChildren sets the run limits a child of an invoke must pass, as the trigger of a run does (decision of the
// founder, 2026-12-15). It is called before the timers fire.
func (w *WaitTimers) AdmitChildren(admit store.WorkflowChildAdmit) *WaitTimers {
	w.admit = admit
	return w
}

// CountChildren sets the meter that counts a child of an invoke as a run of its project, as a trigger counts its
// run, and holds the project's daily and monthly run limits. It is called before the timers fire.
func (w *WaitTimers) CountChildren(meter store.WorkflowChildMeter) *WaitTimers {
	w.meter = meter
	return w
}

// TimerKinds are the kinds FireTaken fires.
func (w *WaitTimers) TimerKinds() []store.TimerKind {
	return []store.TimerKind{
		store.TimerWorkflowWait, store.TimerWorkflowEvent, store.TimerWorkflowInvoke, store.TimerWorkflowChild,
	}
}

// FireTaken takes timers and applies them in one transaction. It returns the timers of the last try, also with an
// error, so the driver can tell which of them failed.
func (w *WaitTimers) FireTaken(ctx context.Context, take func(context.Context, *store.Queries) ([]store.Timer, error)) ([]store.Timer, error) {
	ctx = store.PlatformContext(ctx, store.PlatformScheduler)
	var taken []store.Timer
	err := w.queries.RunInTx(ctx, func(ctx context.Context, q *store.Queries) error {
		var err error
		if taken, err = take(ctx, q); err != nil || len(taken) == 0 {
			return err
		}
		return w.fireWaitTimers(ctx, q, taken)
	})
	return taken, err
}

// waitBatch is what one batch of timers asks for.
type waitBatch struct {
	due      []string
	invokes  []dueInvoke
	children []store.WorkflowChildRef
	events   []string
	afters   []string
	// runs are every run the batch may resolve, and keys the event keys each of them may take an event on.
	runs []string
	keys map[string][]string
	// filter evaluates the filters of event waits.
	filter EventFilter
	// admit holds the run limits of children, and meter counts them.
	admit store.WorkflowChildAdmit
	meter store.WorkflowChildMeter
}

// dueInvoke is the wait of an invoke whose child is due to start.
type dueInvoke struct{ projectID, waitID string }

func (w *WaitTimers) fireWaitTimers(ctx context.Context, q *store.Queries, taken []store.Timer) error {
	batch := newWaitBatch(w.filter, taken)
	batch.admit, batch.meter = w.admit, w.meter
	// The admission locks of the projects of the children come first, before any run, as a trigger takes them
	// (specs/lockorder, ChildStartAdmitsFirst).
	if batch.admit != nil && len(batch.invokes) > 0 {
		projects := lo.Map(batch.invokes, func(invoke dueInvoke, _ int) string { return invoke.projectID })
		if err := q.LockWorkflowChildAdmission(ctx, projects); err != nil {
			return err
		}
	}
	// Before any run is locked: the openings on the keys hold their runs (specs/workflowwaitlocks, rule 5).
	if err := q.PassWorkflowEventKeys(ctx, batch.events); err != nil {
		return err
	}
	if err := batch.findRuns(ctx, q); err != nil || len(batch.runs) == 0 {
		return err
	}
	states, err := q.LockWorkflowRuns(ctx, batch.runs)
	if err != nil {
		return err
	}
	if err := q.CloseWorkflowWaitsOfEndedRuns(ctx, states); err != nil {
		return err
	}
	if err := q.CloseLostWorkflowWaits(ctx, unfinishedRuns(states)); err != nil {
		return err
	}
	results, err := batch.results(ctx, q)
	if err != nil {
		return err
	}
	crashpoint.Hit(crashpoint.WaitTimersBeforeCommit)
	if _, err := q.ResolveWorkflowWaits(ctx, states, results); err != nil {
		return err
	}
	return nil
}

// newWaitBatch sorts the timers taken by what they ask for.
func newWaitBatch(filter EventFilter, taken []store.Timer) *waitBatch {
	batch := &waitBatch{keys: map[string][]string{}, filter: filter}
	for i := range taken {
		timer := &taken[i]
		switch timer.Kind {
		case store.TimerWorkflowWait:
			batch.due = append(batch.due, timer.SubjectID)
		case store.TimerWorkflowInvoke:
			batch.invokes = append(batch.invokes, dueInvoke{projectID: timer.ProjectID, waitID: timer.SubjectID})
		case store.TimerWorkflowChild:
			batch.children = append(batch.children, store.WorkflowChildRef{ProjectID: timer.ProjectID, RunID: timer.SubjectID})
		case store.TimerWorkflowEvent:
			event, after := store.ParseWorkflowEventTimerSubject(timer.SubjectID)
			batch.events, batch.afters = append(batch.events, event), append(batch.afters, after)
		default:
		}
	}
	return batch
}

// findRuns reads the runs the batch may resolve, without locks.
func (b *waitBatch) findRuns(ctx context.Context, q *store.Queries) error {
	if err := b.eventRuns(ctx, q); err != nil {
		return err
	}
	invokes := lo.Map(b.invokes, func(invoke dueInvoke, _ int) string { return invoke.waitID })
	if ids := slices.Concat(b.due, invokes); len(ids) > 0 {
		runs, err := q.RunsOfWorkflowWaits(ctx, ids)
		if err != nil {
			return err
		}
		for _, run := range runs {
			b.runs = append(b.runs, run)
		}
	}
	if len(b.children) > 0 {
		ends, err := q.ReadWorkflowChildEnds(ctx, b.children)
		if err != nil {
			return err
		}
		for i := range ends {
			b.runs = append(b.runs, ends[i].ParentRunID)
		}
	}
	slices.Sort(b.runs)
	b.runs = slices.Compact(b.runs)
	return nil
}

// eventRuns reads the runs with open waits on the keys of the events of the batch, one block of waits for each
// event. The rest of the waits of an event go in a later batch, after the one this block saw last.
func (b *waitBatch) eventRuns(ctx context.Context, q *store.Queries) error {
	if len(b.events) == 0 {
		return nil
	}
	blocks, err := q.NextWorkflowEventWaits(ctx, b.events, b.afters)
	if err != nil {
		return err
	}
	for _, block := range blocks {
		for _, run := range block.RunIDs {
			b.runs = append(b.runs, run)
			b.keys[run] = append(b.keys[run], block.EventKey)
		}
		if block.LastWait == "" {
			continue
		}
		subject := store.WorkflowEventTimerSubject(block.EventID, block.LastWait)
		if err := q.RearmWorkflowTimer(ctx, store.TimerWorkflowEvent, subject, block.ProjectID, time.Now()); err != nil {
			return err
		}
	}
	return nil
}

// results reads the open waits of the locked runs again and decides what ends them.
func (b *waitBatch) results(ctx context.Context, q *store.Queries) ([]store.WorkflowWaitResult, error) {
	eventWaits, err := b.openEventWaits(ctx, q)
	if err != nil {
		return nil, err
	}
	var dueWaits []store.OpenWorkflowWait
	if len(b.due) > 0 {
		if dueWaits, err = q.ReadOpenWorkflowWaits(ctx, b.due); err != nil {
			return nil, err
		}
	}
	pairing := newEventPairing(q, b.filter, eventWaits, dueWaits)
	// Events first: a timeout never beats an event that was stored before it.
	results, err := eventResults(ctx, eventWaits, pairing)
	if err != nil {
		return nil, err
	}
	due, err := dueResults(ctx, q, dueWaits, pairing)
	if err != nil {
		return nil, err
	}
	results = append(results, due...)
	started, err := b.startChildren(ctx, q)
	if err != nil {
		return nil, err
	}
	results = append(results, started...)
	if len(b.children) > 0 {
		ends, err := q.ReadWorkflowChildEnds(ctx, b.children)
		if err != nil {
			return nil, err
		}
		for i := range ends {
			results = append(results, childResult(&ends[i]))
		}
	}
	return results, nil
}

// openEventWaits reads the open event waits of the runs the events of the batch reach, on their keys.
func (b *waitBatch) openEventWaits(ctx context.Context, q *store.Queries) ([]store.OpenWorkflowWait, error) {
	if len(b.keys) == 0 {
		return nil, nil
	}
	runs := make([]string, 0, len(b.keys))
	var keys []string
	for run, k := range b.keys {
		runs = append(runs, run)
		keys = append(keys, k...)
	}
	slices.Sort(runs)
	slices.Sort(keys)
	return q.ReadOpenEventWaitsOfRuns(ctx, runs, slices.Compact(keys))
}

// eventResults pairs the open event waits of the runs the events reach with the oldest events they may take.
func eventResults(ctx context.Context, waits []store.OpenWorkflowWait, pairing *eventPairing) ([]store.WorkflowWaitResult, error) {
	var results []store.WorkflowWaitResult
	for i := range waits {
		result, ok, err := pairing.take(ctx, &waits[i])
		if err != nil {
			return nil, err
		}
		if ok {
			results = append(results, result)
		}
	}
	return results, nil
}

// dueResults ends the sleeps and times out the event waits whose due time passed by the clock of the database. An
// event wait that times out takes a stored event first, if it has one. A wait not yet due gets its timer again.
func dueResults(ctx context.Context, q *store.Queries, waits []store.OpenWorkflowWait, pairing *eventPairing) ([]store.WorkflowWaitResult, error) {
	var results []store.WorkflowWaitResult
	var early []string
	for i := range waits {
		wait := &waits[i]
		if pairing.decided[stepOfWait(wait)] {
			continue
		}
		if !wait.Due {
			early = append(early, wait.ID)
			continue
		}
		result, ok, err := dueResult(ctx, wait, pairing)
		if err != nil {
			return nil, err
		}
		if ok {
			pairing.decided[stepOfWait(wait)] = true
			results = append(results, result)
		}
	}
	if len(early) > 0 {
		if err := q.RearmWorkflowWaitTimers(ctx, early); err != nil {
			return nil, err
		}
	}
	return results, nil
}

// dueResult is the result of a wait whose due time passed: a sleep ends, and an event wait takes a stored event if
// it has one, or times out: the code gets null, and the row says the wait timed out.
func dueResult(ctx context.Context, wait *store.OpenWorkflowWait, pairing *eventPairing) (store.WorkflowWaitResult, bool, error) {
	switch wait.Kind {
	case store.WorkflowWaitSleep:
		return store.WorkflowWaitResult{
			WaitID: wait.ID, RunID: wait.RunID, WaitState: store.WorkflowWaitResolved, StepState: StepCompleted,
		}, true, nil
	case store.WorkflowWaitEvent:
		result, ok, err := pairing.take(ctx, wait)
		if err != nil || ok {
			return result, ok, err
		}
		return store.WorkflowWaitResult{
			WaitID: wait.ID, RunID: wait.RunID, WaitState: store.WorkflowWaitExpired, StepState: StepCompleted,
			Result: json.RawMessage(jsonNullText), TimedOut: true,
		}, true, nil
	default:
		return store.WorkflowWaitResult{}, false, nil
	}
}

// runFieldError is the column of runs that keeps the error of a run.
const runFieldError = "error"

// jsonNullText is the JSON null.
const jsonNullText = "null"

// startChildren starts the children of the invokes of the batch. The projects are taken in id order, because the
// meter locks the limit of a project until the transaction ends (specs/usage-admit-order).
func (b *waitBatch) startChildren(ctx context.Context, q *store.Queries) ([]store.WorkflowWaitResult, error) {
	slices.SortFunc(b.invokes, func(x, y dueInvoke) int {
		return cmp.Or(cmp.Compare(x.projectID, y.projectID), cmp.Compare(x.waitID, y.waitID))
	})
	var results []store.WorkflowWaitResult
	for rest := b.invokes; len(rest) > 0; {
		projectID := rest[0].projectID
		n := slices.IndexFunc(rest, func(invoke dueInvoke) bool { return invoke.projectID != projectID })
		if n < 0 {
			n = len(rest)
		}
		ended, err := b.startCounted(ctx, q, projectID, rest[:n])
		if err != nil {
			return nil, err
		}
		results = append(results, ended...)
		rest = rest[n:]
	}
	return results, nil
}

// startCounted starts the children of the invokes of one project and counts them on its runs meter with one
// admission. When they pass the project's daily or monthly run limit it rolls them back and starts again only as
// many as fit: the steps of the others fail at once, because the limit may not reset for weeks (specs/admission,
// ChildDecide).
func (b *waitBatch) startCounted(ctx context.Context, q *store.Queries, projectID string, invokes []dueInvoke) ([]store.WorkflowWaitResult, error) {
	if b.meter == nil {
		_, results, err := b.startUpTo(ctx, q, invokes, nil)
		return results, err
	}
	var refused *store.WorkflowChildRefusal
	for {
		results, over, err := b.tryCounted(ctx, q, projectID, invokes, refused)
		if err != nil || over == nil {
			return results, err
		}
		refused = over
	}
}

// tryCounted starts and counts the children that refused, when set, leaves room for, on a savepoint. When they
// still pass a limit it undoes all of it and returns the limit, with room for fewer children than it tried.
func (b *waitBatch) tryCounted(ctx context.Context, q *store.Queries, projectID string, invokes []dueInvoke, refused *store.WorkflowChildRefusal) ([]store.WorkflowWaitResult, *store.WorkflowChildRefusal, error) {
	var results []store.WorkflowWaitResult
	var over *store.WorkflowChildRefusal
	err := q.RunInTx(ctx, func(ctx context.Context, q *store.Queries) error {
		started, ended, err := b.startUpTo(ctx, q, invokes, refused)
		if results = ended; err != nil || started == 0 {
			return err
		}
		tx, ok := store.TxFromContext(ctx)
		if !ok {
			return errors.New("count invoked children: no transaction")
		}
		if over, err = b.meter(ctx, tx, projectID, started); err != nil {
			return fmt.Errorf("count invoked children: %w", err)
		}
		if over != nil {
			over.Room = min(over.Room, started-1)
			return errChildrenPastLimit
		}
		return nil
	})
	if errors.Is(err, errChildrenPastLimit) {
		return nil, over, nil
	}
	return results, nil, err
}

// errChildrenPastLimit rolls back children that pass a run limit.
var errChildrenPastLimit = errors.New("the invoked children pass a run limit")

// startUpTo starts the children of invokes, at most refused.Room of them when refused is set, and returns how many
// started with the results of the steps that failed. A target that is gone since the wait opened fails the wait,
// as the opening would have.
func (b *waitBatch) startUpTo(ctx context.Context, q *store.Queries, invokes []dueInvoke, refused *store.WorkflowChildRefusal) (int64, []store.WorkflowWaitResult, error) {
	var started int64
	admit := b.admit
	if refused != nil {
		admit = func(ctx context.Context, tx store.DBTX, projectID string) (bool, error) {
			if started >= refused.Room {
				return false, store.ErrWorkflowChildRefused
			}
			if b.admit == nil {
				return true, nil
			}
			return b.admit(ctx, tx, projectID)
		}
	}
	var results []store.WorkflowWaitResult
	for _, invoke := range invokes {
		start, err := q.StartWorkflowChildAdmitted(ctx, invoke.waitID, ChildDeadline, admit)
		if err != nil {
			return 0, nil, err
		}
		var errorType, message string
		switch {
		case start.Started:
			started++
			continue
		case start.Refused:
			errorType, message = store.ErrorTypeQuotaExceeded, refusalMessage(refused)
		case start.QuotaExceeded:
			errorType, message = store.ErrorTypeQuotaExceeded, "the project stayed at its run quota until the invoke timed out"
		case start.Missing:
			errorType, message = store.ErrorTypeTargetNotFound, "the target of the invoke is gone"
		default:
			continue
		}
		results = append(results, store.WorkflowWaitResult{
			WaitID: invoke.waitID, RunID: start.ParentRunID, WaitState: store.WorkflowWaitCanceled, StepState: StepFailed,
			Error: stepErrorJSON(errorType, message, false, nil),
		})
	}
	return started, results, nil
}

func refusalMessage(refused *store.WorkflowChildRefusal) string {
	if refused == nil {
		return "the project reached a run limit"
	}
	return fmt.Sprintf("the project reached its limit %s of %d runs, which resets at %s", refused.Limit, refused.Max,
		refused.ResetAt.UTC().Format(time.RFC3339))
}

// childResult is what a parent hears of a child that ended: its output, or its typed error, or
// strait.child_failed.
func childResult(end *store.WorkflowChildEnd) store.WorkflowWaitResult {
	result := store.WorkflowWaitResult{
		WaitID: end.WaitID, RunID: end.ParentRunID, WaitState: store.WorkflowWaitResolved, FromRunID: end.ChildRunID,
	}
	if end.State == domain.RunStateCompleted {
		result.StepState, result.Result, result.ResultRef = StepCompleted, end.Result, end.ResultRef
		if result.Result == nil && result.ResultRef == nil {
			result.Result = json.RawMessage(jsonNullText)
		}
		return result
	}
	result.StepState = StepFailed
	var declared *domain.DeclaredError
	if len(end.Declared) > 0 {
		var d domain.DeclaredError
		if json.Unmarshal(end.Declared, &d) == nil {
			declared = &d
		}
	}
	message := ""
	if end.Error != "" {
		message = "the child run ended " + string(end.State) + ": " + end.Error
	}
	result.Error = encodeStepError(ChildStepError(end.State, declared, message))
	return result
}

// stepErrorJSON is a step error as the journal keeps it.
func stepErrorJSON(errorType, message string, retry bool, data json.RawMessage) json.RawMessage {
	e := StepError{Type: errorType, Message: message, Data: data}
	if !retry {
		e.Retry = new(false)
	}
	return encodeStepError(&e)
}

// encodeStepError is a step error as the journal keeps it, its data cut when the whole is too large.
func encodeStepError(e *StepError) json.RawMessage {
	errorType := e.Type
	if len(e.Type)+len(e.Message)+len(e.Data) > MaxStepErrorBytes {
		e.Data, e.Cut = nil, true
		if len(e.Type)+len(e.Message) > MaxStepErrorBytes {
			e.Message = cutAtCharacter(e.Message, max(MaxStepErrorBytes-len(e.Type), 0))
		}
	}
	encoded, err := json.Marshal(e)
	if err != nil {
		return json.RawMessage(fmt.Sprintf(`{"type":%q,"message":"the step failed"}`, errorType))
	}
	return encoded
}

// cutAtCharacter cuts s to at most limit bytes without splitting a UTF-8 character, so the cut text stays valid.
func cutAtCharacter(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit]
}

// eventCandidatesPerRead is how many events one read of a key returns.
const eventCandidatesPerRead = 16

// eventCandidatesKept is how many events of a key a batch keeps for the waits after the first: the oldest, which
// almost every wait takes. A wait that reads past them reads on by itself, so a key with many stored events
// costs a batch no more memory than this.
const eventCandidatesKept = 4 * eventCandidatesPerRead

// eventPairing gives open event waits the oldest event each may take, with the oldest wait of a run first. An
// event is taken once in a run. The events of a key are read once for every wait of the batch on it, with the
// runs that used each one, and paired here (design.md section 5: one block of runs costs a few statements, not a
// few for each run).
type eventPairing struct {
	q    *store.Queries
	fits store.WaitFilter
	// used holds the run and event pairs taken in this batch, and decided the steps that have their result in it.
	// Only the first result of a select counts, so its other waits take no event: one they took would be lost to
	// another wait of the run (specs/workflowwait, rule 9).
	used    map[string]bool
	decided map[journalStep]bool
	keys    map[eventKeyOf]*eventCandidates
}

// journalStep is a step of a run. The waits of a select share one.
type journalStep struct {
	run string
	key uuid.UUID
}

func stepOfWait(wait *store.OpenWorkflowWait) journalStep {
	return journalStep{run: wait.RunID, key: wait.StepKey}
}

// eventKeyOf is an event key of a project.
type eventKeyOf struct{ project, key string }

// eventCandidates are the events of one key read for the waits of a batch, oldest first.
type eventCandidates struct {
	query store.WorkflowEventQuery
	// events are the first events of the key, at most eventCandidatesKept, read a page at a time as waits need
	// them. more says a read may find others after them.
	events []store.WorkflowEvent
	more   bool
	// usedBefore holds the run and event pairs taken before this batch, of the runs of query.
	usedBefore map[string]bool
}

// newEventPairing prepares the reads of the keys of the event waits among waits: every run with a wait on a key
// is named in its read, from the creation of the oldest.
func newEventPairing(q *store.Queries, filter EventFilter, waits ...[]store.OpenWorkflowWait) *eventPairing {
	p := &eventPairing{
		q: q, fits: fitsWith(filter), used: map[string]bool{}, decided: map[journalStep]bool{},
		keys: map[eventKeyOf]*eventCandidates{},
	}
	for _, list := range waits {
		for i := range list {
			if list[i].Kind == store.WorkflowWaitEvent {
				p.add(&list[i])
			}
		}
	}
	for _, c := range p.keys {
		slices.Sort(c.query.RunIDs)
		c.query.RunIDs = slices.Compact(c.query.RunIDs)
	}
	return p
}

func (p *eventPairing) add(wait *store.OpenWorkflowWait) {
	of := eventKeyOf{project: wait.ProjectID, key: wait.EventKey}
	c, ok := p.keys[of]
	if !ok {
		c = &eventCandidates{
			query:      store.WorkflowEventQuery{ProjectID: wait.ProjectID, EventKey: wait.EventKey, From: wait.RunCreatedAt},
			more:       true,
			usedBefore: map[string]bool{},
		}
		p.keys[of] = c
	}
	if wait.RunCreatedAt.Before(c.query.From) {
		c.query.From = wait.RunCreatedAt
	}
	c.query.RunIDs = append(c.query.RunIDs, wait.RunID)
}

// take finds the event the wait takes, if any. A wait of a step that has its result takes none.
func (p *eventPairing) take(ctx context.Context, wait *store.OpenWorkflowWait) (store.WorkflowWaitResult, bool, error) {
	if p.decided[stepOfWait(wait)] {
		return store.WorkflowWaitResult{}, false, nil
	}
	c := p.keys[eventKeyOf{project: wait.ProjectID, key: wait.EventKey}]
	if c == nil {
		return store.WorkflowWaitResult{}, false, fmt.Errorf("pair event wait %s: its key was not prepared", wait.ID)
	}
	if _, named := slices.BinarySearch(c.query.RunIDs, wait.RunID); !named {
		return store.WorkflowWaitResult{}, false, fmt.Errorf("pair event wait %s: its run was not prepared", wait.ID)
	}
	event, found, err := p.kept(ctx, wait, c)
	if err == nil && !found {
		event, found, err = p.readOn(ctx, wait, c)
	}
	if err != nil || !found {
		return store.WorkflowWaitResult{}, false, err
	}
	return p.taken(wait, &event), true, nil
}

// kept looks for the event of the wait among the events kept, and returns a copy of it, reading them a page at a time as the waits need
// them.
func (p *eventPairing) kept(ctx context.Context, wait *store.OpenWorkflowWait, c *eventCandidates) (store.WorkflowEvent, bool, error) {
	for i := 0; ; i++ {
		if i == len(c.events) {
			if !c.more || len(c.events) >= eventCandidatesKept {
				return store.WorkflowEvent{}, false, nil
			}
			if err := c.readPage(ctx, p.q); err != nil {
				return store.WorkflowEvent{}, false, err
			}
			if i == len(c.events) {
				return store.WorkflowEvent{}, false, nil
			}
		}
		if p.fit(wait, c, &c.events[i]) {
			return c.events[i], true, nil
		}
	}
}

// readOn looks for the event of the wait past the events kept, reading for this wait alone and keeping nothing.
func (p *eventPairing) readOn(ctx context.Context, wait *store.OpenWorkflowWait, c *eventCandidates) (store.WorkflowEvent, bool, error) {
	if !c.more || len(c.events) < eventCandidatesKept {
		return store.WorkflowEvent{}, false, nil
	}
	after := c.last()
	for {
		events, err := p.q.ListWorkflowEventCandidates(ctx, c.query, after, eventCandidatesPerRead)
		if err != nil {
			return store.WorkflowEvent{}, false, err
		}
		c.markUsed(events)
		for i := range events {
			if p.fit(wait, c, &events[i]) {
				return events[i], true, nil
			}
		}
		if len(events) < eventCandidatesPerRead {
			return store.WorkflowEvent{}, false, nil
		}
		after = &events[len(events)-1]
	}
}

// fit reports whether the wait may take the event: it reaches the run, the run has not taken it, and it fits the
// filter.
func (p *eventPairing) fit(wait *store.OpenWorkflowWait, c *eventCandidates, event *store.WorkflowEvent) bool {
	pair := wait.RunID + event.ID
	return !c.usedBefore[pair] && !p.used[pair] && event.Reaches(wait) && p.fits(wait.Filter, event.Payload)
}

func (p *eventPairing) taken(wait *store.OpenWorkflowWait, event *store.WorkflowEvent) store.WorkflowWaitResult {
	p.used[wait.RunID+event.ID], p.decided[stepOfWait(wait)] = true, true
	return store.WorkflowWaitResult{
		WaitID: wait.ID, RunID: wait.RunID, WaitState: store.WorkflowWaitResolved, MatchedEventID: event.ID,
		StepState: StepCompleted, Result: eventResult(event.Payload),
	}
}

// readPage reads the next page of the events kept.
func (c *eventCandidates) readPage(ctx context.Context, q *store.Queries) error {
	events, err := q.ListWorkflowEventCandidates(ctx, c.query, c.last(), eventCandidatesPerRead)
	if err != nil {
		return err
	}
	c.markUsed(events)
	c.events = append(c.events, events...)
	c.more = len(events) == eventCandidatesPerRead
	return nil
}

func (c *eventCandidates) last() *store.WorkflowEvent {
	if len(c.events) == 0 {
		return nil
	}
	return &c.events[len(c.events)-1]
}

func (c *eventCandidates) markUsed(events []store.WorkflowEvent) {
	for i := range events {
		for _, run := range events[i].UsedBy {
			c.usedBefore[run+events[i].ID] = true
		}
	}
}

func eventResult(payload json.RawMessage) json.RawMessage {
	if len(payload) == 0 {
		return json.RawMessage(jsonNullText)
	}
	return payload
}

// ChildCancels fires the timers that cancel the children of the invokes a workflow run stopped waiting for. It
// locks no parent, and each child moves on its own (specs/workflowwait, CancelReachesChild).
type ChildCancels struct {
	queries *store.Queries
	logger  *slog.Logger
	// ended, when set, is told of the jobs of the runs a batch canceled.
	ended func(ctx context.Context, jobIDs ...string)
}

// NewChildCancels returns the owner of the timers that cancel children.
func NewChildCancels(queries *store.Queries, logger *slog.Logger) *ChildCancels {
	if logger == nil {
		logger = slog.Default()
	}
	return &ChildCancels{queries: queries, logger: logger}
}

// OnJobsEnded makes a batch tell ended of the jobs of the runs it canceled, once it is committed: other runs may wait
// for an end of them. The driver sets it before it fires anything.
func (c *ChildCancels) OnJobsEnded(ended func(ctx context.Context, jobIDs ...string)) {
	c.ended = ended
}

// TimerKinds are the kinds FireTaken fires.
func (c *ChildCancels) TimerKinds() []store.TimerKind {
	return []store.TimerKind{store.TimerWorkflowCancelChildren}
}

// childCancelReason is the error of a child whose parent stopped waiting for it.
const childCancelReason = "the workflow run that invoked it stopped waiting"

// FireTaken takes timers and cancels the children they name, in one transaction that locks only children.
func (c *ChildCancels) FireTaken(ctx context.Context, take func(context.Context, *store.Queries) ([]store.Timer, error)) ([]store.Timer, error) {
	ctx = store.PlatformContext(ctx, store.PlatformScheduler)
	var taken []store.Timer
	var jobs []string
	err := c.queries.RunInTx(ctx, func(ctx context.Context, q *store.Queries) error {
		// A try that fails is run again, and its jobs did not end.
		jobs = nil
		var err error
		if taken, err = take(ctx, q); err != nil || len(taken) == 0 {
			return err
		}
		jobs, err = cancelChildren(ctx, q, taken)
		return err
	})
	if err == nil && len(jobs) > 0 && c.ended != nil {
		c.ended(context.WithoutCancel(ctx), jobs...)
	}
	return taken, err
}

// cancelChildren cancels the children the timers name. It moves each from the state read under its lock, so a move that
// is refused is an error, which keeps the timers: a child left running has no other cancel to come. It returns the jobs
// of the children and of the runs canceled below them, each once.
func cancelChildren(ctx context.Context, q *store.Queries, taken []store.Timer) ([]string, error) {
	parents := make([]string, len(taken))
	for i := range taken {
		parents[i] = taken[i].SubjectID
	}
	children, err := q.LockWorkflowChildrenToCancel(ctx, parents)
	if err != nil || len(children) == 0 {
		return nil, err
	}
	now := time.Now()
	moves := make([]store.RunMove, len(children))
	canceled := make([]string, len(children))
	for i, child := range children {
		moves[i] = store.RunMove{
			RunID: child.RunID, From: child.State, To: domain.RunStateCanceled,
			Fields: map[string]any{"finished_at": now, "next_retry_at": nil, runFieldError: childCancelReason},
		}
		canceled[i] = child.RunID
	}
	results, err := q.MoveRuns(ctx, moves)
	if err == nil {
		err = errors.Join(results...)
	}
	if err != nil {
		return nil, fmt.Errorf("cancel children: %w", err)
	}
	below, err := q.CancelDescendantsOfRuns(ctx, canceled, now, childCancelReason)
	if err != nil {
		return nil, fmt.Errorf("cancel the children of canceled children: %w", err)
	}
	ended, err := q.GetRunsByIDs(ctx, canceled)
	if err != nil {
		return nil, fmt.Errorf("read canceled children: %w", err)
	}
	jobs := below.JobIDs
	// The definition of a workflow run is no job, and nothing waits for it.
	for _, run := range ended {
		jobs = append(jobs, run.JobID)
	}
	return lo.Uniq(jobs), nil
}

// unfinishedRuns returns the locked runs that have not ended, in id order.
func unfinishedRuns(states map[string]domain.RunStateName) []string {
	runs := make([]string, 0, len(states))
	for run, state := range states {
		if !state.IsFinal() {
			runs = append(runs, run)
		}
	}
	slices.Sort(runs)
	return runs
}
