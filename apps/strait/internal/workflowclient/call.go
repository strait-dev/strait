package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/leonardomso/tick"
)

// Workflow is the function of a code-first workflow. It calls steps on c and returns the output of
// the run. It must return the errors of steps that it does not handle, so that a call that has to
// stop can unwind.
type Workflow func(c *Context, input jsontext.Value) (any, error)

// Env is what a call needs besides the call itself.
type Env struct {
	Transport Transport
	// Now is the clock of the budget. nil means time.Now.
	Now func() time.Time
}

// controlError ends a branch for a reason of the client, not of customer code.
type controlError struct{ what string }

func (e *controlError) Error() string { return "workflowclient: " + e.what }

var (
	// errEnded: the call has its outcome already (stopped, code_changed, a failed save).
	errEnded = &controlError{what: "the call has ended"}
	// errHalt: the budget is used up or a pause was asked for. Start nothing new.
	errHalt = &controlError{what: "the call starts no new step"}
	// errSuspend: every branch is blocked, or a cleanup call has walked as far as the journal goes.
	errSuspend = &controlError{what: "the branch waits"}
	// errAborted: another branch decided the group of this branch.
	errAborted = &controlError{what: "another branch decided"}
)

// controlRank orders control errors: the strongest decides what a group or the call does.
func controlRank(err error) int {
	for i, control := range controlOrder {
		if errors.Is(err, control) {
			return len(controlOrder) - i
		}
	}
	return 0
}

// controlOrder lists the control errors from the strongest down.
var controlOrder = []error{errEnded, errHalt, errSuspend, errAborted}

func isControl(err error) bool { return controlRank(err) > 0 }

// callState is one call. Its mutex guards the journal, the count of branches that work, and the
// saves; nothing holds it while customer code runs or while the network is used.
type callState struct {
	call       *Call
	transport  Transport
	now        func() time.Time
	received   time.Time
	budgetEnd  time.Time
	cleanupRun bool            // walking the journal of the ended run: run nothing, save nothing
	ctx        context.Context //nolint:containedctx // the call owns its context; saves of every branch run under it
	group      *tick.Group
	endCall    context.CancelCauseFunc

	mu sync.Mutex
	// The journal, and when a step that waits for its next try may start it.
	rows    map[stepID]*Row
	retryAt map[stepID]time.Time
	values  map[string]jsontext.Value // large values, by key
	// The check before new work, section 5 of the protocol.
	journalSize int
	met         map[stepID]struct{}
	decided     bool
	gate        chan struct{}
	gateWaiting int
	// working counts the branches that run code. When it reaches 0, no branch can go on.
	working  int
	rootDone bool
	quiet    chan struct{}
	isQuiet  bool
	blocked  map[stepID]int
	waiters  map[stepID][]*waiter
	halted   bool
	pause    bool
	end      *Outcome
	ended    chan struct{}
	defers   []deferred
	// Saves.
	seen       int
	pending    []*saveItem
	inFlight   int
	firstSent  bool
	firstDone  bool
	saveSignal chan struct{}
}

type waiter struct {
	ch       chan struct{}
	row      *Row
	notified bool
}

type deferred struct {
	id    stepID
	order int
	fn    CleanupFunc
}

func newCallState(call *Call, transport Transport, now func() time.Time, received time.Time) *callState {
	return &callState{
		call:       call,
		transport:  transport,
		now:        now,
		received:   received,
		budgetEnd:  received.Add(time.Duration(call.BudgetMS) * time.Millisecond),
		rows:       make(map[stepID]*Row),
		retryAt:    make(map[stepID]time.Time),
		values:     make(map[string]jsontext.Value),
		met:        make(map[stepID]struct{}),
		gate:       make(chan struct{}),
		quiet:      make(chan struct{}),
		blocked:    make(map[stepID]int),
		waiters:    make(map[stepID][]*waiter),
		ended:      make(chan struct{}),
		saveSignal: make(chan struct{}),
		seen:       call.Seen,
		working:    1,
	}
}

// Execute runs one call of workflow and returns its outcome. received is when the client got the
// call: budget_ms and timeout_ms count from it.
func Execute(ctx context.Context, call *Call, workflow Workflow, env Env, received time.Time) *Outcome {
	now := env.Now
	if now == nil {
		now = time.Now
	}
	// The timeout counts on the clock of the process from here; the budget and the waits between
	// sends count on now, which a test may set.
	ctx, cancel := context.WithTimeout(ctx, time.Duration(call.TimeoutMS)*time.Millisecond-now().Sub(received))
	defer cancel()
	ctx, endCall := context.WithCancelCause(ctx)
	defer endCall(nil)

	cs := newCallState(call, env.Transport, now, received)
	cs.ctx, cs.endCall = ctx, endCall
	if call.Cleanup == nil {
		if err := cs.loadJournal(ctx, call.Journal, call.Next, nil); err != nil {
			return &Outcome{Outcome: OutcomeStopped, Message: "the journal could not be read"}
		}
	}
	input := call.Input
	if call.InputRef != nil {
		value, err := cs.readValue(ctx, call.InputRef)
		if err != nil {
			return &Outcome{Outcome: OutcomeFailed, Met: new(0), Error: clientError(TypeValueUnavailable, "the input of the run could not be read").body()}
		}
		input = value
	}
	if call.Cleanup != nil {
		return cs.executeCleanup(ctx, workflow, input)
	}
	value, err := cs.runRoot(ctx, workflow, input)
	return cs.outcome(ctx, value, err)
}

// loadJournal reads the rows of a journal, and its further pages, before the function starts.
func (cs *callState) loadJournal(ctx context.Context, rows []Row, next string, extra url.Values) error {
	for i := range rows {
		cs.mergeRow(&rows[i], cs.received)
	}
	for next != "" {
		query := url.Values{"after": {next}}
		maps.Copy(query, extra)
		page, err := cs.transport.Steps(ctx, query)
		if err != nil {
			return fmt.Errorf("workflowclient: read the journal after %s: %w", next, err)
		}
		for i := range page.Steps {
			cs.mergeRow(&page.Steps[i], cs.received)
		}
		if page.Next == next {
			return errors.New("workflowclient: the journal did not move on")
		}
		next = page.Next
	}
	cs.journalSize = len(cs.rows)
	return nil
}

// mergeRow adds a row to the journal: a final row replaces one that is not, never the other way.
// at is when the message with the row came, from which retry_in_ms counts. The caller holds the
// lock, or no other goroutine runs yet.
func (cs *callState) mergeRow(row *Row, at time.Time) *Row {
	id := row.id()
	if old := cs.rows[id]; old != nil && old.final() && !row.final() {
		return old
	}
	stored := *row
	cs.rows[id] = &stored
	if stored.RetryInMS != nil {
		cs.retryAt[id] = at.Add(time.Duration(*stored.RetryInMS) * time.Millisecond)
	}
	return &stored
}

// runRoot runs the function, with every branch as a task of one tick group: Run waits for all of
// them, so no save is in flight when the call answers.
func (cs *callState) runRoot(ctx context.Context, workflow Workflow, input jsontext.Value) (jsontext.Value, error) {
	type rootResult struct {
		value jsontext.Value
		err   error
	}
	// The group does not end with the call: a branch must always start, so that it can end and hand
	// its work back. Branches see the end of the call in their own context.
	result, err := tick.Run(context.WithoutCancel(ctx), tick.NoLimit, func(_ context.Context, g *tick.Group) (rootResult, error) {
		cs.group = g
		root := &Context{cs: cs, ctx: ctx}
		value, err := callBranch(root, func(c *Context) (any, error) { return workflow(c, input) })
		var raw jsontext.Value
		if err == nil {
			raw, err = marshalValue(value)
		}
		cs.mu.Lock()
		cs.rootDone = true
		cs.leaveLocked()
		cs.mu.Unlock()
		return rootResult{value: raw, err: err}, nil
	})
	if err != nil {
		return nil, fmt.Errorf("workflowclient: a branch failed: %w", err)
	}
	return result.value, result.err
}

// outcome turns the end of the function into the answer of the call.
func (cs *callState) outcome(ctx context.Context, value jsontext.Value, err error) *Outcome {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	met := len(cs.met)
	if cs.end != nil {
		out := *cs.end
		out.Met = &met
		return &out
	}
	if ctx.Err() != nil {
		return &Outcome{Outcome: OutcomeStopped, Met: &met, Message: "the call timed out or Strait went away"}
	}
	stuck := cs.isQuiet && !cs.rootDoneOK(err)
	switch {
	case stuck || errors.Is(err, errSuspend) || errors.Is(err, errHalt):
		return cs.pausedOutcomeLocked(met)
	case err != nil:
		return failedOutcome(err, met)
	}
	out := &Outcome{Outcome: OutcomeCompleted, Met: &met}
	cs.mu.Unlock()
	result, ref, verr := cs.storeValue(ctx, value)
	cs.mu.Lock()
	if verr != nil {
		return &Outcome{Outcome: OutcomeFailed, Met: &met, Error: errorBodyOf(verr)}
	}
	out.Output, out.OutputRef = result, ref
	return out
}

// pausedOutcomeLocked is the outcome of a call that stops before its end: waiting when steps are
// blocked on Strait, continue when the call stopped to save or was told to pause.
func (cs *callState) pausedOutcomeLocked(met int) *Outcome {
	if cs.halted || cs.pause || len(cs.blocked) == 0 {
		return &Outcome{Outcome: OutcomeContinue, Met: &met}
	}
	keys := make([]string, 0, len(cs.blocked))
	for id := range cs.blocked {
		keys = append(keys, id.key())
	}
	slices.Sort(keys)
	return &Outcome{Outcome: OutcomeWaiting, Met: &met, Blocked: keys}
}

// failedOutcome is the outcome of a workflow function that returned an error. A control error
// that reaches the root is a bug of the client, never of the customer code.
func failedOutcome(err error, met int) *Outcome {
	if isControl(err) {
		return &Outcome{Outcome: OutcomeFailed, Met: &met, Error: clientError(TypeProtocolError, err.Error()).body()}
	}
	out := &Outcome{Outcome: OutcomeFailed, Met: &met, Error: errorBodyOf(err)}
	if typed, ok := errors.AsType[*Error](err); ok {
		out.Step = typed.step
	}
	return out
}

// rootDoneOK reports whether the function returned on its own, with no step left blocked.
func (cs *callState) rootDoneOK(err error) bool { return cs.rootDone && !isControl(err) }

// endWith gives the call its outcome and stops every branch. The first outcome counts.
func (cs *callState) endWith(out *Outcome) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.endWithLocked(out)
}

func (cs *callState) endWithLocked(out *Outcome) {
	if cs.end != nil {
		return
	}
	cs.end = out
	close(cs.ended)
	cs.signalSavesLocked()
	cs.endCall(errEnded)
}

func codeChanged(message string) *Outcome {
	return &Outcome{Outcome: OutcomeCodeChanged, Message: message}
}

func failedWith(errorType, message string) *Outcome {
	return &Outcome{Outcome: OutcomeFailed, Error: clientError(errorType, message).body()}
}

// lookup finds the row of a step and counts it as met. A row of another type means that the code
// changed: the call ends at once.
func (cs *callState) lookup(id stepID, stepType string) (*Row, error) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.end != nil {
		return nil, errEnded
	}
	row := cs.rows[id]
	if row == nil {
		return nil, nil //nolint:nilnil // no row yet is the normal answer for new work, not an error
	}
	if row.Type != stepType {
		cs.endWithLocked(codeChanged(fmt.Sprintf("the step %s is a %s in the journal and a %s in the code", id.key(), row.Type, stepType)))
		return nil, errEnded
	}
	cs.met[id] = struct{}{}
	copied := *row
	return &copied, nil
}

// markGroupMet counts the rows under a decided group as met with it.
func (cs *callState) markGroupMet(group stepID) {
	prefix := group.groupPath()
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for id := range cs.rows {
		if strings.HasPrefix(id.branch, prefix) {
			cs.met[id] = struct{}{}
		}
	}
}

// unmetUnder reports whether the journal has a row in branch, or below it, that the code has not
// met.
func (cs *callState) unmetUnder(branch string) bool {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for id := range cs.rows {
		if _, ok := cs.met[id]; ok {
			continue
		}
		if branch == "" || id.branch == branch || strings.HasPrefix(id.branch, branch+"/") {
			return true
		}
	}
	return false
}

// passGate is called by a branch before its first new work. Until every branch has walked over the
// journal, it waits; then the numbers are compared once, and new work starts or the call ends with
// code_changed.
func (cs *callState) passGate() error {
	cs.mu.Lock()
	if cs.end != nil {
		cs.mu.Unlock()
		return errEnded
	}
	if cs.decided {
		cs.mu.Unlock()
		return nil
	}
	if cs.cleanupRun {
		cs.mu.Unlock()
		return errSuspend
	}
	cs.working--
	cs.gateWaiting++
	cs.zeroLocked()
	gate := cs.gate
	cs.mu.Unlock()
	select {
	case <-gate:
		return nil
	case <-cs.ended:
		return errEnded
	}
}

// mayStart is the check before a new step: not after the end, not in a branch that lost, and not
// after the budget or a pause.
func (cs *callState) mayStart(c *Context) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	switch {
	case cs.end != nil:
		return errEnded
	case c.ctx.Err() != nil:
		return errAborted
	case cs.pause || !cs.now().Before(cs.budgetEnd):
		cs.halted = true
		return errHalt
	}
	return nil
}

// newWork is passGate, then mayStart, then a place in a group with a limit.
func (cs *callState) newWork(c *Context) error {
	if err := cs.passGate(); err != nil {
		return err
	}
	if err := cs.mayStart(c); err != nil {
		return err
	}
	if err := c.takeSlots(); err != nil {
		return err
	}
	// A branch that waited for its place may have been canceled (failFast, a lost race) or
	// halted meanwhile: it must not start. Its place goes back when the branch ends.
	return cs.mayStart(c)
}

// leaveLocked: one branch stops working.
func (cs *callState) leaveLocked() {
	cs.working--
	cs.zeroLocked()
}

// zeroLocked acts when no branch works: the first time it decides the check of section 5, after
// that it wakes every blocked branch, because nothing can resolve their waits in this call.
func (cs *callState) zeroLocked() {
	if cs.working > 0 || cs.end != nil {
		return
	}
	if !cs.decided && !cs.cleanupRun {
		cs.decided = true
		if len(cs.met) != cs.journalSize {
			cs.endWithLocked(codeChanged(fmt.Sprintf("the code met %d of the %d rows of the journal", len(cs.met), cs.journalSize)))
			return
		}
		close(cs.gate)
		cs.working += cs.gateWaiting
		cs.gateWaiting = 0
		if cs.working > 0 {
			return
		}
	}
	if !cs.isQuiet {
		cs.isQuiet = true
		close(cs.quiet)
	}
}

// block waits until the row of a wait is final. The reply to a save of another branch can resolve
// it. If no branch works any more, the branch gives up with errSuspend and its key is blocked.
func (cs *callState) block(c *Context, id stepID) (*Row, error) {
	cs.mu.Lock()
	if row := cs.rows[id]; row != nil && row.final() {
		copied := *row
		cs.mu.Unlock()
		return &copied, nil
	}
	if cs.end != nil {
		cs.mu.Unlock()
		return nil, errEnded
	}
	w := &waiter{ch: make(chan struct{})}
	cs.waiters[id] = append(cs.waiters[id], w)
	cs.blocked[id]++
	cs.leaveLocked()
	quiet := cs.quiet
	cs.mu.Unlock()

	select {
	case <-w.ch:
		return w.row, nil
	case <-quiet:
		return nil, errSuspend
	case <-cs.ended:
		return nil, errEnded
	case <-c.ctx.Done():
		cs.mu.Lock()
		defer cs.mu.Unlock()
		if w.notified {
			return w.row, nil
		}
		cs.waiters[id] = slices.DeleteFunc(cs.waiters[id], func(other *waiter) bool { return other == w })
		cs.unblockLocked(id)
		return nil, errAborted
	}
}

func (cs *callState) unblockLocked(id stepID) {
	cs.blocked[id]--
	if cs.blocked[id] <= 0 {
		delete(cs.blocked, id)
	}
}

// resolveLocked takes a row that a save answer or a page brought, and wakes the branches that wait
// for it. They count as working from here, so the count never reaches 0 in between.
func (cs *callState) resolveLocked(row *Row, at time.Time) {
	stored := cs.mergeRow(row, at)
	if !stored.final() {
		return
	}
	id := stored.id()
	for _, w := range cs.waiters[id] {
		copied := *stored
		w.row, w.notified = &copied, true
		close(w.ch)
		cs.unblockLocked(id)
		cs.working++
	}
	delete(cs.waiters, id)
}

// waitRetry waits until a step that failed may be tried again. While it waits its key counts as
// blocked; if all branches block, the call ends with waiting.
func (cs *callState) waitRetry(c *Context, id stepID) error {
	cs.mu.Lock()
	at := cs.retryAt[id]
	delay := at.Sub(cs.now())
	if delay <= 0 {
		cs.mu.Unlock()
		return nil
	}
	cs.blocked[id]++
	cs.leaveLocked()
	quiet := cs.quiet
	cs.mu.Unlock()

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		cs.mu.Lock()
		defer cs.mu.Unlock()
		if cs.isQuiet {
			return errSuspend
		}
		cs.unblockLocked(id)
		cs.working++
		return nil
	case <-quiet:
		return errSuspend
	case <-cs.ended:
		return errEnded
	case <-c.ctx.Done():
		cs.mu.Lock()
		defer cs.mu.Unlock()
		cs.unblockLocked(id)
		return errAborted
	}
}

// stepKey is what customer code gets as the idempotency key of a step.
func (cs *callState) stepKey(id stepID) string { return cs.call.IdempotencyKey + "_" + id.key() }

// storeValue keeps a value inline up to the limit of the project, and uploads a larger one.
func (cs *callState) storeValue(ctx context.Context, value jsontext.Value) (jsontext.Value, *ValueRef, error) {
	inline := min(cs.call.Limits.InlineBytes, maxInlineBytes)
	switch {
	case len(value) > maxValueBytes:
		return nil, nil, clientError(TypeValueTooLarge, "the value is larger than 10 MiB")
	case len(value) <= inline:
		return value, nil, nil
	}
	ref, err := cs.transport.Upload(ctx, value)
	if err != nil {
		return nil, nil, clientError(TypeValueUnavailable, "the value could not be uploaded")
	}
	cs.mu.Lock()
	cs.values[ref.Key] = value
	cs.mu.Unlock()
	return nil, ref, nil
}

// readValue fetches a large value once and keeps it for the call.
func (cs *callState) readValue(ctx context.Context, ref *ValueRef) (jsontext.Value, error) {
	cs.mu.Lock()
	value, ok := cs.values[ref.Key]
	cs.mu.Unlock()
	if ok {
		return value, nil
	}
	value, err := cs.transport.Download(ctx, ref)
	if err != nil {
		return nil, fmt.Errorf("workflowclient: read value: %w", err)
	}
	if err := checkJSON(value); err != nil {
		return nil, fmt.Errorf("workflowclient: the value is not JSON: %w", err)
	}
	cs.mu.Lock()
	cs.values[ref.Key] = value
	cs.mu.Unlock()
	return value, nil
}

// rowResult is what customer code gets for a final row: the result, or the error.
func (cs *callState) rowResult(ctx context.Context, row *Row) (jsontext.Value, error) {
	if row.State == stateFailed {
		return nil, errorFromBody(row.Error, row.id().key())
	}
	if row.ResultRef != nil {
		value, err := cs.readValue(ctx, row.ResultRef)
		if err != nil {
			return nil, clientError(TypeValueUnavailable, "the result of the step could not be read")
		}
		return value, nil
	}
	return row.Result, nil
}
