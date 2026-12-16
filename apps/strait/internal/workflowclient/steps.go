package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"runtime/debug"
	"sync"
	"time"
	"unicode/utf8"
)

// Context is what the function of a workflow gets: the steps it may call. One Context belongs to
// one branch; its steps are called one after the other, never from two goroutines at once.
type Context struct {
	cs     *callState
	ctx    context.Context //nolint:containedctx // the context of one branch; workflow code calls steps with no context argument
	branch string
	slots  []*branchSlot // the places this branch needs in groups with a limit, outermost first

	mu       sync.Mutex
	counters map[string]int
	patched  map[string]bool
}

// StepInfo is what the code of a step learns about it.
type StepInfo struct {
	// Key is the idempotency key of the step: the same in every try and every call.
	Key string
	// Attempt is the number of this try, from 1.
	Attempt int
}

// StepFunc is the code of a run step.
type StepFunc func(ctx context.Context, step StepInfo) (any, error)

// CleanupFunc is the code of a cleanup. It gets no Context, so it cannot call steps.
type CleanupFunc func(ctx context.Context, step StepInfo) error

// StepOption changes one step.
type StepOption func(*stepOptions)

type stepOptions struct {
	retry jsontext.Value
}

// WithRetry gives the step its own retry policy, sent with each failed try. policy is the JSON of a
// retry policy, as definitions.json has it.
func WithRetry(policy jsontext.Value) StepOption {
	return func(o *stepOptions) { o.retry = policy }
}

// Context returns the context of the branch. It ends when the call ends or another branch decided
// the group of this one.
func (c *Context) Context() context.Context { return c.ctx }

// RunID is the public id of the run.
func (c *Context) RunID() string { return c.cs.call.RunID }

func invalidStep(format string, args ...any) error {
	return clientError(TypeInvalidStep, fmt.Sprintf(format, args...))
}

// Run runs fn as a step: once its result is saved, a later call returns the saved result and does
// not run fn again. A failed try is tried again as Strait decides.
func (c *Context) Run(name string, fn StepFunc, opts ...StepOption) (jsontext.Value, error) {
	if !validName(name) {
		return nil, invalidStep("the step name %q is not valid", name)
	}
	var o stepOptions
	for _, opt := range opts {
		opt(&o)
	}
	return c.runStep(c.next(name), typeRun, fn, o)
}

// callStep runs customer code. A panic is a failed try, not a crash of the call.
func callStep(ctx context.Context, fn StepFunc, info StepInfo) (value any, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = &Error{Message: fmt.Sprintf("panic: %v\n%s", p, debug.Stack())}
		}
	}()
	if fn == nil {
		return nil, invalidStep("the step has no function")
	}
	return fn(ctx, info)
}

// callBranch runs the function of a branch or of the whole workflow.
func callBranch(c *Context, fn func(*Context) (any, error)) (value any, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = &Error{Message: fmt.Sprintf("panic: %v\n%s", p, debug.Stack())}
		}
	}()
	return fn(c)
}

// Wait is one wait: a sleep, a time, an event or a child run. Select takes several.
type Wait struct {
	stepType string
	body     WaitBody
	err      error
}

// ForSleep waits for d.
func ForSleep(d time.Duration) Wait {
	ms := d.Milliseconds()
	if d < 0 {
		return Wait{err: invalidStep("a sleep cannot be negative")}
	}
	return Wait{stepType: typeSleep, body: WaitBody{MS: &ms}}
}

// ForTime waits until t. A time in the past is allowed.
func ForTime(t time.Time) Wait {
	return Wait{stepType: typeSleepUntil, body: WaitBody{Until: formatTime(t)}}
}

// ForEvent waits for an event with key, that fits filter, for at most timeout (0: no timeout of its
// own). filter is the JSON of an event trigger filter, or nil.
func ForEvent(key string, filter jsontext.Value, timeout time.Duration) Wait {
	if !validText(key, maxEventKeyRunes) {
		return Wait{err: invalidStep("the event key is not valid")}
	}
	if timeout < 0 || timeout > maxWait {
		return Wait{err: invalidStep("the timeout of a wait is 0 to 30 days")}
	}
	return Wait{stepType: typeEvent, body: WaitBody{Event: key, Filter: filter, TimeoutMS: timeout.Milliseconds()}}
}

// Target is what an invoke starts.
type Target struct {
	Kind    string // job, pipeline or workflow
	Slug    string
	Version string // optional
}

// ForChild starts a child run with input and waits for its end, for at most timeout (0: none).
func ForChild(target Target, input any, timeout time.Duration) Wait {
	switch {
	case target.Kind != "job" && target.Kind != "pipeline" && target.Kind != "workflow":
		return Wait{err: invalidStep("the kind of a child is job, pipeline or workflow")}
	case !validName(target.Slug), len(target.Version) > maxCodeVersionBytes:
		return Wait{err: invalidStep("the slug or version of the child is not valid")}
	case timeout < 0 || timeout > maxWait:
		return Wait{err: invalidStep("the timeout of a wait is 0 to 30 days")}
	}
	raw, err := marshalValue(input)
	if err != nil {
		return Wait{err: err}
	}
	invoke := &InvokeBody{Kind: target.Kind, Slug: target.Slug, Version: target.Version}
	return Wait{stepType: typeInvoke, body: WaitBody{Invoke: invoke, Input: raw, TimeoutMS: timeout.Milliseconds()}}
}

// prepare moves a large input of an invoke to object storage.
func (w *Wait) prepare(c *Context) error {
	if w.err != nil {
		return w.err
	}
	if w.body.Input == nil {
		return nil
	}
	value, ref, err := c.cs.storeValue(c.ctx, w.body.Input)
	if err != nil {
		return err
	}
	w.body.Input, w.body.InputRef = value, ref
	return nil
}

// Sleep waits for d. The call ends with waiting if nothing else can run meanwhile.
func (c *Context) Sleep(name string, d time.Duration) error {
	_, err := c.waitStep(name, ForSleep(d))
	return err
}

// SleepUntil waits until t.
func (c *Context) SleepUntil(name string, t time.Time) error {
	_, err := c.waitStep(name, ForTime(t))
	return err
}

// WaitForEvent waits for an event. It returns its payload, or timedOut with a null value.
func (c *Context) WaitForEvent(name, key string, filter jsontext.Value, timeout time.Duration) (payload jsontext.Value, timedOut bool, err error) {
	row, err := c.waitStep(name, ForEvent(key, filter, timeout))
	if err != nil {
		return nil, false, err
	}
	if row.TimedOut {
		return jsontext.Value("null"), true, nil
	}
	value, err := c.cs.rowResult(c.ctx, row)
	return value, false, err
}

// Invoke starts a child run and returns its output.
func (c *Context) Invoke(name string, target Target, input any, timeout time.Duration) (jsontext.Value, error) {
	row, err := c.waitStep(name, ForChild(target, input, timeout))
	if err != nil {
		return nil, err
	}
	return c.cs.rowResult(c.ctx, row)
}

// Patched reports whether this run takes the new way of a change to the code named id. A run that
// began before the change keeps the old way; the answer never changes for a run.
func (c *Context) Patched(id string) (bool, error) {
	if !validName(id) {
		return false, invalidStep("the patch id %q is not valid", id)
	}
	c.mu.Lock()
	if known, ok := c.patched[id]; ok {
		c.mu.Unlock()
		return known, nil
	}
	c.mu.Unlock()
	answer, err := c.patchedAnswer(stepID{branch: c.branch, name: id})
	if err != nil {
		return false, err
	}
	c.mu.Lock()
	if c.patched == nil {
		c.patched = make(map[string]bool)
	}
	c.patched[id] = answer
	c.mu.Unlock()
	return answer, nil
}

// Defer registers fn as a cleanup of the run. When the run has ended, a cleanup call runs the
// cleanups, the last registered first. fn may not call steps.
func (c *Context) Defer(name string, fn CleanupFunc) error {
	if !validName(name) {
		return invalidStep("the step name %q is not valid", name)
	}
	if fn == nil {
		return invalidStep("the cleanup has no function")
	}
	cs := c.cs
	id := c.next(name)
	row, err := cs.lookup(id, typeDefer)
	if err != nil {
		return err
	}
	if row == nil {
		if err := cs.newWork(c); err != nil {
			return err
		}
		write := &StepWrite{Branch: id.branch, Name: id.name, Counter: id.counter, Type: typeDefer, State: stateCompleted}
		if row, err = cs.save(write); err != nil {
			return err
		}
	}
	cs.mu.Lock()
	cs.defers = append(cs.defers, deferred{id: id, order: row.Order, fn: fn})
	cs.mu.Unlock()
	return nil
}

// next gives the id of the next step or group with this name in the branch.
func (c *Context) next(name string) stepID {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.counters == nil {
		c.counters = make(map[string]int)
	}
	counter := c.counters[name]
	c.counters[name] = counter + 1
	return stepID{branch: c.branch, name: name, counter: counter}
}

// runStep is a step that the client runs and saves when it ended: run, and cleanup in a cleanup
// call.
func (c *Context) runStep(id stepID, stepType string, fn StepFunc, o stepOptions) (jsontext.Value, error) {
	cs := c.cs
	row, err := cs.lookup(id, stepType)
	if err != nil {
		return nil, err
	}
	if row != nil && row.final() {
		return cs.rowResult(c.ctx, row)
	}
	if err := cs.newWork(c); err != nil {
		return nil, err
	}
	for {
		row, err = c.tryStep(id, stepType, fn, row, o)
		if err != nil {
			return nil, err
		}
		if row.final() {
			return cs.rowResult(c.ctx, row)
		}
	}
}

// tryStep runs the next try of a step and saves it. A step with a row waits for its retry time and
// checks the budget first; the first try of new work was checked by newWork.
func (c *Context) tryStep(id stepID, stepType string, fn StepFunc, row *Row, o stepOptions) (*Row, error) {
	cs := c.cs
	attempt := 1
	if row != nil {
		attempt = row.tries() + 1
		if err := cs.waitRetry(c, id); err != nil {
			return nil, err
		}
		if err := cs.mayStart(c); err != nil {
			return nil, err
		}
	}
	return cs.save(c.runOnce(id, stepType, fn, attempt, o))
}

// runOnce runs one try and returns what to save.
func (c *Context) runOnce(id stepID, stepType string, fn StepFunc, attempt int, o stepOptions) *StepWrite {
	cs := c.cs
	started := cs.now()
	value, err := callStep(c.ctx, fn, StepInfo{Key: cs.stepKey(id), Attempt: attempt})
	write := &StepWrite{Branch: id.branch, Name: id.name, Counter: id.counter, Type: stepType}
	if attempt > 1 {
		write.Attempt = attempt
	}
	write.TookMS = max(cs.now().Sub(started).Milliseconds(), 0)
	if err == nil && stepType != typeCleanup {
		var raw jsontext.Value
		if raw, err = marshalValue(value); err == nil {
			write.Result, write.ResultRef, err = cs.storeValue(c.ctx, raw)
		}
	}
	if err != nil {
		write.State = stateFailed
		write.Result, write.ResultRef = nil, nil
		write.Error = errorBodyOf(err)
		if write.Error.retryable() {
			write.Retry = o.retry
		}
		return write
	}
	write.State = stateCompleted
	return write
}

// waitStep opens a wait, or finds it in the journal, and blocks the branch until it resolves. It
// returns the final row.
func (c *Context) waitStep(name string, wait Wait) (*Row, error) {
	if !validName(name) {
		return nil, invalidStep("the step name %q is not valid", name)
	}
	if wait.err != nil {
		return nil, wait.err
	}
	cs := c.cs
	id := c.next(name)
	row, err := cs.lookup(id, wait.stepType)
	if err != nil {
		return nil, err
	}
	if row == nil {
		if err := cs.newWork(c); err != nil {
			return nil, err
		}
		if err := wait.prepare(c); err != nil {
			return nil, err
		}
		body := wait.body
		write := &StepWrite{Branch: id.branch, Name: id.name, Counter: id.counter, Type: wait.stepType, State: stateWaiting, Wait: &body}
		if row, err = cs.save(write); err != nil {
			return nil, err
		}
	}
	if !row.final() {
		if row, err = cs.block(c, id); err != nil {
			return nil, err
		}
	}
	if row.State == stateFailed {
		return nil, waitFailure(row, id)
	}
	return row, nil
}

// waitFailure is the error of a wait that failed. The error of a failed invoke names the child it started.
func waitFailure(row *Row, id stepID) *Error {
	failure := errorFromBody(row.Error, id.key())
	if row.Child != nil {
		failure.childRun = row.Child.RunID
	}
	return failure
}

func (c *Context) patchedAnswer(id stepID) (bool, error) {
	cs := c.cs
	row, err := cs.lookup(id, typePatched)
	if err != nil || row != nil {
		return row != nil, err
	}
	if cs.unmetUnder(c.branch) {
		return false, nil
	}
	if err := cs.newWork(c); err != nil {
		return false, err
	}
	write := &StepWrite{Branch: id.branch, Name: id.name, Type: typePatched, State: stateCompleted}
	if _, err := cs.save(write); err != nil {
		return false, err
	}
	return true, nil
}

// validBranch checks the length of a branch path.
func validBranch(branch string) bool {
	return len(branch) <= maxBranchBytes && utf8.ValidString(branch)
}
