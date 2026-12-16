package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"slices"
	"strconv"

	"github.com/leonardomso/tick"
)

// Branch is one branch of an all or a race.
type Branch struct {
	// Label names the branch in its group: the index for a list, the key for an object.
	Label string
	Run   func(c *Context) (any, error)
}

// Items labels branches by their index, as for a list.
func Items(fns ...func(c *Context) (any, error)) []Branch {
	branches := make([]Branch, len(fns))
	for i, fn := range fns {
		branches[i] = Branch{Label: strconv.Itoa(i), Run: fn}
	}
	return branches
}

// Settled is how one branch of an all without FailFast ended: a value or an error.
type Settled struct {
	Label string
	Value jsontext.Value
	Err   error
}

// GroupOption changes an all.
type GroupOption func(*groupOptions)

type groupOptions struct {
	failFast bool
	limit    int
	limitSet bool
}

// FailFast ends the all with the first branch that fails. That failure is saved and decides.
func FailFast() GroupOption { return func(o *groupOptions) { o.failFast = true } }

// Concurrency runs at most n branches at once. A branch that waits keeps its place. n is at least 1: All
// refuses a smaller one before it does anything, and an n of at least the number of branches starts all at once.
func Concurrency(n int) GroupOption {
	return func(o *groupOptions) { o.limit, o.limitSet = n, true }
}

// groupRun is an all or a race while its branches run. Its fields after the options are guarded by
// the mutex of the call.
type groupRun struct {
	cs       *callState
	id       stepID
	kind     string
	branches []Branch
	failFast bool
	cancel   context.CancelFunc
	done     chan struct{}

	remaining int
	resumed   bool
	decider   int
	results   []Settled
	limit     int    // branches that may hold a place at once; 0 is no limit
	finished  []bool // by item
	slotWait  []*slotWaiter

	// Written by the decider before done closes.
	decided   *Row
	decideErr error
}

// branchSlot is the place of one branch in a group with a limit. The places go to the first
// branches in item order that have not ended, so a branch that waits keeps its place.
type branchSlot struct {
	group *groupRun
	index int
}

type slotWaiter struct {
	index int
	ch    chan struct{}
}

// All runs the branches together and returns how each ended, in item order. With FailFast, the
// first failure is the error of the all, and the other branches are told to stop.
func (c *Context) All(name string, branches []Branch, opts ...GroupOption) ([]Settled, error) {
	var o groupOptions
	for _, opt := range opts {
		opt(&o)
	}
	if o.limitSet && o.limit < 1 {
		return nil, invalidStep("the concurrency of a group is at least 1, not %d", o.limit)
	}
	if len(branches) == 0 {
		// An all of no branches has nothing to run or decide, and an all that is not decided saves no row: it
		// returns an empty list with no save. It still takes its counter, as a group with branches does.
		if !validName(name) {
			return nil, invalidStep("the group name %q is not valid", name)
		}
		c.next(name)
		return []Settled{}, nil
	}
	end, err := c.runGroup(typeAll, name, branches, o)
	switch {
	case err != nil:
		return nil, err
	case end.saved != nil:
		return nil, errorFromBody(end.saved.Error, end.saved.id().key())
	case end.decideErr != nil:
		return nil, end.decideErr
	case end.decided != nil:
		return nil, errorFromBody(end.decided.Error, end.id.key())
	}
	if err := strongestControl(end.results); err != nil {
		return nil, err
	}
	return end.results, nil
}

// Race runs the branches together. The first branch that ends decides, with its value or its
// error; that end is saved before the code sees it. The other branches are told to stop.
func (c *Context) Race(name string, branches []Branch) (string, jsontext.Value, error) {
	end, err := c.runGroup(typeRace, name, branches, groupOptions{})
	if err != nil {
		return "", nil, err
	}
	row := end.saved
	switch {
	case row == nil && end.decideErr != nil:
		return "", nil, end.decideErr
	case row == nil && end.decided != nil:
		row = end.decided
	case row == nil:
		if err := strongestControl(end.results); err != nil {
			return "", nil, err
		}
		return "", nil, errSuspend
	}
	value, err := c.cs.rowResult(c.ctx, row)
	return row.DecidedBy, value, err
}

func strongestControl(results []Settled) error {
	var strongest error
	for _, r := range results {
		if controlRank(r.Err) > controlRank(strongest) {
			strongest = r.Err
		}
	}
	return strongest
}

// groupEnd is how a group ended. saved is the decided row of the journal, when it had one: then the
// branches were not entered and the other fields are empty. Otherwise decided or decideErr is what
// the decider wrote, and results is how each branch ended, in item order.
type groupEnd struct {
	id        stepID
	saved     *Row
	decided   *Row
	decideErr error
	results   []Settled
}

// runGroup returns the decided row of the group if the journal has one: then the branches are not
// entered. Otherwise it runs them and returns when the group is decided or all branches ended.
func (c *Context) runGroup(kind, name string, branches []Branch, o groupOptions) (groupEnd, error) {
	cs := c.cs
	if err := c.checkGroup(name, branches); err != nil {
		return groupEnd{}, err
	}
	id := c.next(name)
	row, err := cs.lookup(id, kind)
	if err != nil {
		return groupEnd{}, err
	}
	if row != nil && row.final() {
		cs.markGroupMet(id)
		return groupEnd{id: id, saved: row}, nil
	}
	prefix := id.groupPath()
	for _, branch := range branches {
		if !validBranch(prefix + escapePath(branch.Label)) {
			return groupEnd{}, invalidStep("the branch path of %q is longer than %d bytes", branch.Label, maxBranchBytes)
		}
	}
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	g := &groupRun{
		cs: cs, id: id, kind: kind, branches: branches, failFast: o.failFast, cancel: cancel,
		done: make(chan struct{}), remaining: len(branches), decider: -1, results: make([]Settled, len(branches)),
	}
	if o.limit > 0 && o.limit < len(branches) {
		g.limit = o.limit
		g.finished = make([]bool, len(branches))
	}
	children := g.children(ctx, c, prefix)
	// The parent stops working and the branches start, in one step, so the count never passes 0.
	cs.mu.Lock()
	cs.working += len(branches) - 1
	cs.mu.Unlock()
	for i, child := range children {
		cs.group.Go(name, func(context.Context) (tick.None, error) {
			g.runBranch(i, child) //nolint:contextcheck // a branch runs under the context of its Context, not of the task
			return tick.None{}, nil
		})
	}
	<-g.done
	return groupEnd{id: g.id, decided: g.decided, decideErr: g.decideErr, results: g.results}, nil
}

// children makes the Context of each branch. A branch of a group with a limit holds a place of the
// group on top of the places of its parent.
func (g *groupRun) children(ctx context.Context, parent *Context, prefix string) []*Context {
	children := make([]*Context, len(g.branches))
	for i, branch := range g.branches {
		child := &Context{cs: g.cs, ctx: ctx, branch: prefix + escapePath(branch.Label), slots: slices.Clip(parent.slots)}
		if g.limit > 0 {
			child.slots = append(child.slots, &branchSlot{group: g, index: i})
		}
		children[i] = child
	}
	return children
}

func (c *Context) checkGroup(name string, branches []Branch) error {
	if !validName(name) {
		return invalidStep("the group name %q is not valid", name)
	}
	most := min(c.cs.call.Limits.Branches, maxBranches)
	if len(branches) == 0 || len(branches) > most {
		// All answers a group of no branches itself; a race of none would have no winner.
		return invalidStep("a group has 1 to %d branches", most)
	}
	seen := make(map[string]struct{}, len(branches))
	for _, branch := range branches {
		if !validName(branch.Label) || branch.Run == nil {
			return invalidStep("the label %q is not valid, or its branch has no function", branch.Label)
		}
		if _, ok := seen[branch.Label]; ok {
			return invalidStep("the label %q is used twice", branch.Label)
		}
		seen[branch.Label] = struct{}{}
	}
	return nil
}

func (g *groupRun) runBranch(i int, child *Context) {
	cs := g.cs
	value, err := callBranch(child, g.branches[i].Run)
	var raw jsontext.Value
	if err == nil {
		raw, err = marshalValue(value)
	}
	cs.mu.Lock()
	g.results[i] = Settled{Label: g.branches[i].Label, Value: raw, Err: err}
	decide := !isControl(err) && g.decider < 0 && (g.kind == typeRace || g.failFast && err != nil)
	if decide {
		g.decider = i
	}
	cs.mu.Unlock()
	if decide {
		g.decided, g.decideErr = g.saveDecision(child, i, raw, err)
		g.cancel()
	}
	g.branchEnd(i)
}

// saveDecision saves the row that decides the group: a race with the first branch that ended, an
// all with FailFast with its first failure. The client goes on with the saved row.
func (g *groupRun) saveDecision(child *Context, i int, value jsontext.Value, failure error) (*Row, error) {
	cs := g.cs
	if err := cs.passGate(); err != nil {
		return nil, err
	}
	write := &StepWrite{
		Branch: g.id.branch, Name: g.id.name, Counter: g.id.counter, Type: g.kind, DecidedBy: g.branches[i].Label,
	}
	if failure == nil {
		var err error
		write.Result, write.ResultRef, err = cs.storeValue(child.ctx, value)
		failure = err
	}
	if failure != nil {
		write.State = stateFailed
		write.Result, write.ResultRef = nil, nil
		write.Error = errorBodyOf(failure)
	} else {
		write.State = stateCompleted
	}
	return cs.save(write)
}

// branchEnd hands the work over to the parent when the group is decided or done, so the count of
// working branches never passes 0 in between.
func (g *groupRun) branchEnd(i int) {
	cs := g.cs
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if g.limit > 0 {
		g.finished[i] = true
		g.grantLocked()
	}
	g.remaining--
	if !g.resumed && (g.decider == i || g.remaining == 0) {
		g.resumed = true
		close(g.done)
		return
	}
	cs.leaveLocked()
}

// takeSlots gets the places this branch needs before it starts new work, outermost first, in the
// order of the items.
func (c *Context) takeSlots() error {
	for _, slot := range c.slots {
		if err := c.cs.takeSlot(slot); err != nil {
			return err
		}
	}
	return nil
}

func (cs *callState) takeSlot(slot *branchSlot) error {
	g := slot.group
	cs.mu.Lock()
	if g.hasPlaceLocked(slot.index) {
		cs.mu.Unlock()
		return nil
	}
	w := &slotWaiter{index: slot.index, ch: make(chan struct{})}
	g.slotWait = append(g.slotWait, w)
	cs.leaveLocked()
	quiet := cs.quiet
	cs.mu.Unlock()
	select {
	case <-w.ch:
		return nil
	case <-quiet:
		return errSuspend
	case <-cs.ended:
		return errEnded
	}
}

// hasPlaceLocked reports whether fewer than limit branches before index have not ended.
func (g *groupRun) hasPlaceLocked(index int) bool {
	ahead := 0
	for _, done := range g.finished[:index] {
		if !done {
			ahead++
		}
	}
	return ahead < g.limit
}

// grantLocked wakes the branches that have a place now. They count as working from here, so the
// count never passes 0 in between.
func (g *groupRun) grantLocked() {
	if g.cs.isQuiet {
		return
	}
	waiting := g.slotWait[:0]
	for _, w := range g.slotWait {
		if g.hasPlaceLocked(w.index) {
			g.cs.working++
			close(w.ch)
			continue
		}
		waiting = append(waiting, w)
	}
	g.slotWait = waiting
}

// Select waits for the first of several waits. Strait decides it: the row of the select says which
// wait resolved first, and its result.
func (c *Context) Select(name string, waits map[string]Wait) (string, jsontext.Value, error) {
	if err := c.checkSelect(name, waits); err != nil {
		return "", nil, err
	}
	cs := c.cs
	id := c.next(name)
	row, err := cs.lookup(id, typeSelect)
	if err != nil {
		return "", nil, err
	}
	if row == nil {
		if row, err = c.saveSelect(id, waits); err != nil {
			return "", nil, err
		}
	}
	if !row.final() {
		if row, err = cs.block(c, id); err != nil {
			return "", nil, err
		}
	}
	if row.State == stateFailed {
		return row.DecidedBy, nil, errorFromBody(row.Error, id.key())
	}
	if row.TimedOut {
		return row.DecidedBy, jsontext.Value("null"), nil
	}
	value, err := cs.rowResult(c.ctx, row)
	return row.DecidedBy, value, err
}

func (c *Context) checkSelect(name string, waits map[string]Wait) error {
	if !validName(name) {
		return invalidStep("the step name %q is not valid", name)
	}
	most := min(c.cs.call.Limits.Branches, maxBranches)
	if len(waits) == 0 || len(waits) > most {
		return invalidStep("a select has 1 to %d waits", most)
	}
	for label := range waits {
		if !validName(label) {
			return invalidStep("the label %q is not valid", label)
		}
		if err := waits[label].err; err != nil {
			return err
		}
	}
	return nil
}

// saveSelect saves the new row of a select, with one wait per label.
func (c *Context) saveSelect(id stepID, waits map[string]Wait) (*Row, error) {
	if err := c.cs.newWork(c); err != nil {
		return nil, err
	}
	bodies := make(map[string]*WaitBody, len(waits))
	for label := range waits {
		wait := waits[label]
		if err := wait.prepare(c); err != nil {
			return nil, err
		}
		bodies[label] = &wait.body
	}
	write := &StepWrite{Branch: id.branch, Name: id.name, Counter: id.counter, Type: typeSelect, State: stateWaiting, Branches: bodies}
	return c.cs.save(write)
}
