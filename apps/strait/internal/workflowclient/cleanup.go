package workflowclient

import (
	"context"
	"encoding/json/jsontext"
	"net/url"
	"slices"
	"strconv"
	"time"
)

// executeCleanup is a cleanup call. It walks the function over the journal of the ended run, runs
// nothing and stops at the first missing row, which collects the cleanups. Then it runs them from
// the highest order down, each saved as a step of type cleanup with the key of its defer row.
func (cs *callState) executeCleanup(ctx context.Context, workflow Workflow, input jsontext.Value) *Outcome {
	defers, out := cs.collectDefers(ctx, workflow, input)
	if out != nil {
		return out
	}
	if err := cs.loadJournal(ctx, cs.call.Journal, cs.call.Next, nil); err != nil {
		return &Outcome{Outcome: OutcomeStopped, Message: "the journal of the cleanup run could not be read"}
	}
	failed, stopped := cs.runDefers(ctx, defers)

	cs.mu.Lock()
	defer cs.mu.Unlock()
	met := len(cs.met)
	switch {
	case cs.end != nil:
		out := *cs.end
		out.Met = &met
		return &out
	case stopped || cs.halted || cs.pause:
		// A cleanup waits for its next try, or the call stopped to save: the cleanups are not over.
		return cs.pausedOutcomeLocked(met)
	case failed > 0:
		return &Outcome{Outcome: OutcomeFailed, Met: &met, Error: clientError(TypeCleanupFailed, strconv.Itoa(failed)+" cleanups failed").body()}
	}
	return &Outcome{Outcome: OutcomeCompleted, Met: &met}
}

// collectDefers walks the function over the journal of the ended run and returns its defers. Then
// it resets the state of the call for the journal of the cleanup run. A non-nil outcome ends the
// call.
func (cs *callState) collectDefers(ctx context.Context, workflow Workflow, input jsontext.Value) ([]deferred, *Outcome) {
	parent := cs.call.Cleanup
	cs.mu.Lock()
	cs.cleanupRun = true
	cs.mu.Unlock()
	if err := cs.loadJournal(ctx, parent.Journal, parent.Next, url.Values{"of": {"parent"}}); err != nil {
		return nil, &Outcome{Outcome: OutcomeStopped, Message: "the journal of the ended run could not be read"}
	}
	_, _ = cs.runRoot(ctx, workflow, input)

	cs.mu.Lock()
	defer cs.mu.Unlock()
	if cs.end != nil {
		out := *cs.end
		return nil, &out
	}
	defers := slices.Clone(cs.defers)
	cs.rows = make(map[stepID]*Row)
	cs.retryAt = make(map[stepID]time.Time)
	cs.met = make(map[stepID]struct{})
	cs.cleanupRun = false
	cs.decided = true
	cs.working, cs.rootDone, cs.isQuiet, cs.quiet = 1, false, false, make(chan struct{})
	slices.SortStableFunc(defers, func(a, b deferred) int { return b.order - a.order })
	return defers, nil
}

// runDefers runs the cleanups in order and returns how many failed, and whether a control error
// stopped them: the call ended, must stop to save, or a cleanup waits for its next try.
func (cs *callState) runDefers(ctx context.Context, defers []deferred) (failed int, stopped bool) {
	root := &Context{cs: cs, ctx: ctx}
	for _, d := range defers {
		fn := d.fn
		//nolint:contextcheck // saves run under the context the call owns, which ctx is
		_, err := root.runStep(d.id, typeCleanup, func(ctx context.Context, step StepInfo) (any, error) {
			return nil, fn(ctx, step)
		}, stepOptions{})
		if isControl(err) {
			return failed, true
		}
		if err != nil {
			failed++
		}
	}
	return failed, false
}
