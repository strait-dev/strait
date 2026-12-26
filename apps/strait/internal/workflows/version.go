package workflows

import (
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// Code that changes under a run (specs/workflowversion). The client walks the code over the journal before it runs
// any new step and answers code_changed on a mismatch; the server checks the same count twice: in the first save
// of a call (met against the rows other claims saved, in the save statement) and at the end of a completed call
// (met against every row), so code that became shorter does not complete over rows it never met.

// The wait before the next call of a run whose endpoint answered version_gone and named no version the run can
// move to: 1 s, doubling to 60 s, so a deploy under way makes no hot loop (protocol, section 8).
const (
	versionGoneFirstWait = time.Second
	versionGoneMaxWait   = time.Minute
)

// VersionGoneDelay is the wait after the gone-th version_gone answer in a row.
func VersionGoneDelay(gone int) time.Duration {
	wait := versionGoneFirstWait
	for i := 1; i < gone && wait < versionGoneMaxWait; i++ {
		wait *= 2
	}
	return min(wait, versionGoneMaxWait)
}

// versionGone decides the end of a call whose endpoint does not have the code of the run's version. It is never a
// failed call: no attempt is spent and nothing ends the run (rule 7). With hold the run is paused with an alert
// until a person or a registration of its version lets it go on. Otherwise the store pins the run to the named
// version when that one is registered, and calls it at once; the check of the journal then protects the run.
func (d decider) versionGone(state store.WorkflowCallState, codeVersion string) store.WorkflowCallMove {
	if d.goneFor(state) == domain.VersionGoneHold {
		return store.WorkflowCallMove{
			To:          domain.RunStatePaused,
			VersionGone: &store.WorkflowVersionGone{CodeVersion: codeVersion, Hold: true},
		}
	}
	now := d.now
	return store.WorkflowCallMove{
		To: domain.RunStateQueued,
		// The store sets the time from the answers in a row; this one is for a store that cannot count.
		DueAt: new(now.Add(versionGoneFirstWait)),
		VersionGone: &store.WorkflowVersionGone{
			CodeVersion: codeVersion,
			DueAt:       func(gone int) time.Time { return now.Add(VersionGoneDelay(gone)) },
		},
	}
}

// goneFor is the policy a version_gone end decides with: the one the store read under the lock of the run when it
// did, else the one the call read when it started. A registration may change the policy while the call runs, and a
// run held on the old copy under move_on would wait for a person (specs/workflowrelease, NoHeldUnderMoveOn).
func (d decider) goneFor(state store.WorkflowCallState) domain.VersionGonePolicy {
	if state.VersionGone != "" {
		return state.VersionGone
	}
	return d.gone
}

// unserved decides the end of a call that reached no worker. It spends no attempt. A version gone for a minute
// is answered as the version_gone of an HTTP call. Otherwise the run waits, 1 s doubling to 60 s on the count of
// version_gone answers in a row, and keeps its version: the store pins it to no other, since none is named. With
// no worker of the workflow at all it stays queued even with hold, because no other version is there to move to
// (protocol, section 8). A pause asked for meanwhile wins, and a paused run waits for no time.
func (d decider) unserved(state store.WorkflowCallState, u Unserved) store.WorkflowCallMove {
	if u.Gone {
		return d.pausable(state, d.versionGone(state, u.Other))
	}
	now := d.now
	move := d.pausable(state, store.WorkflowCallMove{
		To:    domain.RunStateQueued,
		DueAt: new(now.Add(versionGoneFirstWait)),
		VersionGone: &store.WorkflowVersionGone{
			DueAt: func(gone int) time.Time { return now.Add(VersionGoneDelay(gone)) },
		},
	})
	if move.To == domain.RunStatePaused {
		move.VersionGone = nil
	}
	return move
}

// codeChangedMove ends a run whose code no longer matches its journal: dead letter at once, with no retry, no
// timer and no new attempt (rule 6).
func codeChangedMove(message string) store.WorkflowCallMove {
	return store.WorkflowCallMove{
		To: domain.RunStateDeadLetter, Reason: domain.FailureReasonCodeChanged, Error: message,
	}
}

// endCheck compares, for a completed call, the rows the code met with the rows of the journal (rule 2). A
// difference means the code returned before rows it never met: the run did not complete, its code changed.
func (d decider) endCheck(state store.WorkflowCallState) (store.WorkflowCallMove, bool) {
	o := d.end.Outcome
	if o == nil || o.Outcome != OutcomeCompleted || o.Met == nil || *o.Met == state.Rows {
		return store.WorkflowCallMove{}, false
	}
	return codeChangedMove(fmt.Sprintf("the code met %d of the %d saved steps and returned", *o.Met, state.Rows)), true
}

// countsRows says whether the end of the call compares the journal with what the code met.
func (c CallEnd) countsRows() bool {
	return c.Outcome != nil && c.Outcome.Outcome == OutcomeCompleted && c.Outcome.Met != nil
}

// checkPatched holds a marker of step.patched to its form: name is its id, counter 0 (one marker for each id in a
// branch path), and no result. A second marker of one id would let two answers stand in one run.
func checkPatched(step *StepWrite, field string) *ProtocolError {
	if domain.StepType(step.Type) != domain.StepTypePatched {
		return nil
	}
	if step.Counter != 0 {
		return refuse(CodeBadRequest, field+".counter", "a patched marker has counter 0")
	}
	if step.Result != nil {
		return refuse(CodeBadRequest, field+".result", "a patched marker has no result")
	}
	return nil
}
