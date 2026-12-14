package approvals

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// Handles reports whether the timer is one of an approval, to be passed to
// FireTimers.
func Handles(t store.Timer) bool {
	return t.Kind == store.TimerApprovalExpiry || t.Kind == store.TimerApprovalEscalation
}

// TimerKinds are the kinds of timer FireTaken fires.
func (s *Service) TimerKinds() []store.TimerKind {
	return []store.TimerKind{store.TimerApprovalExpiry, store.TimerApprovalEscalation}
}

// FireTaken takes timers and applies them in one transaction of the owner of the
// runs. It returns the timers of the last try, also with an error, so the timer
// driver can tell which of them failed.
func (s *Service) FireTaken(
	ctx context.Context, take func(context.Context, *store.Queries) ([]store.Timer, error),
) ([]store.Timer, error) {
	var taken []store.Timer
	err := s.runs.InTx(ctx, func(ctx context.Context, tx Tx) (err error) {
		if taken, err = take(ctx, tx.Queries()); err != nil {
			return err
		}
		return s.FireTimers(ctx, tx, taken)
	})
	return taken, err
}

// step is what the clock asks of an approval that waits.
type step int

const (
	stepNone step = iota
	stepExpire
	stepApprove
	stepEscalate
)

// due says what is due at now. It goes by the times in the row and not by which
// timer fired, so a late timer, or one that fires twice, does what is right now
// or nothing.
func due(a *Approval, now time.Time) step {
	passed := func(at *time.Time) bool { return at != nil && !at.After(now) }
	if passed(a.ExpiresAt) {
		if a.TimeoutOutcome == string(TimeoutApprove) {
			return stepApprove
		}
		return stepExpire
	}
	if passed(a.EscalateAt) && a.EscalatedAt == nil {
		return stepEscalate
	}
	return stepNone
}

// FireTimers applies the timers of approvals that came due, in the transaction
// that took their rows. An approval that has its answer is left alone.
func (s *Service) FireTimers(ctx context.Context, tx Tx, timers []store.Timer) error {
	ids := lo.Uniq(lo.FilterMap(timers, func(t store.Timer, _ int) (string, bool) { return t.SubjectID, Handles(t) }))
	if len(ids) == 0 {
		return nil
	}
	system, q := store.NewSystemScope("approval timers"), tx.Queries()
	runs, err := q.RunsOfApprovals(ctx, system, ids)
	if err != nil || len(runs) == 0 {
		return err
	}
	open, err := tx.LockRuns(ctx, runs)
	if err != nil {
		return fmt.Errorf("lock runs of approvals: %w", err)
	}
	pending, now, err := q.LockPendingApprovals(ctx, system, ids)
	if err != nil {
		return err
	}

	ends, escalations := planTimers(pending, open, now)
	done, err := changeDue(ctx, q, system, ends, escalations)
	if err != nil {
		return err
	}
	return s.apply(ctx, q, tx.Wake, done)
}

func changeDue(
	ctx context.Context, q *store.Queries, system store.SystemScope, ends []store.ApprovalEnd, escalations []string,
) (effects, error) {
	var done effects
	if len(ends) > 0 {
		ended, err := q.EndApprovals(ctx, system, ends)
		if err != nil {
			return effects{}, err
		}
		if err := done.ended(ended); err != nil {
			return effects{}, err
		}
	}
	if len(escalations) > 0 {
		escalated, err := q.EscalateApprovals(ctx, system, escalations)
		if err != nil {
			return effects{}, err
		}
		if err := done.escalated(escalated); err != nil {
			return effects{}, err
		}
	}
	return done, nil
}

func planTimers(pending []Approval, open []Run, now time.Time) (ends []store.ApprovalEnd, escalations []string) {
	for i := range pending {
		a := &pending[i]
		// The end of a run cancels its approvals, so this is one that got away.
		if !slices.Contains(open, Run{ProjectID: a.ProjectID, RunID: a.RunID}) {
			ends = append(ends, store.ApprovalEnd{ID: a.ID, State: StateCanceled, ReasonCode: ReasonRunEnded})
			continue
		}
		switch due(a, now) {
		case stepExpire:
			ends = append(ends, store.ApprovalEnd{ID: a.ID, State: StateExpired, ReasonCode: ReasonTimedOut})
		case stepApprove:
			ends = append(ends, store.ApprovalEnd{ID: a.ID, State: StateApproved, ReasonCode: ReasonAutoApprovedOnTimeout})
		case stepEscalate:
			escalations = append(escalations, a.ID)
		case stepNone:
		}
	}
	return ends, escalations
}

// CancelRuns cancels the approvals of runs that end. The caller ends the runs in
// the transaction q is bound to and holds their locks. It wakes nothing. It
// appends to the Record, so call it after the other locks of the transaction.
func (s *Service) CancelRuns(ctx context.Context, q *store.Queries, scope store.ProjectScope, runIDs []string) error {
	if len(runIDs) == 0 {
		return nil
	}
	canceled, err := q.CancelApprovalsOfRuns(ctx, scope, runIDs, ReasonRunEnded)
	if err != nil {
		return err
	}
	var done effects
	if err := done.ended(canceled); err != nil {
		return err
	}
	return s.apply(ctx, q, nil, done)
}

// effects are what follows from approvals that changed without a person.
type effects struct {
	notices  []Notice
	outcomes []Outcome
	entries  []*domain.AuditEvent
}

func (e *effects) ended(approvals []Approval) error {
	for i := range approvals {
		a := &approvals[i]
		action, details := ActionExpired, map[string]any(nil)
		switch a.State {
		case StateCanceled:
			action = ActionCanceled
		case StateApproved:
			// Nobody looked at this one. The entry says so in its name and its data.
			action, details = ActionAutoApproved, map[string]any{"approved_by_timeout": true, "approvers": a.Approvers}
		}
		written, err := entry(action, actorSystem, actorTypeSystem, a, details)
		if err != nil {
			return err
		}
		e.entries = append(e.entries, written)
		e.notices = append(e.notices, Notice{Event: endEvent(a.State), Approval: *a})
		if a.State != StateCanceled {
			e.outcomes = append(e.outcomes, Outcome{Approval: *a})
		}
	}
	return nil
}

func (e *effects) escalated(approvals []Approval) error {
	for i := range approvals {
		a := &approvals[i]
		written, err := entry(ActionEscalated, actorSystem, actorTypeSystem, a, map[string]any{
			"escalate_to": a.EscalateTo, "expires_at": a.ExpiresAt,
		})
		if err != nil {
			return err
		}
		e.entries = append(e.entries, written)
		e.notices = append(e.notices, Notice{Event: EventEscalated, Approval: *a})
	}
	return nil
}

// apply writes the effects, the Record last.
func (s *Service) apply(ctx context.Context, q *store.Queries, wake func(context.Context, []Outcome) error, done effects) error {
	if err := s.notify(ctx, q, done.notices); err != nil {
		return err
	}
	if len(done.outcomes) > 0 && wake != nil {
		if err := wake(ctx, done.outcomes); err != nil {
			return fmt.Errorf("wake runs: %w", err)
		}
	}
	return writeRecord(ctx, q, done.entries)
}
