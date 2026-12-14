package approvals

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/google/uuid"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

// Verdict is what a person answers.
type Verdict string

const (
	VerdictApprove Verdict = "approve"
	VerdictReject  Verdict = "reject"
	// VerdictEditThenApprove changes the input of the action before it runs. A
	// pipeline step has no input, and there is no other subject yet, so it is
	// always refused with ErrInvalidEdit.
	VerdictEditThenApprove Verdict = "edit_then_approve"
)

const (
	maxNote           = 2000
	maxIdempotencyKey = 255
)

// Answer is one answer to an approval.
type Answer struct {
	ApprovalID string
	Verdict    Verdict
	ReasonCode string
	// Note is kept with the decision and is not part of the Record.
	Note string
	// Channel is the name of the channel the answer came through, which must be
	// one that decides. Empty is the dashboard.
	Channel string
	// IdempotencyKey makes a repeat return the first answer, whatever it asks for.
	// Without one, a repeat of the same verdict does.
	IdempotencyKey string
}

// Decided is the answer that stands.
type Decided struct {
	Approval Approval
	Decision Decision
	// Repeated says the caller had given this answer before and nothing changed.
	Repeated bool
}

// Decide answers an approval. Of an answer, an expiry and a cancellation exactly
// one wins. The answer, the state, the event, the Record entry, the notices and
// the wake of the run are one transaction.
//
// Somebody who may not decide gets an error that reads as if the approval did not
// exist, and the attempt is in the Record.
func (s *Service) Decide(ctx context.Context, scope store.TenantScope, actor access.Actor, answer Answer) (*Decided, error) {
	if err := s.checkAnswer(&answer); err != nil {
		return nil, err
	}
	voter, scope, err := s.voter(ctx, s.reads, scope, actor)
	if err != nil {
		return nil, err
	}
	ctx = store.ProjectScopedContext(ctx, scope.ProjectID())
	if uuid.Validate(answer.ApprovalID) != nil {
		return nil, ErrApprovalNotFound
	}

	c, stands, err := s.judge(ctx, scope, actor, voter, answer)
	if err != nil || stands != nil {
		return stands, err
	}
	decided, err := s.write(ctx, scope, actor, answer, c.Approval)
	if !errors.Is(err, errAnswerLost) {
		return decided, err
	}
	// Something else ended the approval between the look and the write. The rules
	// now say what.
	_, stands, err = s.judge(ctx, scope, actor, voter, answer)
	if err != nil || stands != nil {
		return stands, err
	}
	return nil, invalid(ErrAlreadyDecided, "the run has ended")
}

func (s *Service) checkAnswer(a *Answer) error {
	if !slices.Contains([]Verdict{VerdictApprove, VerdictReject, VerdictEditThenApprove}, a.Verdict) {
		return invalid(ErrInvalidRequest, "%q is not a verdict", a.Verdict)
	}
	if len(a.Note) > maxNote {
		return invalid(ErrInvalidRequest, "note is longer than %d bytes", maxNote)
	}
	if len(a.IdempotencyKey) > maxIdempotencyKey {
		return invalid(ErrInvalidRequest, "idempotency key is longer than %d bytes", maxIdempotencyKey)
	}
	if a.Channel == "" {
		a.Channel = ChannelDashboard
	}
	if !slices.ContainsFunc(s.channels, func(c Channel) bool { return c.Name() == a.Channel && c.Decides() }) {
		return invalid(ErrInvalidRequest, "channel %q takes no answers", a.Channel)
	}
	return nil
}

// voter checks the approve permission, before anything is read about the
// approval, and returns the approver entries the actor matches. The scope is
// narrowed to the environment of an environment-bound key.
func (s *Service) voter(ctx context.Context, q *store.Queries, scope store.TenantScope, actor access.Actor) (store.ApprovalVoter, store.TenantScope, error) {
	none := store.ApprovalVoter{}
	if scope == nil || scope.ProjectID() == "" {
		return none, nil, store.ErrMissingScope
	}
	// These tokens belong to a run or to a browser tab that watches one. A run
	// must not answer for itself, whatever its token says.
	if actor.ID == "" || actor.Kind == access.KindRunToken || actor.Kind == access.KindSSEToken {
		return none, nil, ErrNotApprover
	}
	roles := &rolesInTables{q: q}
	if err := access.Authorize(ctx, roles, actor, access.Request{Permission: s.permission, ProjectID: scope.ProjectID()}); err != nil {
		return none, nil, fmt.Errorf("decide approval: %w", err)
	}
	scope, err := actorScope(scope, actor)
	if err != nil {
		return none, nil, fmt.Errorf("decide approval: %w", err)
	}
	keys := []string{actor.ID, anyMember}
	if slices.Contains(roles.granted, domain.ScopeAll) {
		keys = append(keys, anyAdmin)
	}
	return store.ApprovalVoter{ActorID: actor.ID, Keys: keys}, scope, nil
}

// rolesInTables reads what a person was granted as it is now. A cache would let
// somebody decide after they were removed.
type rolesInTables struct {
	q *store.Queries
	// granted is what the last read found, nil for an actor who is no person.
	granted []string
}

var _ access.Permissions = (*rolesInTables)(nil)

// RolePermissions implements access.Permissions.
func (r *rolesInTables) RolePermissions(ctx context.Context, projectID, userID string) ([]string, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	r.granted, err = r.q.GetUserPermissionsScoped(store.ProjectScopedContext(ctx, projectID), scope, userID)
	return r.granted, err
}

// PolicyAllows implements access.Permissions. A policy names one resource, and the
// approve permission is asked for the whole project.
func (*rolesInTables) PolicyAllows(context.Context, string, string, string, access.Resource) bool {
	return false
}

// actorScope narrows scope to the environment of an environment-bound key.
func actorScope(scope store.TenantScope, actor access.Actor) (store.TenantScope, error) {
	if actor.EnvironmentID == "" {
		return scope, nil
	}
	bound, err := store.NewScope(scope.ProjectID(), actor.EnvironmentID)
	if err != nil {
		return nil, err
	}
	if outer, ok := scope.(store.Scope); ok && outer != bound {
		return nil, store.ErrScopeMismatch
	}
	return bound, nil
}

// judge reads the approval and applies the rules. It returns the answer that
// stands when the caller is repeating it, and records an attempt by somebody who
// may not decide.
func (s *Service) judge(
	ctx context.Context, scope store.TenantScope, actor access.Actor, voter store.ApprovalVoter, answer Answer,
) (*store.ApprovalCase, *Decided, error) {
	c, err := s.reads.GetApprovalCase(ctx, scope, answer.ApprovalID, voter)
	if errors.Is(err, store.ErrApprovalMissing) {
		return nil, nil, ErrApprovalNotFound
	}
	if err != nil {
		return nil, nil, fmt.Errorf("decide approval: %w", err)
	}
	repeated, err := rule(c, actor, answer)
	if errors.Is(err, ErrNotApprover) {
		if recordErr := s.recordRefusal(ctx, actor, &c.Approval, answer); recordErr != nil {
			return nil, nil, fmt.Errorf("record refused decision: %w", recordErr)
		}
	}
	if err != nil {
		return nil, nil, err
	}
	if repeated {
		return c, &Decided{Approval: c.Approval, Decision: *c.Decision, Repeated: true}, nil
	}
	return c, nil, nil
}

// rule says whether the answer may be given. It reports true when it was given
// already, by the same actor. Until it knows that the actor is an approver it
// says nothing that tells the approval exists.
func rule(c *store.ApprovalCase, actor access.Actor, answer Answer) (repeated bool, err error) {
	if d := c.Decision; d != nil && d.ActorID == actor.ID && repeats(d, answer) {
		return true, nil
	}
	// A held action needs a person. A pipeline step takes a key or a machine that
	// has the permission.
	if !c.Eligible || c.Approval.ActionID != "" && actor.Kind != access.KindUser {
		return false, hiddenRefusalError{}
	}
	if err := checkWaiting(c); err != nil {
		return false, err
	}
	if answer.Verdict == VerdictEditThenApprove {
		return false, invalid(ErrInvalidEdit, "this approval has no input to edit")
	}
	if answer.Verdict == VerdictApprove && !c.AllowSelfApproval && isOwn(&c.Approval, actor) {
		return false, invalid(ErrNotApprover, "you cannot approve what you asked for")
	}
	return false, checkReason(answer.Verdict, answer.ReasonCode, c.ReasonCodes)
}

// isOwn says the actor asked for the approval, or is the person the run acts for.
func isOwn(a *Approval, actor access.Actor) bool {
	return actor.ID == a.RequestedBy || actor.ID == a.OnBehalfOf
}

func repeats(d *Decision, answer Answer) bool {
	return answer.IdempotencyKey != "" && d.IdempotencyKey == answer.IdempotencyKey || d.Decision == string(answer.Verdict)
}

func checkWaiting(c *store.ApprovalCase) error {
	switch c.Approval.State {
	case StatePending:
		if c.Lapsed {
			return ErrExpired
		}
		return nil
	case StateExpired:
		return ErrExpired
	case StateCanceled:
		return invalid(ErrAlreadyDecided, "the run has ended")
	default:
		return invalid(ErrAlreadyDecided, "it is %s", c.Approval.State)
	}
}

// errAnswerLost means the approval ended, or its run did, before the answer was
// written.
var errAnswerLost = errors.New("approval ended before the answer was written")

func (s *Service) write(
	ctx context.Context, scope store.TenantScope, actor access.Actor, answer Answer, asked Approval,
) (*Decided, error) {
	var decided *Decided
	err := s.runs.InTx(ctx, func(ctx context.Context, tx Tx) error {
		decided = nil
		open, err := tx.LockRuns(ctx, []Run{{ProjectID: asked.ProjectID, RunID: asked.RunID}})
		if err != nil {
			return fmt.Errorf("lock run: %w", err)
		}
		if len(open) == 0 {
			return errAnswerLost
		}
		q := tx.Queries()
		voter, scope, err := s.heldVoter(ctx, q, scope, actor, asked.RouteID)
		if err != nil {
			return err
		}
		state := StateApproved
		if answer.Verdict == VerdictReject {
			state = StateRejected
		}
		approval, decision, won, err := q.DecideApproval(ctx, scope, voter, state, Decision{
			ApprovalID: asked.ID, ActorType: string(actor.Kind), Decision: string(answer.Verdict), ReasonCode: answer.ReasonCode,
			Note: answer.Note, Channel: answer.Channel, IdempotencyKey: answer.IdempotencyKey,
		})
		if err != nil {
			return err
		}
		if !won {
			return errAnswerLost
		}
		decided = &Decided{Approval: *approval, Decision: *decision}
		done, err := answered(decided)
		if err != nil {
			return err
		}
		return s.apply(ctx, q, tx.Wake, done)
	})
	if err != nil {
		return nil, fmt.Errorf("decide approval: %w", err)
	}
	return decided, nil
}

// heldVoter is voter in the transaction of the answer: what it reads about a
// person cannot change until the transaction ends.
func (s *Service) heldVoter(
	ctx context.Context, q *store.Queries, scope store.TenantScope, actor access.Actor, routeID string,
) (store.ApprovalVoter, store.TenantScope, error) {
	if actor.Kind == access.KindUser {
		if err := q.HoldApprovalRights(ctx, scope, actor.ID, routeID); err != nil {
			return store.ApprovalVoter{}, nil, err
		}
	}
	return s.voter(ctx, q, scope, actor)
}

func answered(d *Decided) (effects, error) {
	action := ActionApproved
	if d.Approval.State == StateRejected {
		action = ActionRejected
	}
	written, err := entry(action, d.Decision.ActorID, d.Decision.ActorType, &d.Approval, map[string]any{
		"decision_id": d.Decision.ID, "channel": d.Decision.Channel, "route_id": d.Approval.RouteID,
	})
	if err != nil {
		return effects{}, err
	}
	return effects{
		notices:  []Notice{{Event: endEvent(d.Approval.State), Approval: d.Approval, DecidedBy: d.Decision.ActorID}},
		outcomes: []Outcome{{Approval: d.Approval, Decision: &d.Decision}},
		entries:  []*domain.AuditEvent{written},
	}, nil
}

func (s *Service) recordRefusal(ctx context.Context, actor access.Actor, a *Approval, answer Answer) error {
	refused, err := entry(ActionRefused, actor.ID, string(actor.Kind), a, map[string]any{"verdict": string(answer.Verdict)})
	if err != nil {
		return err
	}
	return s.runs.InTx(ctx, func(ctx context.Context, tx Tx) error {
		again := *refused
		return writeRecord(ctx, tx.Queries(), []*domain.AuditEvent{&again})
	})
}

const maxInboxPage = 100

// Inbox returns the approvals that wait for the person's answer, newest first.
// before is the id the last page ended with, or empty.
func (s *Service) Inbox(ctx context.Context, scope store.TenantScope, actor access.Actor, limit int, before string) ([]Approval, error) {
	if actor.Kind != access.KindUser {
		return nil, ErrNotApprover
	}
	if before != "" && uuid.Validate(before) != nil {
		return nil, invalid(ErrInvalidRequest, "%q is not a page position", before)
	}
	voter, scope, err := s.voter(ctx, s.reads, scope, actor)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > maxInboxPage {
		limit = maxInboxPage
	}
	ctx = store.ProjectScopedContext(ctx, scope.ProjectID())
	waiting, err := s.reads.ListApprovalsForVoter(ctx, scope, voter, limit, before)
	if err != nil {
		return nil, fmt.Errorf("inbox: %w", err)
	}
	return waiting, nil
}
