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
	voter, scope, err := s.voter(ctx, scope, actor)
	if err != nil {
		return nil, err
	}
	ctx = store.ProjectScopedContext(ctx, scope.ProjectID())

	c, stands, err := s.judge(ctx, scope, actor, voter, answer)
	if err != nil || stands != nil {
		return stands, err
	}
	decided, err := s.write(ctx, scope, actor, voter, answer, c.Approval)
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

// voter returns what the statements need to know about the actor. It refuses
// everybody who can be refused without a read; the permissions of a person are
// read with the approval, and authorize checks them. The scope is narrowed to the
// environment of an environment-bound key.
func (s *Service) voter(ctx context.Context, scope store.TenantScope, actor access.Actor) (store.ApprovalVoter, store.TenantScope, error) {
	none := store.ApprovalVoter{}
	if scope == nil || scope.ProjectID() == "" {
		return none, nil, store.ErrMissingScope
	}
	// These tokens belong to a run or to a browser tab that watches one. A run
	// must not answer for itself, whatever its token says.
	if actor.ID == "" || actor.Kind == access.KindRunToken || actor.Kind == access.KindSSEToken {
		return none, nil, ErrNotApprover
	}
	// What no role could allow is refused here: another project, a key without the
	// scope, a person whose session may not use the permission.
	if err := s.authorize(ctx, scope, actor, []string{domain.PermissionAll}); err != nil {
		return none, nil, err
	}
	voter := store.ApprovalVoter{ActorID: actor.ID, Keys: []string{actor.ID, anyMember}}
	if actor.Kind == access.KindUser {
		voter.Permission = s.permission
	}
	scope, err := actorScope(scope, actor)
	if err != nil {
		return none, nil, fmt.Errorf("decide approval: %w", err)
	}
	return voter, scope, nil
}

// authorize checks the approve permission. granted is what the role of a person
// grants now, read from the tables: a cache would let somebody decide after they
// were removed.
func (s *Service) authorize(ctx context.Context, scope store.TenantScope, actor access.Actor, granted []string) error {
	request := access.Request{Permission: s.permission, ProjectID: scope.ProjectID()}
	if err := access.Authorize(ctx, roleNow(granted), actor, request); err != nil {
		return fmt.Errorf("decide approval: %w", err)
	}
	return nil
}

// roleNow are the permissions that were read together with an approval.
type roleNow []string

var _ access.Permissions = roleNow(nil)

// RolePermissions implements access.Permissions.
func (r roleNow) RolePermissions(context.Context, string, string) ([]string, error) { return r, nil }

// PolicyAllows implements access.Permissions. A policy names one resource, and the
// approve permission is asked for the whole project.
func (roleNow) PolicyAllows(context.Context, string, string, string, access.Resource) bool {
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

// look reads the approval and what the person's role grants. Somebody without the
// permission gets the same refusal whether or not the approval exists.
func (s *Service) look(
	ctx context.Context, scope store.TenantScope, actor access.Actor, voter store.ApprovalVoter, approvalID string,
) (*store.ApprovalCase, error) {
	c, err := (*store.ApprovalCase)(nil), store.ErrApprovalMissing
	if uuid.Validate(approvalID) == nil {
		c, err = s.reads.GetApprovalCase(ctx, scope, approvalID, voter)
	}
	if err == nil {
		return c, s.authorize(ctx, scope, actor, c.Permissions)
	}
	if !errors.Is(err, store.ErrApprovalMissing) {
		return nil, fmt.Errorf("read approval: %w", err)
	}
	if actor.Kind == access.KindUser {
		project, err := store.NewProjectScope(scope.ProjectID())
		if err != nil {
			return nil, err
		}
		granted, err := s.reads.GetApproverPermissionsScoped(ctx, project, actor.ID)
		if err != nil {
			return nil, fmt.Errorf("read permissions: %w", err)
		}
		if err := s.authorize(ctx, scope, actor, granted); err != nil {
			return nil, err
		}
	}
	return nil, ErrApprovalNotFound
}

// judge looks at the approval and applies the rules. It returns the answer that
// stands when the caller is repeating it, and records an attempt by somebody who
// may not decide.
func (s *Service) judge(
	ctx context.Context, scope store.TenantScope, actor access.Actor, voter store.ApprovalVoter, answer Answer,
) (*store.ApprovalCase, *Decided, error) {
	c, err := s.look(ctx, scope, actor, voter, answer.ApprovalID)
	if err != nil {
		return nil, nil, err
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
	if !mayAnswer(c, actor) {
		return false, hiddenRefusalError{}
	}
	if err := checkWaiting(c); err != nil {
		return false, err
	}
	if answer.Verdict == VerdictEditThenApprove {
		return false, invalid(ErrInvalidEdit, "this approval has no input to edit")
	}
	if answer.Verdict == VerdictApprove && !mayApprove(c, actor) {
		return false, invalid(ErrNotApprover, "you cannot approve what you asked for")
	}
	return false, checkReason(answer.Verdict, answer.ReasonCode, c.ReasonCodes)
}

// mayAnswer says the actor is an approver now. A held action needs a person. A
// pipeline step takes a key or a machine that has the permission.
func mayAnswer(c *store.ApprovalCase, actor access.Actor) bool {
	return c.Eligible && (c.Approval.ActionID == "" || actor.Kind == access.KindUser)
}

// mayApprove says an approver may approve, and not only reject: they did not ask
// for the approval and are not the person the run acts for, or the project allows
// that.
func mayApprove(c *store.ApprovalCase, actor access.Actor) bool {
	return c.AllowSelfApproval || actor.ID != c.Approval.RequestedBy && actor.ID != c.Approval.OnBehalfOf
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
	ctx context.Context, scope store.TenantScope, actor access.Actor, voter store.ApprovalVoter, answer Answer, asked Approval,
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
		// What the next statement reads about the right to decide cannot change until
		// the transaction ends.
		if actor.Kind == access.KindUser {
			if err := q.HoldApprovalRights(ctx, scope, actor.ID, asked.RouteID); err != nil {
				return err
			}
		}
		if decided, err = storeAnswer(ctx, q, scope, actor, voter, answer); err != nil {
			return err
		}
		done, err := answered(actor, decided)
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

// storeAnswer writes the answer, or returns errAnswerLost when the approval no
// longer takes it.
func storeAnswer(
	ctx context.Context, q *store.Queries, scope store.TenantScope, actor access.Actor, voter store.ApprovalVoter, answer Answer,
) (*Decided, error) {
	state := StateApproved
	if answer.Verdict == VerdictReject {
		state = StateRejected
	}
	approval, decision, won, err := q.DecideApproval(ctx, scope, voter, state, Decision{
		ApprovalID: answer.ApprovalID, ActorType: string(actor.Kind), Decision: string(answer.Verdict), ReasonCode: answer.ReasonCode,
		Note: answer.Note, Channel: answer.Channel, IdempotencyKey: answer.IdempotencyKey,
	})
	if err != nil {
		return nil, err
	}
	if !won || approval == nil || decision == nil {
		return nil, errAnswerLost
	}
	return &Decided{Approval: *approval, Decision: *decision}, nil
}

// authenticated adds to details that the actor's request came with the internal secret, if it did.
func authenticated(actor access.Actor, details map[string]any) map[string]any {
	if actor.InternalSecret {
		details[domain.AuditDetailAuthenticatedWith] = domain.AuditInternalSecret
	}
	return details
}

func answered(actor access.Actor, d *Decided) (effects, error) {
	action := ActionApproved
	if d.Approval.State == StateRejected {
		action = ActionRejected
	}
	written, err := entry(action, d.Decision.ActorID, d.Decision.ActorType, &d.Approval, authenticated(actor, map[string]any{
		"decision_id": d.Decision.ID, "channel": d.Decision.Channel, "route_id": d.Approval.RouteID,
	}))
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
	if s.callerRecords {
		return nil
	}
	refused, err := entry(ActionRefused, actor.ID, string(actor.Kind), a, authenticated(actor, map[string]any{"verdict": string(answer.Verdict)}))
	if err != nil {
		return err
	}
	return s.runs.InTx(ctx, func(ctx context.Context, tx Tx) error {
		again := *refused
		return writeRecord(ctx, tx.Queries(), []*domain.AuditEvent{&again})
	})
}
