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

// View is an approval as one person sees it.
type View struct {
	Approval Approval
	// Decision is the answer of a person, nil when there is none.
	Decision *Decision
	// Lapsed says the time to answer has passed, also while the timer that ends
	// the approval is late.
	Lapsed bool
	// CanApprove and CanReject say which answers the person may give now.
	CanApprove bool
	CanReject  bool
	// OwnCodes are the reason codes the project added. They fit both answers.
	OwnCodes []string
}

// Filter picks the approvals List returns.
type Filter struct {
	// State is one state, or empty for every one.
	State string
	// Waiting keeps those that wait for the caller's answer.
	Waiting bool
	// Before is the id the last page ended with, or empty.
	Before string
	Limit  int
}

// maxPage is a page of a caller that asks for a hundred, and the one more that
// tells them there is another.
const maxPage = 101

// check refuses a filter that is not one, and bounds the page.
func (f *Filter) check() error {
	if f.Before != "" && uuid.Validate(f.Before) != nil {
		return invalid(ErrInvalidRequest, "%q is not a page position", f.Before)
	}
	if f.State != "" && !slices.Contains([]string{StatePending, StateApproved, StateRejected, StateExpired, StateCanceled}, f.State) {
		return invalid(ErrInvalidRequest, "%q is not a state", f.State)
	}
	if f.Limit <= 0 || f.Limit > maxPage {
		f.Limit = maxPage
	}
	return nil
}

// OfStep returns the id of the approval a step of a run asked for. It says nothing
// about the right to see or answer it, which the calls that take the id check.
func (s *Service) OfStep(ctx context.Context, scope store.TenantScope, runID, stepRunID string) (string, error) {
	id, err := s.reads.GetApprovalIDOfStep(ctx, scope, runID, stepRunID)
	if err != nil {
		return "", err
	}
	if id == "" {
		return "", ErrApprovalNotFound
	}
	return id, nil
}

// Get returns an approval the caller may see: one they may answer, asked for or
// answered, and every one for an admin. Any other reads as missing.
func (s *Service) Get(ctx context.Context, scope store.TenantScope, actor access.Actor, approvalID string) (*View, error) {
	voter, scope, err := s.reader(scope, actor)
	if err != nil {
		return nil, err
	}
	if uuid.Validate(approvalID) != nil {
		return nil, ErrApprovalNotFound
	}
	c, err := s.reads.GetApprovalCase(store.ProjectScopedContext(ctx, scope.ProjectID()), scope, approvalID, voter)
	if err != nil {
		return nil, readError(err)
	}
	if !c.Eligible && !c.Involved && !seesAll(actor) {
		return nil, ErrApprovalNotFound
	}
	view := s.view(ctx, scope, actor, c)
	return &view, nil
}

// List returns the approvals the caller may see, newest first. See Get.
func (s *Service) List(ctx context.Context, scope store.TenantScope, actor access.Actor, f Filter) ([]View, error) {
	if err := f.check(); err != nil {
		return nil, err
	}
	voter, scope, err := s.reader(scope, actor)
	if err != nil {
		return nil, err
	}
	if f.Waiting && actor.Kind != access.KindUser {
		// The scopes of a key are not in the tables, so the statement cannot know.
		if err := s.authorize(ctx, scope, actor, nil); err != nil {
			return nil, nil //nolint:nilerr // Nothing waits for a caller who may not answer.
		}
	}
	cases, err := s.reads.ListApprovals(store.ProjectScopedContext(ctx, scope.ProjectID()), scope, voter, store.ApprovalFilter{
		State: f.State, Waiting: f.Waiting, StepsOnly: f.Waiting && actor.Kind != access.KindUser,
		All: seesAll(actor), Before: f.Before, Limit: f.Limit,
	})
	if err != nil {
		return nil, readError(err)
	}
	views := make([]View, len(cases))
	for i := range cases {
		views[i] = s.view(ctx, scope, actor, &cases[i])
	}
	return views, nil
}

// reader is voter for somebody who only looks: whether they may look is the
// caller's check, and the approve permission only decides what they may answer.
func (s *Service) reader(scope store.TenantScope, actor access.Actor) (store.ApprovalVoter, store.TenantScope, error) {
	if scope == nil || scope.ProjectID() == "" {
		return store.ApprovalVoter{}, nil, store.ErrMissingScope
	}
	if actor.Kind == access.KindRunToken || actor.Kind == access.KindSSEToken ||
		actor.Kind != access.KindInternal && actor.ProjectID != scope.ProjectID() {
		return store.ApprovalVoter{}, nil, ErrApprovalNotFound
	}
	scope, err := actorScope(scope, actor)
	if err != nil {
		return store.ApprovalVoter{}, nil, fmt.Errorf("read approvals: %w", err)
	}
	voter := store.ApprovalVoter{ActorID: actor.ID, Keys: []string{actor.ID, anyMember}}
	if actor.Kind == access.KindUser {
		voter.Permission = s.permission
	}
	return voter, scope, nil
}

// seesAll is for callers whose rights are not in a role. An admin's are, and the
// statements see them.
func seesAll(actor access.Actor) bool {
	return actor.Kind == access.KindInternal || actor.Kind != access.KindUser && slices.Contains(actor.Scopes, domain.PermissionAll)
}

func (s *Service) view(ctx context.Context, scope store.TenantScope, actor access.Actor, c *store.ApprovalCase) View {
	v := View{Approval: c.Approval, Decision: c.Decision, Lapsed: c.Lapsed, OwnCodes: c.ReasonCodes}
	if actor.ID == "" || s.authorize(ctx, scope, actor, c.Permissions) != nil || !mayAnswer(c, actor) || checkWaiting(c) != nil {
		return v
	}
	v.CanReject, v.CanApprove = true, mayApprove(c, actor)
	return v
}

func readError(err error) error {
	if errors.Is(err, store.ErrApprovalMissing) {
		return ErrApprovalNotFound
	}
	return fmt.Errorf("read approvals: %w", err)
}
