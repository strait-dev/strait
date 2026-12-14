package approvals

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// Requester asks for approvals and cancels them. It is the part of a Service that
// the owner of the runs calls: it needs no owner itself.
type Requester struct {
	channels []Channel
}

// NewRequester returns a Requester that tells channels about every approval.
func NewRequester(channels ...Channel) (*Requester, error) {
	if len(channels) == 0 {
		return nil, errors.New("approvals: channels are required")
	}
	return &Requester{channels: append([]Channel(nil), channels...)}, nil
}

// BuiltInChannels are the channels of a server: the inbox and the notification
// channels of the project.
func BuiltInChannels() []Channel { return []Channel{Dashboard{}, Notifications{}} }

// RequestStep creates the approval of a pipeline step in the transaction q is bound
// to, which holds the lock of the run. Asking again for the same step returns the
// approval that exists. Every notification channel of the environment is told, and
// told again, once, when half of the timeout has passed.
//
// It returns the Record entry of the request, nil when the step had asked before.
// The caller appends it as the last write of its transaction: a transition of
// pipelines may start many steps and takes other locks between them.
func (r *Requester) RequestStep(
	ctx context.Context, q *store.Queries, scope store.ProjectScope, ask StepRequest,
) (*Approval, *domain.AuditEvent, error) {
	if err := checkRequest(ask.StepRunID, ask.RunID, ask.Summary); err != nil {
		return nil, nil, err
	}
	approvers, err := checkApprovers(ErrInvalidRequest, ask.Approvers)
	if err != nil {
		return nil, nil, err
	}
	if len(approvers) == 0 {
		approvers = []string{anyMember}
	}
	outcome := cmp.Or(ask.TimeoutOutcome, TimeoutReject)
	if outcome != TimeoutReject && outcome != TimeoutApprove {
		return nil, nil, invalid(ErrInvalidRequest, "timeout outcome %q is not reject or approve", outcome)
	}
	if ask.Timeout < 0 || ask.Timeout > 0 && ask.Timeout < time.Second {
		return nil, nil, invalid(ErrInvalidRequest, "timeout must be zero or at least a second")
	}
	return r.create(ctx, q, scope, store.ApprovalRequest{
		EnvironmentID: ask.EnvironmentID, RunID: ask.RunID, StepRunID: ask.StepRunID, Approvers: approvers,
		ExpireAfter: ask.Timeout, EscalateAfter: (ask.Timeout / 2).Truncate(time.Second), TimeoutOutcome: string(outcome),
		RequestedBy: ask.RequestedBy, OnBehalfOf: ask.OnBehalfOf, Summary: ask.Summary,
	})
}

// StepApproved reports whether the approval a step asked for was given, by a person or by its timeout.
func (r *Requester) StepApproved(
	ctx context.Context, q *store.Queries, scope store.ProjectScope, runID, stepRunID string,
) (bool, error) {
	return q.IsStepApproved(ctx, scope, runID, stepRunID)
}

// CancelRuns cancels the approvals of runs that end and tells the channels. The
// caller ends the runs in the transaction q is bound to and holds their locks. It
// wakes nothing. It returns the Record entries, which the caller appends as the
// last write of the transaction.
func (r *Requester) CancelRuns(
	ctx context.Context, q *store.Queries, scope store.ProjectScope, runIDs []string,
) ([]*domain.AuditEvent, error) {
	if len(runIDs) == 0 {
		return nil, nil
	}
	canceled, err := q.CancelApprovalsOfRuns(ctx, scope, runIDs, ReasonRunEnded)
	if err != nil {
		return nil, err
	}
	return r.canceled(ctx, q, canceled)
}

// CancelStep is CancelRuns for the approval of one step that an operator skipped
// or completed by hand. Nobody answered it: reason says what happened to the step.
func (r *Requester) CancelStep(
	ctx context.Context, q *store.Queries, scope store.ProjectScope, runID, stepRunID, reason string,
) ([]*domain.AuditEvent, error) {
	canceled, err := q.CancelApprovalOfStep(ctx, scope, runID, stepRunID, reason)
	if err != nil {
		return nil, err
	}
	return r.canceled(ctx, q, canceled)
}

// create stores the approval and tells the channels. It returns the Record entry of
// a new one, which the caller appends last.
func (r *Requester) create(
	ctx context.Context, q *store.Queries, scope store.ProjectScope, ask store.ApprovalRequest,
) (*Approval, *domain.AuditEvent, error) {
	approval, created, err := q.CreateApproval(ctx, scope, ask)
	if err != nil {
		return nil, nil, fmt.Errorf("request approval: %w", err)
	}
	if !created {
		return approval, nil, nil
	}
	if err := r.notify(ctx, q, []Notice{{Event: domain.NotificationEventApprovalRequested, Approval: *approval}}); err != nil {
		return nil, nil, fmt.Errorf("request approval: %w", err)
	}
	actor, actorType := cmp.Or(approval.RequestedBy, actorSystem), actorTypeSystem
	if approval.RequestedBy != "" {
		actorType = requesterType(approval.RequestedBy)
	}
	asked, err := entry(ActionRequested, actor, actorType, approval, map[string]any{
		"route_id": approval.RouteID, "approvers": approval.Approvers, "escalate_to": approval.EscalateTo,
		"timeout_outcome": approval.TimeoutOutcome, "expires_at": approval.ExpiresAt, "on_behalf_of": approval.OnBehalfOf,
	})
	if err != nil {
		return nil, nil, err
	}
	return approval, asked, nil
}

func (r *Requester) canceled(ctx context.Context, q *store.Queries, approvals []Approval) ([]*domain.AuditEvent, error) {
	var done effects
	if err := done.ended(approvals); err != nil {
		return nil, err
	}
	if err := r.notify(ctx, q, done.notices); err != nil {
		return nil, err
	}
	return done.entries, nil
}

// notify tells every channel. The notices are grouped by project because a
// channel writes under one scope.
func (r *Requester) notify(ctx context.Context, q *store.Queries, notices []Notice) error {
	byProject := map[string][]Notice{}
	var projects []string
	for i := range notices {
		id := notices[i].Approval.ProjectID
		if _, ok := byProject[id]; !ok {
			projects = append(projects, id)
		}
		byProject[id] = append(byProject[id], notices[i])
	}
	for _, id := range projects {
		scope, err := store.NewProjectScope(id)
		if err != nil {
			return fmt.Errorf("notify: %w", err)
		}
		for _, channel := range r.channels {
			if err := channel.Notify(ctx, q, scope, byProject[id]); err != nil {
				return fmt.Errorf("notify channel %s: %w", channel.Name(), err)
			}
		}
	}
	return nil
}
