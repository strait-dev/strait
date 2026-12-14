package approvals

import (
	"cmp"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
)

const maxSummary = 2000

// ActionRequest asks for the approval of a held action. Its route says who
// answers.
type ActionRequest struct {
	ActionID string
	RunID    string
	Subject  Subject
	// RequestedBy proposed the action and OnBehalfOf is the person the run acts
	// for. Neither may approve it unless the project allows it.
	RequestedBy string
	OnBehalfOf  string
	Summary     string
}

// StepRequest asks for the approval of a pipeline step, which names its own
// approvers.
type StepRequest struct {
	StepRunID     string
	RunID         string
	EnvironmentID string
	// Approvers may be empty: then everybody with the approve permission is one.
	Approvers []string
	// Timeout is zero for a step that waits for as long as it takes.
	Timeout time.Duration
	// TimeoutOutcome is reject when empty, or approve for a cost gate.
	TimeoutOutcome TimeoutOutcome
	RequestedBy    string
	OnBehalfOf     string
	Summary        string
}

// RequestAction creates the approval of a held action in the transaction q is
// bound to, which holds the lock of the run. The most specific route wins; with
// no route the project's admins answer. Asking again for the same action returns
// the approval that exists.
//
// It appends to the Record, so call it after the other locks of the transaction.
func (s *Service) RequestAction(ctx context.Context, q *store.Queries, scope store.ProjectScope, r ActionRequest) (*Approval, error) {
	if err := checkRequest(r.ActionID, r.RunID, r.Summary); err != nil {
		return nil, err
	}
	routes, err := q.ListMatchingApprovalRoutes(ctx, scope, r.Subject)
	if err != nil {
		return nil, fmt.Errorf("request approval: %w", err)
	}
	request := store.ApprovalRequest{
		EnvironmentID: r.Subject.EnvironmentID, RunID: r.RunID, ActionID: r.ActionID,
		TimeoutOutcome: string(TimeoutReject), RequestedBy: r.RequestedBy, OnBehalfOf: r.OnBehalfOf, Summary: r.Summary,
	}
	if route, ok := mostSpecific(routes); ok {
		request.RouteID, request.Approvers, request.EscalateTo = route.ID, route.Approvers, route.EscalateTo
		request.ChannelIDs = append([]string{}, route.ChannelIDs...)
		request.ExpireAfter, request.EscalateAfter = routeTimes(route)
	} else {
		request.Approvers, request.ExpireAfter = []string{anyAdmin}, DefaultTimeout
	}
	return s.create(ctx, q, scope, request)
}

// routeTimes are the times of an approval, counted from the request. With outcome
// escalate the list is told at the timeout, and everybody has the same time again.
func routeTimes(r Route) (expireAfter, escalateAfter time.Duration) {
	if r.TimeoutOutcome == string(TimeoutEscalate) {
		return 2 * r.Timeout, r.Timeout
	}
	return r.Timeout, r.EscalateAfter
}

// RequestStep is RequestAction for a pipeline step. Every notification channel of
// the environment is told.
func (s *Service) RequestStep(ctx context.Context, q *store.Queries, scope store.ProjectScope, r StepRequest) (*Approval, error) {
	if err := checkRequest(r.StepRunID, r.RunID, r.Summary); err != nil {
		return nil, err
	}
	approvers, err := checkApprovers(ErrInvalidRequest, r.Approvers)
	if err != nil {
		return nil, err
	}
	if len(approvers) == 0 {
		approvers = []string{anyMember}
	}
	outcome := cmp.Or(r.TimeoutOutcome, TimeoutReject)
	if outcome != TimeoutReject && outcome != TimeoutApprove {
		return nil, invalid(ErrInvalidRequest, "timeout outcome %q is not reject or approve", outcome)
	}
	if r.Timeout < 0 || r.Timeout > 0 && r.Timeout < time.Second {
		return nil, invalid(ErrInvalidRequest, "timeout must be zero or at least a second")
	}
	return s.create(ctx, q, scope, store.ApprovalRequest{
		EnvironmentID: r.EnvironmentID, RunID: r.RunID, StepRunID: r.StepRunID, Approvers: approvers,
		ExpireAfter: r.Timeout, TimeoutOutcome: string(outcome),
		RequestedBy: r.RequestedBy, OnBehalfOf: r.OnBehalfOf, Summary: r.Summary,
	})
}

func checkRequest(subjectID, runID, summary string) error {
	for _, id := range []string{subjectID, runID} {
		if uuid.Validate(id) != nil {
			return invalid(ErrInvalidRequest, "%q is not an id", id)
		}
	}
	if len(summary) > maxSummary {
		return invalid(ErrInvalidRequest, "summary is longer than %d bytes", maxSummary)
	}
	return nil
}

func (s *Service) create(ctx context.Context, q *store.Queries, scope store.ProjectScope, r store.ApprovalRequest) (*Approval, error) {
	approval, created, err := q.CreateApproval(ctx, scope, r)
	if err != nil {
		return nil, fmt.Errorf("request approval: %w", err)
	}
	if !created {
		return approval, nil
	}
	if err := s.notify(ctx, q, []Notice{{Event: domain.NotificationEventApprovalRequested, Approval: *approval}}); err != nil {
		return nil, fmt.Errorf("request approval: %w", err)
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
		return nil, err
	}
	if err := writeRecord(ctx, q, []*domain.AuditEvent{asked}); err != nil {
		return nil, fmt.Errorf("request approval: %w", err)
	}
	return approval, nil
}

// requesterType is the actor type of a stored actor id, whose prefix names the
// credential. A person's id has none.
func requesterType(actorID string) string {
	switch {
	case strings.HasPrefix(actorID, "apikey:"):
		return "api_key"
	case strings.HasPrefix(actorID, "oidc:"):
		return "oidc_machine"
	default:
		return "user"
	}
}
