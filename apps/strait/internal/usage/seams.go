package usage

import (
	"context"
)

// APILimits fills the API limit seams (project create, member assign, dispatch priority)
// from the Service. The API maps the typed errors it returns to 429 and 503.
type APILimits struct {
	svc *Service
}

// NewAPILimits returns the API limit seams over svc.
func NewAPILimits(svc *Service) *APILimits { return &APILimits{svc: svc} }

// CheckProjectCreate refuses when the organization already holds its limit of projects.
// The count and the insert are not one transaction, so two creates at the limit can both
// pass; the project limit is a guard against runaway creation, not a hard cap.
func (a *APILimits) CheckProjectCreate(ctx context.Context, orgID string) error {
	if orgID == "" {
		return nil
	}
	return a.svc.AdmitCreate(ctx, nil, orgID, LimitProjects)
}

// CheckMemberAssign refuses when the project already holds its limit of members. Like
// CheckProjectCreate it is a check before the write, not a serialized one.
func (a *APILimits) CheckMemberAssign(ctx context.Context, projectID string) error {
	return a.svc.AdmitCreate(ctx, nil, projectID, LimitMembers)
}

// CheckDispatchPriority refuses a priority above the project's cap.
func (a *APILimits) CheckDispatchPriority(_ context.Context, projectID string, priority int) error {
	if a.svc.Mode() == ModeDisabled {
		return nil
	}
	limit, ok := a.svc.Limit(projectID, LimitMaxDispatchPriority)
	if !ok || int64(priority) <= limit {
		return nil
	}
	breach := &OverLimitError{ProjectID: projectID, Kind: string(LimitMaxDispatchPriority), Limit: limit, Used: int64(priority)}
	if a.svc.Mode() == ModeWarn {
		a.svc.warn(breach)
		return nil
	}
	return breach
}
