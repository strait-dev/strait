package rest

import (
	"context"
	"log/slog"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"

	"strait/internal/access"
	"strait/internal/store"
)

// validateOrgIDForInternalCaller is the gate used by org-query handlers when
// the caller authenticated with the internal management secret (callerOrgID
// empty AND scopes nil). An internal caller that names no project can list any
// organization, so the supplied identifier must be a well-formed UUID before it reaches
// the store; this prevents a typo or empty value from silently dispatching
// an unscoped query through the privileged path. An audit-style log entry
// is emitted so every cross-org listing exercised through the internal path
// is observable, since no audit_event row can be attributed (no project
// context).
func validateOrgIDForInternalCaller(ctx context.Context, orgID, op string) error {
	if orgID == "" {
		return huma.Error400BadRequest("organization_id is required")
	}
	if _, err := uuid.Parse(orgID); err != nil {
		return huma.Error400BadRequest("organization_id must be a uuid")
	}
	slog.Info("org_queries internal-secret listing",
		"op", op,
		fieldOrgID, orgID,
		"actor", actorFromContext(ctx),
		fieldRequestID, requestIDFromContext(ctx),
	)
	return nil
}

// admitOrgRead checks a cross-project read of an organization and logs the ones
// made with the management secret.
func admitOrgRead(ctx context.Context, orgID, op string) error {
	actor := accessActor(ctx)
	if err := access.CanReadOrg(actor, orgID); err != nil {
		return accessError(err)
	}
	if actor.Kind == access.KindInternal {
		return validateOrgIDForInternalCaller(ctx, orgID, op)
	}
	return nil
}

type ListOrgRunsInput struct {
	OrgID  string `path:"organization_id"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}
type ListOrgRunsOutput struct{ Body Page[RunSummary] }

func (s *Server) handleListOrgRuns(ctx context.Context, input *ListOrgRunsInput) (*ListOrgRunsOutput, error) {
	orgID := input.OrgID
	if err := admitOrgRead(ctx, orgID, "ListOrgRuns"); err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	org, err := s.requestOrgScope(ctx, orgID)
	if err != nil {
		return nil, err
	}
	// An org-scoped key was already held to its own organization above.
	if isInternalCaller(ctx) {
		if err := requireCallerProjectInOrg(ctx, org); err != nil {
			return nil, err
		}
	}
	rows, err := s.orgReadStore().ListRunsByOrg(ctx, org, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list runs", err)
	}
	// The rows are of projects of the organization, which the caller may read as a whole.
	if across, ok := store.ContextAcrossProjects(ctx); ok {
		ctx = across
	}
	page, err := s.callRunPage(ctx, rows, limit)
	if err != nil {
		return nil, err
	}
	return &ListOrgRunsOutput{Body: page}, nil
}

type ListOrgJobsInput struct {
	OrgID  string `path:"organization_id"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}
type ListOrgJobsOutput struct{ Body Page[Job] }

func (s *Server) handleListOrgJobs(ctx context.Context, input *ListOrgJobsInput) (*ListOrgJobsOutput, error) {
	orgID := input.OrgID
	if err := admitOrgRead(ctx, orgID, "ListOrgJobs"); err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	org, err := s.requestOrgScope(ctx, orgID)
	if err != nil {
		return nil, err
	}
	// An org-scoped key was already held to its own organization above.
	if isInternalCaller(ctx) {
		if err := requireCallerProjectInOrg(ctx, org); err != nil {
			return nil, err
		}
	}
	jobs, err := s.orgReadStore().ListJobsByOrg(ctx, org, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list jobs", err)
	}
	return &ListOrgJobsOutput{Body: paginatedResult(redactedJobs(jobs), limit, func(job Job) string { return rowCursor(job.CreatedAt, job.ID) })}, nil
}
