package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
)

// CreateProjectRequest is the request body for creating a project. Strait
// generates the project id.
type CreateProjectRequest struct {
	OrgID string `json:"org_id" validate:"required"`
	Name  string `json:"name" validate:"required,min=2"`
	// Slug is unique among the organization's live projects. Left empty, it is
	// derived from the name.
	Slug string `json:"slug,omitempty" validate:"omitempty,max=63"`
}

// CreateProjectInput is the typed input for creating a project.
type CreateProjectInput struct {
	Body CreateProjectRequest
}

// CreateProjectOutput is the typed output for creating a project.
type CreateProjectOutput struct {
	Body *domain.Project
}

func (s *Server) handleCreateProject(ctx context.Context, input *CreateProjectInput) (*CreateProjectOutput, error) {
	// Project creation is an org-level operation; API keys are project-scoped
	// and have no org context, so restrict to internal-secret callers.
	if scopesFromContext(ctx) != nil {
		return nil, huma.Error403Forbidden("project creation requires internal secret")
	}

	req := input.Body
	if err := s.validate.Struct(&req); err != nil {
		return nil, newValidationError(err)
	}

	if req.Slug != "" && req.Slug != store.ProjectSlug(req.Slug) {
		return nil, huma.Error400BadRequest("slug must be lower-case letters, digits, and single hyphens")
	}
	project := &domain.Project{
		OrgID: req.OrgID,
		Name:  req.Name,
		Slug:  req.Slug,
	}

	var admit func(context.Context) error
	if s.projectLimit != nil {
		admit = func(ctx context.Context) error {
			if err := s.projectLimit.CheckProjectCreate(ctx, project.OrgID); err != nil {
				return limitSeamError("project_create", err)
			}
			return nil
		}
	}
	revived, err := s.projectService().CreateProject(ctx, project, admit)
	if err != nil {
		return nil, projectAPIError(err, "create")
	}

	s.emitAuditEvent(auditContextWithProject(ctx, project.ID), domain.AuditActionProjectCreated, "project", project.ID, map[string]any{
		"name":    project.Name,
		"org_id":  project.OrgID,
		"slug":    project.Slug,
		"revived": revived,
	})

	return &CreateProjectOutput{Body: project}, nil
}

// projectAPIError maps a projects failure to its response. A limit seam's own
// status is kept.
func projectAPIError(err error, action string) error {
	var statusErr huma.StatusError
	if errors.As(err, &statusErr) {
		return statusErr
	}
	switch {
	case errors.Is(err, projects.ErrProjectNotFound):
		return huma.Error404NotFound("project not found")
	case errors.Is(err, projects.ErrSlugTaken):
		return huma.Error409Conflict("project slug already in use in this organization")
	case errors.Is(err, projects.ErrActiveRuns):
		return huma.Error409Conflict("project has active runs: cancel them first")
	case errors.Is(err, projects.ErrProjectSuspended):
		return huma.Error403Forbidden("project is suspended")
	case errors.Is(err, projects.ErrInvalidSettings):
		return huma.Error400BadRequest(err.Error())
	}
	slog.Error("project operation failed", "action", action, "error", err)
	return huma.Error500InternalServerError("failed to " + action + " project")
}

// ListProjectsInput is the typed input for listing projects.
type ListProjectsInput struct {
	OrgID string `query:"org_id"`
}

// ListProjectsOutput is the typed output for listing projects.
type ListProjectsOutput struct {
	Body []domain.Project
}

func (s *Server) handleListProjects(ctx context.Context, input *ListProjectsInput) (*ListProjectsOutput, error) {
	// Project listing is an org-level operation; API keys are project-scoped.
	if scopesFromContext(ctx) != nil {
		return nil, huma.Error403Forbidden("project listing requires internal secret")
	}

	if input.OrgID == "" {
		return nil, huma.Error400BadRequest("org_id query parameter is required")
	}

	org, err := s.requestOrgScope(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	list, err := s.projectService().ListProjects(ctx, org)
	if err != nil {
		return nil, projectAPIError(err, "list")
	}

	if list == nil {
		list = []domain.Project{}
	}

	return &ListProjectsOutput{Body: list}, nil
}

// GetProjectInput is the typed input for getting a project.
type GetProjectInput struct {
	ProjectID string `path:"projectID"`
}

// GetProjectOutput is the typed output for getting a project.
type GetProjectOutput struct {
	Body *domain.Project
}

func (s *Server) handleGetProject(ctx context.Context, input *GetProjectInput) (*GetProjectOutput, error) {
	if input.ProjectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}

	// API key callers can only read their own project.
	if scopesFromContext(ctx) != nil {
		if projectIDFromContext(ctx) != input.ProjectID {
			return nil, huma.Error403Forbidden("access denied")
		}
	}

	// Internal-secret callers: verify project belongs to caller's org context.
	if scopesFromContext(ctx) == nil {
		if err := s.validateProjectBelongsToCallerOrg(ctx, input.ProjectID); err != nil {
			// Callers without a project context (no X-Project-Id) are allowed
			// for backwards compatibility.
			if projectIDFromContext(ctx) != "" {
				return nil, huma.Error403Forbidden("access denied")
			}
		}
	}

	scope, err := requestProjectScope(input.ProjectID)
	if err != nil {
		return nil, err
	}
	project, err := s.store.GetProject(ctx, scope)
	if err != nil {
		if errors.Is(err, store.ErrProjectNotFound) {
			return nil, huma.Error404NotFound("project not found")
		}
		slog.Error("failed to get project", "error", err)
		return nil, huma.Error500InternalServerError("failed to get project")
	}

	return &GetProjectOutput{Body: project}, nil
}

// DeleteProjectInput is the typed input for deleting a project.
type DeleteProjectInput struct {
	ProjectID string `path:"projectID"`
}

func (s *Server) handleDeleteProject(ctx context.Context, input *DeleteProjectInput) (*struct{}, error) {
	if input.ProjectID == "" {
		return nil, huma.Error400BadRequest("project_id is required")
	}
	if err := requireProjectWideScope(ctx, "deleting a project"); err != nil {
		return nil, err
	}

	// API key callers can only delete their own project.
	if scopesFromContext(ctx) != nil {
		if projectIDFromContext(ctx) != input.ProjectID {
			return nil, huma.Error403Forbidden("access denied")
		}
	}

	// Internal-secret callers: verify project belongs to caller's org context.
	if scopesFromContext(ctx) == nil {
		if err := s.validateProjectBelongsToCallerOrg(ctx, input.ProjectID); err != nil {
			if projectIDFromContext(ctx) != "" {
				return nil, huma.Error403Forbidden("access denied")
			}
		}
	}

	scope, err := requestProjectScope(input.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := s.projectService().RequireWritable(ctx, scope); err != nil {
		return nil, projectAPIError(err, "delete")
	}
	if err := s.projectService().DeleteProject(ctx, scope); err != nil {
		return nil, projectAPIError(err, "delete")
	}

	s.emitAuditEvent(ctx, domain.AuditActionProjectDeleted, "project", input.ProjectID, nil)

	return nil, nil
}

// validateProjectBelongsToCallerOrg checks that the caller's project and the
// target project belong to the same organization. It fails closed: a missing
// project context, an unknown project, or a project without an organization
// all return an error.
func (s *Server) validateProjectBelongsToCallerOrg(ctx context.Context, targetProjectID string) error {
	callerProjectID := projectIDFromContext(ctx)
	if callerProjectID == "" {
		return errors.New("no project context")
	}
	callerScope, err := store.NewProjectScope(callerProjectID)
	if err != nil {
		return fmt.Errorf("resolve caller org: %w", err)
	}
	caller, err := s.store.GetProject(ctx, callerScope)
	if err != nil {
		return fmt.Errorf("resolve caller org: %w", err)
	}
	if caller == nil || caller.OrgID == "" {
		return errors.New("caller project has no associated organization")
	}
	targetScope, err := store.NewProjectScope(targetProjectID)
	if err != nil {
		return fmt.Errorf("resolve target org: %w", err)
	}
	target, err := s.store.GetProject(ctx, targetScope)
	if err != nil {
		return fmt.Errorf("resolve target org: %w", err)
	}
	if target == nil || target.OrgID == "" {
		return errors.New("target project has no associated organization")
	}
	if caller.OrgID != target.OrgID {
		return errors.New("project does not belong to caller's organization")
	}
	return nil
}

// ProjectSuspensionInput names the project to suspend or resume.
type ProjectSuspensionInput struct {
	ProjectID string `path:"projectID"`
}

// ProjectSuspensionOutput is the project after the change.
type ProjectSuspensionOutput struct {
	Body *domain.Project
}

func (s *Server) handleSuspendProject(ctx context.Context, input *ProjectSuspensionInput) (*ProjectSuspensionOutput, error) {
	return s.setProjectSuspended(ctx, input.ProjectID, true)
}

func (s *Server) handleResumeProject(ctx context.Context, input *ProjectSuspensionInput) (*ProjectSuspensionOutput, error) {
	return s.setProjectSuspended(ctx, input.ProjectID, false)
}

func (s *Server) setProjectSuspended(ctx context.Context, projectID string, suspended bool) (*ProjectSuspensionOutput, error) {
	if !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("suspension requires the internal secret")
	}
	// A request that names a project acts for it, as on get and delete.
	if caller := projectIDFromContext(ctx); caller != "" && caller != projectID {
		if err := s.validateProjectBelongsToCallerOrg(ctx, projectID); err != nil {
			return nil, huma.Error404NotFound("project not found")
		}
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	project, err := s.projectService().SetSuspended(ctx, scope, suspended)
	if err != nil {
		return nil, projectAPIError(err, "suspend")
	}
	action := domain.AuditActionProjectResumed
	if suspended {
		action = domain.AuditActionProjectSuspended
	}
	s.emitAuditEvent(auditContextWithProject(ctx, project.ID), action, "project", project.ID, nil)
	return &ProjectSuspensionOutput{Body: project}, nil
}

// OrgMemberInput names a user of an organization.
type OrgMemberInput struct {
	OrgID  string `path:"orgID"`
	UserID string `path:"userID"`
}

// AddOrgMemberInput names a user of an organization and their role in it.
type AddOrgMemberInput struct {
	OrgID  string `path:"orgID"`
	UserID string `path:"userID"`
	Body   *addOrgMemberRequest
}

type addOrgMemberRequest struct {
	Role string `json:"role,omitempty" doc:"owner, admin, or member (the default). A comma separated list counts as its highest role."`
}

func (s *Server) handleAddOrgMember(ctx context.Context, input *AddOrgMemberInput) (*struct{}, error) {
	var requested string
	if input.Body != nil {
		requested = input.Body.Role
	}
	org, err := s.orgMemberScope(ctx, input.OrgID, input.UserID)
	if err != nil {
		return nil, err
	}
	role, err := domain.ParseOrgRole(requested)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	if err := s.projectService().AddMember(ctx, org, input.UserID, role); err != nil {
		return nil, projectAPIError(err, "add a member to")
	}
	return nil, nil
}

func (s *Server) handleRemoveOrgMember(ctx context.Context, input *OrgMemberInput) (*struct{}, error) {
	org, err := s.orgMemberScope(ctx, input.OrgID, input.UserID)
	if err != nil {
		return nil, err
	}
	if err := s.projectService().RemoveMember(ctx, org, input.UserID); err != nil {
		return nil, projectAPIError(err, "remove a member from")
	}
	s.recordOrgRemoval(ctx, org, input.UserID)
	return nil, nil
}

// recordOrgRemoval drops the cached permissions of a removed member and records
// the loss in each project of the organization.
func (s *Server) recordOrgRemoval(ctx context.Context, org store.OrgScope, userID string) {
	for _, projectID := range org.ProjectIDs() {
		s.invalidatePermissionCacheForUser(ctx, projectID, userID)
		s.emitAuditEvent(auditContextWithProject(ctx, projectID), domain.AuditActionPermissionRevoked, "role", "", map[string]any{
			"user_id":    userID,
			"project_id": projectID,
		})
	}
}

// SyncOrgMembersInput is the full member list of one organization.
type SyncOrgMembersInput struct {
	OrgID string `path:"orgID"`
	Body  syncOrgMembersRequest
}

type syncOrgMembersRequest struct {
	Members []orgMemberEntry `json:"members" validate:"required,min=1,max=10000,dive"`
}

type orgMemberEntry struct {
	UserID string `json:"user_id" validate:"required,max=255"`
	Role   string `json:"role,omitempty" doc:"owner, admin, or member (the default)."`
}

type SyncOrgMembersOutput struct {
	Body orgMemberSyncResult
}

type orgMemberSyncResult struct {
	Members int `json:"members"`
	Removed int `json:"removed"`
}

func (s *Server) handleSyncOrgMembers(ctx context.Context, input *SyncOrgMembersInput) (*SyncOrgMembersOutput, error) {
	if !isInternalCaller(ctx) {
		return nil, huma.Error403Forbidden("organization membership requires the internal secret")
	}
	members, err := orgMemberList(input.Body.Members)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	org, err := s.requestOrgScope(ctx, input.OrgID)
	if err != nil {
		return nil, err
	}
	if err := requireCallerProjectInOrg(ctx, org); err != nil {
		return nil, err
	}
	removed, err := s.projectService().SyncMembers(ctx, org, members)
	if err != nil {
		return nil, projectAPIError(err, "sync the members of")
	}
	for _, userID := range removed {
		s.recordOrgRemoval(ctx, org, userID)
	}
	return &SyncOrgMembersOutput{Body: orgMemberSyncResult{Members: len(members), Removed: len(removed)}}, nil
}

// orgMemberList reads a full member list. An organization always has an owner,
// so a list without one is a mistake that would remove the others.
func orgMemberList(entries []orgMemberEntry) ([]domain.OrgMember, error) {
	members := make([]domain.OrgMember, 0, len(entries))
	seen := make(map[string]bool, len(entries))
	owners := 0
	for _, entry := range entries {
		if entry.UserID == "" || seen[entry.UserID] {
			return nil, fmt.Errorf("user_id %q is empty or listed twice", entry.UserID)
		}
		seen[entry.UserID] = true
		role, err := domain.ParseOrgRole(entry.Role)
		if err != nil {
			return nil, err
		}
		if role == domain.OrgRoleOwner {
			owners++
		}
		members = append(members, domain.OrgMember{UserID: entry.UserID, Role: role})
	}
	if owners == 0 {
		return nil, errors.New("the list must name at least one owner")
	}
	return members, nil
}

// orgMemberScope admits only the internal secret: membership is decided by the
// sign-in service, never by a project's key.
func (s *Server) orgMemberScope(ctx context.Context, orgID, userID string) (store.OrgScope, error) {
	if !isInternalCaller(ctx) {
		return store.OrgScope{}, huma.Error403Forbidden("organization membership requires the internal secret")
	}
	if orgID == "" || userID == "" {
		return store.OrgScope{}, huma.Error400BadRequest("org id and user id are required")
	}
	org, err := s.requestOrgScope(ctx, orgID)
	if err != nil {
		return store.OrgScope{}, err
	}
	if err := requireCallerProjectInOrg(ctx, org); err != nil {
		return store.OrgScope{}, err
	}
	return org, nil
}

// requireCallerProjectInOrg refuses a request that names a project outside the
// organization it changes. A request that names no project is the platform
// acting on any organization.
func requireCallerProjectInOrg(ctx context.Context, org store.OrgScope) error {
	if caller := projectIDFromContext(ctx); caller != "" && !slices.Contains(org.ProjectIDs(), caller) {
		return huma.Error404NotFound("organization not found")
	}
	return nil
}
