package api

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// CreateProjectRequest is the request body for creating a project.
type CreateProjectRequest struct {
	ID    string `json:"id" validate:"required"`
	OrgID string `json:"org_id" validate:"required"`
	Name  string `json:"name" validate:"required,min=2"`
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

	project := &domain.Project{
		ID:    req.ID,
		OrgID: req.OrgID,
		Name:  req.Name,
	}

	if err := s.createProjectWithLimit(ctx, project); err != nil {
		return nil, err
	}

	s.emitAuditEvent(auditContextWithProject(ctx, project.ID), domain.AuditActionProjectCreated, "project", project.ID, map[string]any{
		"name":   project.Name,
		"org_id": project.OrgID,
	})

	return &CreateProjectOutput{Body: project}, nil
}

func (s *Server) createProjectWithLimit(ctx context.Context, project *domain.Project) error {
	if s.txPool != nil && s.projectLimit != nil {
		return s.createProjectWithLimitInTx(ctx, project)
	}
	if s.projectLimit != nil {
		if err := s.checkProjectCreateLimit(ctx, project.OrgID); err != nil {
			return err
		}
	}
	if err := s.store.CreateProject(ctx, project); err != nil {
		return projectCreateAPIError(err)
	}
	s.seedProjectSystemRoles(ctx, project.ID)
	return nil
}

// createProjectWithLimitInTx runs the limit check and the insert under one
// per-organization advisory lock so two concurrent creates cannot both pass a
// check made at limit minus one.
func (s *Server) createProjectWithLimitInTx(ctx context.Context, project *domain.Project) error {
	err := store.WithTx(ctx, s.txPool, func(q *store.Queries) error {
		if err := q.AdvisoryXactLock(ctx, orgAdvisoryLockID(project.OrgID)); err != nil {
			return fmt.Errorf("advisory lock: %w", err)
		}
		if err := s.checkProjectCreateLimit(ctx, project.OrgID); err != nil {
			return err
		}
		if err := q.CreateProject(ctx, project); err != nil {
			return fmt.Errorf("create project: %w", err)
		}
		if err := q.SeedProjectSystemRoles(ctx, project.ID); err != nil {
			slog.Error("failed to seed system roles for project", "project_id", project.ID, "error", err)
		}
		return nil
	})
	if err != nil {
		return projectCreateAPIError(err)
	}
	return nil
}

func (s *Server) checkProjectCreateLimit(ctx context.Context, orgID string) error {
	if err := s.projectLimit.CheckProjectCreate(ctx, orgID); err != nil {
		return limitSeamError("project_create", err)
	}
	return nil
}

func (s *Server) seedProjectSystemRoles(ctx context.Context, projectID string) {
	if err := s.store.SeedProjectSystemRoles(ctx, projectID); err != nil {
		slog.Error("failed to seed system roles for project", "project_id", projectID, "error", err)
	}
}

func projectCreateAPIError(err error) error {
	var statusErr huma.StatusError
	if errors.As(err, &statusErr) {
		return err
	}
	if errors.Is(err, store.ErrProjectOrgMismatch) {
		return huma.Error409Conflict("project already exists in a different organization")
	}
	slog.Error("failed to create project", "error", err)
	return huma.Error500InternalServerError("failed to create project")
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
	projects, err := s.store.ListProjectsByOrg(ctx, org)
	if err != nil {
		slog.Error("failed to list projects", "error", err)
		return nil, huma.Error500InternalServerError("failed to list projects")
	}

	if projects == nil {
		projects = []domain.Project{}
	}

	return &ListProjectsOutput{Body: projects}, nil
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
	if err := s.store.DeleteProject(ctx, scope); err != nil {
		if errors.Is(err, store.ErrProjectNotFound) {
			return nil, huma.Error404NotFound("project not found")
		}
		slog.Error("failed to delete project", "error", err)
		return nil, huma.Error500InternalServerError("failed to delete project")
	}

	s.emitAuditEvent(ctx, domain.AuditActionProjectDeleted, "project", input.ProjectID, nil)

	return nil, nil
}

// orgAdvisoryLockID returns a deterministic int64 hash of the org ID for use
// as a pg_advisory_xact_lock key, serializing per-org project creation.
func orgAdvisoryLockID(orgID string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(orgID))
	return int64(h.Sum64()) //nolint:gosec // advisory lock IDs can wrap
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
