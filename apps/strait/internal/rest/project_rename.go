package rest

import (
	"context"
	"errors"
	"net/http"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

// projectNameStore is what the change of a project's name needs of the store.
type projectNameStore interface {
	GetProject(ctx context.Context, scope store.ProjectScope) (*domain.Project, error)
	SetProjectName(ctx context.Context, scope store.ProjectScope, name string) (*domain.Project, error)
}

var _ projectNameStore = (*store.Queries)(nil)

// projectNameAPI changes the name of a project.
type projectNameAPI struct{ s *Server }

func (a projectNameAPI) register(t *Table) {
	Add(t, Op[updateProjectInput, updateProjectOutput]{
		ID: "update-project", Method: http.MethodPatch, Path: pathProject,
		Summary: "Rename a project", Tag: tagProjects,
		Description: "Changes the name of a project. Its slug stays. An API key bound to one environment does not change a project.",
		Plane:       PlaneCustomer, NeedsProject: true, Permission: Needs(domain.PermissionProjectsManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: a.update,
	})
}

// UpdateProjectRequest is the body of a change. A field that is left out stays.
type UpdateProjectRequest struct {
	Name *string `json:"name,omitempty" patch:"set" validate:"omitempty,min=2,max=255" minLength:"2" maxLength:"255"`
}

type updateProjectInput struct {
	ProjectID string `path:"project_id"`
	Body      UpdateProjectRequest
}

type updateProjectOutput struct{ Body *Project }

func (a projectNameAPI) update(ctx context.Context, input *updateProjectInput) (*updateProjectOutput, error) {
	scope, err := a.s.projectPathScope(ctx, access.ProjectSettingsWrite, input.ProjectID)
	if err != nil {
		return nil, err
	}
	if err := a.s.projectService().RequireWritable(ctx, scope); err != nil {
		return nil, projectAPIError(err, "rename")
	}
	// The path may name another project of the organization than the request does.
	ctx = auditContextWithProject(ctx, scope.ProjectID())
	var project *domain.Project
	details := map[string]any{}
	entry := auditEntry{action: domain.AuditActionProjectRenamed, resource: "project", id: new(scope.ProjectID()), details: details}
	err = writeRecorded(ctx, a.s, entry, func(projects projectNameStore) (bool, error) {
		if project, err = projects.GetProject(ctx, scope); err != nil {
			return false, err
		}
		if input.Body.Name == nil || *input.Body.Name == project.Name {
			return false, nil
		}
		details[fieldName] = *input.Body.Name
		project, err = projects.SetProjectName(ctx, scope, *input.Body.Name)
		return true, err
	})
	if errors.Is(err, store.ErrProjectNotFound) {
		return nil, huma.Error404NotFound(messageProjectNotFound)
	}
	if err != nil {
		return nil, projectAPIError(err, "rename")
	}
	return &updateProjectOutput{Body: newProject(project)}, nil
}
