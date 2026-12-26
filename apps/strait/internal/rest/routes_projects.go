package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerProjects(t *Table) {
	t.Section(Section{Plane: PlaneStream, Prefix: "/v2/activity/stream"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/projects"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/projects/{project_id}"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/settings/general", NeedsProject: true})

	Add(t, Op[struct{}, struct{}]{
		ID: "stream-activity", Method: http.MethodGet, Path: "/v2/activity/stream",
		Summary: "Stream project activity", Tag: tagProjects,
		Description: "Opens an SSE stream for real-time updates on all project activity including job runs, pipeline runs, and event triggers. Each update carries its public id in event_id (evt_), its number in seq, which orders the events of one object, and the shape of its payload in version, 1 today.",
		Plane:       PlaneStream, Permission: Needs(streamPermission),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeInternalError, CodeServiceUnavailable},
		Serve:  s.handleProjectActivityStream,
	})

	Add(t, Op[CreateProjectInput, CreateProjectOutput]{
		ID: "create-project", Method: http.MethodPost, Path: "/v2/projects",
		Summary: "Create a project", Tag: tagProjects,
		Description: "Creates a project in an organization. A signed-in owner or admin of the organization creates one, with or without a project open, or the internal secret does. An API key cannot. Who creates the project gets its admin role; with the internal secret that is the person in X-Actor-Id, who must be a member of the organization. A project deleted under the same slug in the last 30 days comes back.",
		Plane:       PlaneCustomer, Permission: NeedsProjectCreate, Idempotent: true,
		Status:   http.StatusCreated,
		Errors:   []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError},
		Security: []map[string][]string{{securitySchemeBearer: {}}, {securitySchemeInternalSecret: {}}},
		Handle:   s.handleCreateProject,
	})

	Add(t, Op[ListProjectsInput, ListProjectsOutput]{
		ID: "list-projects", Method: http.MethodGet, Path: "/v2/projects",
		Summary: "List projects", Tag: tagProjects,
		Description: "Returns the projects of an organization. Requires projects:read on an organization key that is not bound to an environment, or the management secret.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionProjectsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleListProjects,
	})

	Add(t, Op[GetProjectInput, GetProjectOutput]{
		ID: "get-project", Method: http.MethodGet, Path: "/v2/projects/{project_id}",
		Summary: "Get a project", Tag: tagProjects,
		Description: "Returns a project. A key reads its own project; an organization key that is not bound to an environment also reads the others of its organization.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionProjectsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleGetProject,
	})

	Add(t, Op[DeleteProjectInput, struct{}]{
		ID: "delete-project", Method: http.MethodDelete, Path: "/v2/projects/{project_id}",
		Summary: "Delete a project", Tag: tagProjects,
		Description: "Deletes a project. It can be created again with the same slug for 30 days. A project with active runs or a suspended project is refused. An owner of the organization deletes a project in which they have no role too; X-Project-Id names it.",
		Plane:       PlaneCustomer, Permission: NeedsProjectDelete,
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleDeleteProject,
	})

	Add(t, Op[ProjectSuspensionInput, ProjectSuspensionOutput]{
		ID: "suspend-project", Method: http.MethodPost, Path: "/v2/instance/projects/{project_id}/suspend",
		Summary: "Suspend a project", Tag: tagProjects,
		Description: "Refuses changes and new work in the project until it is resumed. Requires the internal secret.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleSuspendProject,
	})

	Add(t, Op[ProjectSuspensionInput, ProjectSuspensionOutput]{
		ID: "resume-project", Method: http.MethodPost, Path: "/v2/instance/projects/{project_id}/resume",
		Summary: "Resume a suspended project", Tag: tagProjects,
		Description: "Lifts a suspension. Requires the internal secret.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleResumeProject,
	})

	Add(t, Op[GetProjectSettingsInput, GetProjectSettingsOutput]{
		ID: "get-general-settings", Method: http.MethodGet, Path: "/v2/settings/general",
		Summary: "Get project settings", Tag: tagProjects,
		Description: "Returns the current settings for a project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionProjectsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleGetProjectSettings,
	})

	Add(t, Op[UpdateProjectSettingsInput, UpdateProjectSettingsOutput]{
		ID: "update-general-settings", Method: http.MethodPatch, Path: "/v2/settings/general",
		Summary: "Update project settings", Tag: tagProjects,
		Description: "Updates the settings for a project. It needs projects:manage.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionProjectsManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleUpdateProjectSettings,
	})
}
