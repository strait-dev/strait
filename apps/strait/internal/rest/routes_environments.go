package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerEnvironments(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/environments"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/environments/{environment_id}"})

	Add(t, Op[CreateEnvironmentInput, CreateEnvironmentOutput]{
		ID: "create-environment", Method: http.MethodPost, Path: "/v2/environments",
		Summary: "Create an environment", Tag: tagEnvironments,
		Description: "Creates a new environment for isolating job configurations.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEnvironmentsWrite), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateEnvironment,
	})

	Add(t, Op[ListEnvironmentsInput, ListEnvironmentsOutput]{
		ID: "list-environments", Method: http.MethodGet, Path: "/v2/environments",
		Summary: "List environments", Tag: tagEnvironments,
		Description: "Returns all environments in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEnvironmentsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListEnvironments,
	})

	Add(t, Op[GetEnvironmentInput, GetEnvironmentOutput]{
		ID: "get-environment", Method: http.MethodGet, Path: "/v2/environments/{environment_id}",
		Summary: "Get an environment", Tag: tagEnvironments,
		Description: "Returns details of a specific environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEnvironmentsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetEnvironment,
	})

	Add(t, Op[UpdateEnvironmentInput, UpdateEnvironmentOutput]{
		ID: "update-environment", Method: http.MethodPatch, Path: "/v2/environments/{environment_id}",
		Summary: "Update an environment", Tag: tagEnvironments,
		Description: "Updates an existing environment's configuration.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEnvironmentsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleUpdateEnvironment,
	})

	Add(t, Op[DeleteEnvironmentInput, struct{}]{
		ID: "delete-environment", Method: http.MethodDelete, Path: "/v2/environments/{environment_id}",
		Summary: "Delete an environment", Tag: tagEnvironments,
		Description: "Permanently deletes an environment.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEnvironmentsWrite),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteEnvironment,
	})

	Add(t, Op[ArchiveEnvironmentInput, ArchiveEnvironmentOutput]{
		ID: "archive-environment", Method: http.MethodPost, Path: "/v2/environments/{environment_id}/archive",
		Summary: "Archive an environment", Tag: tagEnvironments,
		Description: "Pauses the jobs of the environment and keeps them paused. Runs that have started finish.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEnvironmentsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleArchiveEnvironment,
	})

	Add(t, Op[ArchiveEnvironmentInput, ArchiveEnvironmentOutput]{
		ID: "unarchive-environment", Method: http.MethodPost, Path: "/v2/environments/{environment_id}/unarchive",
		Summary: "Unarchive an environment", Tag: tagEnvironments,
		Description: "Brings an archived environment back and resumes the jobs that archiving paused.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionEnvironmentsWrite),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleUnarchiveEnvironment,
	})

	Add(t, Op[GetResolvedVariablesInput, GetResolvedVariablesOutput]{
		ID: "get-environment-variables", Method: http.MethodGet, Path: "/v2/environments/{environment_id}/variables",
		Summary: "Get resolved variables", Tag: tagEnvironments,
		Description: "Returns the resolved environment variables with inheritance applied.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionSecretsRead),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetResolvedVariables,
	})
}
