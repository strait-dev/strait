package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerAPIKeys(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/api-keys"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/support-grants", NeedsProject: true, Permission: Needs(domain.PermissionAll)})

	Add(t, Op[CreateAPIKeyInput, CreateAPIKeyOutput]{
		ID: "create-api-key", Method: http.MethodPost, Path: "/v2/api-keys",
		Summary: "Create an API key", Tag: tagAPIKeys,
		Description: "Creates a new API key for authenticating with the API.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAPIKeysManage), Limit: PerMinute(10),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateAPIKey,
	})

	// No idempotency: it would store the answer, which holds the key.
	Add(t, Op[CreateInstanceAPIKeyInput, CreateAPIKeyOutput]{
		ID: "create-instance-api-key", Method: http.MethodPost, Path: "/v2/instance/projects/{project_id}/api-keys",
		Summary: "Create an API key of a project", Tag: tagAPIKeys,
		Description: "Creates an API key of any project, for a server that runs without the dashboard. The answer holds the key, which is shown once. The same rules apply as when the project creates one. The audit log of the project says that the internal secret made it.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret, Limit: PerMinute(10),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateInstanceAPIKey,
	})

	Add(t, Op[ListAPIKeysInput, ListAPIKeysOutput]{
		ID: "list-api-keys", Method: http.MethodGet, Path: "/v2/api-keys",
		Summary: "List API keys", Tag: tagAPIKeys,
		Description: "Returns the API keys of the current project, or with organization_id the keys of an organization. An organization's keys are listed by one of its keys, by the internal secret, or by a signed-in owner or admin, with or without a role in the project.",
		Plane:       PlaneCustomer, Permission: NeedsAPIKeyList,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleListAPIKeys,
	})

	Add(t, Op[RotateAPIKeyInput, RotateAPIKeyOutput]{
		ID: "rotate-api-key", Method: http.MethodPost, Path: "/v2/api-keys/{api_key_id}/rotate",
		Summary: "Rotate an API key", Tag: tagAPIKeys,
		Description: "Rotates an API key, generating a new secret while keeping the same ID.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAPIKeysManage), Limit: PerMinute(10),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleRotateAPIKey,
	})

	Add(t, Op[RevokeAPIKeyInput, struct{}]{
		ID: "revoke-api-key", Method: http.MethodDelete, Path: "/v2/api-keys/{api_key_id}",
		Summary: "Revoke an API key", Tag: tagAPIKeys,
		Description: "Permanently revokes an API key, immediately invalidating it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAPIKeysManage), Limit: PerMinute(10),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleRevokeAPIKey,
	})

	// No idempotency: it would store the answer, which holds the key.
	Add(t, Op[CreateSupportGrantInput, CreateSupportGrantOutput]{
		ID: "create-support-grant", Method: http.MethodPost, Path: "/v2/support-grants",
		Summary: "Create a support grant", Tag: tagSupportGrants,
		Description: "Lets support staff read the debug bundles of the project for at most 72 hours, and nothing else. The answer holds the key, which is shown once. Only an admin of the project who is signed in can make one: API keys are refused. A project has at most 20 open grants. Each read is written to the audit log.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAll), Limit: PerMinute(10),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateSupportGrant,
	})

	Add(t, Op[ListSupportGrantsInput, ListSupportGrantsOutput]{
		ID: "list-support-grants", Method: http.MethodGet, Path: "/v2/support-grants",
		Summary: "List support grants", Tag: tagSupportGrants,
		Description: "Returns the support grants of the project, also those that ended, newest first. Requires the * permission.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAll),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleListSupportGrants,
	})

	Add(t, Op[RevokeSupportGrantInput, RevokeSupportGrantOutput]{
		ID: "revoke-support-grant", Method: http.MethodDelete, Path: "/v2/support-grants/{support_grant_id}",
		Summary: "Revoke a support grant", Tag: tagSupportGrants,
		Description: "Ends a support grant at once. Requires the * permission.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionAll),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleRevokeSupportGrant,
	})
}
