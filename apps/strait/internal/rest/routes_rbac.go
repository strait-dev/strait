package rest

import (
	"net/http"

	"strait/internal/domain"
)

func (s *Server) registerRBAC(t *Table) {
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/roles", NeedsProject: true})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/oidc-mappings"})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/members", NeedsProject: true})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/resource-policies", NeedsProject: true})
	t.Section(Section{Plane: PlaneCustomer, Prefix: "/v2/tag-policies", NeedsProject: true})

	Add(t, Op[GetMeInput, GetMeOutput]{
		ID: "get-me", Method: http.MethodGet, Path: mePath,
		Summary: "Get the caller", Tag: tagRBAC,
		Description: "Returns who the request is made as: a person, an API key, a token of an identity provider or the internal secret, with the project and the environment it acts in, the person's role, and what it may do there. A signed-in person gets an answer without a project too.",
		Plane:       PlaneCustomer, Permission: NoPermission("It shows only the caller."),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleGetMe,
	})

	Add(t, Op[CreateRoleInput, CreateRoleOutput]{
		ID: "create-role", Method: http.MethodPost, Path: "/v2/roles",
		Summary: "Create a role", Tag: tagRBAC,
		Description: "Creates a new custom role with the specified permissions.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Idempotent: true, Limit: PerMinute(rbacWriteRateLimit),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateRole,
	})

	Add(t, Op[ListRolesInput, ListRolesOutput]{
		ID: "list-roles", Method: http.MethodGet, Path: "/v2/roles",
		Summary: "List roles", Tag: tagRBAC,
		Description: "Returns all roles defined in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListRoles,
	})

	Add(t, Op[GetRoleInput, GetRoleOutput]{
		ID: "get-role", Method: http.MethodGet, Path: "/v2/roles/{role_id}",
		Summary: "Get a role", Tag: tagRBAC,
		Description: "Returns details of a specific role including its permissions.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleGetRole,
	})

	Add(t, Op[UpdateRoleInput, UpdateRoleOutput]{
		ID: "update-role", Method: http.MethodPatch, Path: "/v2/roles/{role_id}",
		Summary: "Update a role", Tag: tagRBAC,
		Description: "Updates an existing role's name or permissions.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Limit: PerMinute(rbacWriteRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleUpdateRole,
	})

	Add(t, Op[DeleteRoleInput, struct{}]{
		ID: "delete-role", Method: http.MethodDelete, Path: "/v2/roles/{role_id}",
		Summary: "Delete a role", Tag: tagRBAC,
		Description: "Permanently deletes a custom role. Members with this role lose its permissions.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Limit: PerMinute(rbacWriteRateLimit),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleDeleteRole,
	})

	Add(t, Op[RevokeSessionsInput, RevokeSessionsOutput]{
		ID: "revoke-sessions", Method: http.MethodPost, Path: "/v2/instance/sessions/revoke",
		Summary: "Revoke dashboard sessions", Tag: "Sessions",
		Description: "Records sessions the sign-in service ended, by sign-out or by an administrator. Their session tokens are refused from then on. Requires the internal secret.",
		Plane:       PlaneInstance, Permission: NeedsInternalSecret,
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleRevokeSessions,
	})

	Add(t, Op[CreateOIDCMappingInput, CreateOIDCMappingOutput]{
		ID: "create-oidc-mapping", Method: http.MethodPost, Path: "/v2/oidc-mappings",
		Summary: "Create an OIDC claim mapping", Tag: tagRBAC,
		Description: "Lets machine tokens of the trusted OIDC issuer that carry a claim value into the current project, with the permissions of a role. Requires rbac:manage.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Idempotent: true, Limit: PerMinute(rbacWriteRateLimit),
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeValidationFailed, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateOIDCMapping,
	})

	Add(t, Op[ListOIDCMappingsInput, ListOIDCMappingsOutput]{
		ID: "list-oidc-mappings", Method: http.MethodGet, Path: "/v2/oidc-mappings",
		Summary: "List OIDC claim mappings", Tag: tagRBAC,
		Description: "Lists the claim mappings of the current project. Requires rbac:manage.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeInternalError},
		Handle: s.handleListOIDCMappings,
	})

	Add(t, Op[DeleteOIDCMappingInput, struct{}]{
		ID: "delete-oidc-mapping", Method: http.MethodDelete, Path: "/v2/oidc-mappings/{oidc_mapping_id}",
		Summary: "Delete an OIDC claim mapping", Tag: tagRBAC,
		Description: "Removes a claim mapping. The tokens it admitted are refused on their next request. Requires rbac:manage.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteOIDCMapping,
	})

	Add(t, Op[AssignMemberInput, AssignMemberOutput]{
		ID: "put-member", Method: http.MethodPut, Path: "/v2/members/{user_id}",
		Summary: "Assign a member to a role", Tag: tagRBAC,
		Description: "Assigns a user to a role in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Idempotent: true, Limit: PerMinute(memberChangeRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleAssignMember,
	})

	Add(t, Op[BulkAssignMembersInput, BulkAssignMembersOutput]{
		ID: "bulk-assign-members", Method: http.MethodPost, Path: "/v2/members/bulk-assign",
		Summary: "Bulk assign members", Tag: tagRBAC,
		Description: "Assigns multiple users to roles in a single operation.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Idempotent: true, Limit: PerMinute(rbacWriteRateLimit),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleBulkAssignMembers,
	})

	// An owner of the organization holds no permission in a project until this call.
	Add(t, Op[SelfGrantRoleInput, AssignMemberOutput]{
		ID: "self-grant-role", Method: http.MethodPost, Path: "/v2/members/self-grant",
		Summary: "Grant yourself a project role", Tag: tagRBAC,
		Description: "Gives the calling person a role in the current project. Only an owner of the project's organization may call it, and the grant is audited in the same transaction.",
		Plane:       PlaneCustomer, Permission: NoPermission("The handler lets in only an owner of the organization of the project."), Idempotent: true, Limit: PerMinute(10),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleSelfGrantRole,
	})

	Add(t, Op[ListMembersInput, ListMembersOutput]{
		ID: "list-members", Method: http.MethodGet, Path: "/v2/members",
		Summary: "List members", Tag: tagRBAC,
		Description: "Returns all members and their roles in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListMembers,
	})

	Add(t, Op[RemoveMemberInput, struct{}]{
		ID: "remove-member", Method: http.MethodDelete, Path: "/v2/members/{user_id}",
		Summary: "Remove a member", Tag: tagRBAC,
		Description: "Removes a user's role assignment from the current project, with the resource and tag policies they hold in it.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Limit: PerMinute(memberChangeRateLimit),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeForbidden, CodeNotFound, CodeConflict, CodeInternalError},
		Handle: s.handleRemoveMember,
	})

	Add(t, Op[CreateResourcePolicyInput, CreateResourcePolicyOutput]{
		ID: "create-resource-policy", Method: http.MethodPost, Path: "/v2/resource-policies",
		Summary: "Create a resource policy", Tag: tagRBAC,
		Description: "Creates a policy restricting access to specific resources by role.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateResourcePolicy,
	})

	Add(t, Op[ListResourcePoliciesInput, ListResourcePoliciesOutput]{
		ID: "list-resource-policies", Method: http.MethodGet, Path: "/v2/resource-policies",
		Summary: "List resource policies", Tag: tagRBAC,
		Description: "Returns all resource policies in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListResourcePolicies,
	})

	Add(t, Op[DeleteResourcePolicyInput, struct{}]{
		ID: "delete-resource-policy", Method: http.MethodDelete, Path: "/v2/resource-policies/{resource_policy_id}",
		Summary: "Delete a resource policy", Tag: tagRBAC,
		Description: "Permanently deletes a resource policy.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteResourcePolicy,
	})

	Add(t, Op[CreateTagPolicyInput, CreateTagPolicyOutput]{
		ID: "create-tag-policy", Method: http.MethodPost, Path: "/v2/tag-policies",
		Summary: "Create a tag policy", Tag: tagRBAC,
		Description: "Creates a policy restricting access based on resource tags.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage), Idempotent: true,
		Status: http.StatusCreated,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeConflict, CodeRateLimited, CodeInternalError},
		Handle: s.handleCreateTagPolicy,
	})

	Add(t, Op[ListTagPoliciesInput, ListTagPoliciesOutput]{
		ID: "list-tag-policies", Method: http.MethodGet, Path: "/v2/tag-policies",
		Summary: "List tag policies", Tag: tagRBAC,
		Description: "Returns all tag policies in the current project.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusOK,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleListTagPolicies,
	})

	Add(t, Op[DeleteTagPolicyInput, struct{}]{
		ID: "delete-tag-policy", Method: http.MethodDelete, Path: "/v2/tag-policies/{tag_policy_id}",
		Summary: "Delete a tag policy", Tag: tagRBAC,
		Description: "Permanently deletes a tag policy.",
		Plane:       PlaneCustomer, Permission: Needs(domain.PermissionRBACManage),
		Status: http.StatusNoContent,
		Errors: []ErrorCode{CodeBadRequest, CodeAuthenticationRequired, CodeNotFound, CodeInternalError},
		Handle: s.handleDeleteTagPolicy,
	})
}
