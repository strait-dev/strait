package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestEnvironmentBoundKeyCannotReachProjectWideRBACOrPolicies(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	ctx := envScopedProjectContext()

	calls := map[string]func() error{
		"create role": func() error {
			_, err := srv.handleCreateRole(ctx, &CreateRoleInput{Body: createRoleRequest{Name: "r", Permissions: []string{domain.ScopeJobsRead}}})
			return err
		},
		"list roles": func() error {
			_, err := srv.handleListRoles(ctx, &ListRolesInput{})
			return err
		},
		"get role": func() error {
			_, err := srv.handleGetRole(ctx, &GetRoleInput{RoleID: "role-1"})
			return err
		},
		"update role": func() error {
			_, err := srv.handleUpdateRole(ctx, &UpdateRoleInput{RoleID: "role-1", Body: updateRoleRequest{Name: "r", Permissions: []string{domain.ScopeJobsRead}}})
			return err
		},
		"delete role": func() error {
			_, err := srv.handleDeleteRole(ctx, &DeleteRoleInput{RoleID: "role-1"})
			return err
		},
		"assign member": func() error {
			_, err := srv.handleAssignMember(ctx, &AssignMemberInput{Body: assignMemberRequest{UserID: "user-1", RoleID: "role-1"}})
			return err
		},
		"self grant": func() error {
			_, err := srv.handleSelfGrantRole(ctx, &SelfGrantRoleInput{Body: selfGrantRoleRequest{RoleID: "role-1"}})
			return err
		},
		"bulk assign": func() error {
			_, err := srv.handleBulkAssignMembers(ctx, &BulkAssignMembersInput{Body: bulkAssignMembersRequest{Items: []assignMemberRequest{{UserID: "user-1", RoleID: "role-1"}}}})
			return err
		},
		"list members": func() error {
			_, err := srv.handleListMembers(ctx, &ListMembersInput{})
			return err
		},
		"remove member": func() error {
			_, err := srv.handleRemoveMember(ctx, &RemoveMemberInput{UserID: "user-1"})
			return err
		},
		"seed roles": func() error {
			_, err := srv.handleSeedSystemRoles(ctx, &SeedSystemRolesInput{})
			return err
		},
		"create oidc mapping": func() error {
			_, err := srv.handleCreateOIDCMapping(ctx, &CreateOIDCMappingInput{Body: createOIDCMappingRequest{ClaimName: "azp", ClaimValue: "app", RoleID: "role-1"}})
			return err
		},
		"list oidc mappings": func() error {
			_, err := srv.handleListOIDCMappings(ctx, &ListOIDCMappingsInput{})
			return err
		},
		"delete oidc mapping": func() error {
			_, err := srv.handleDeleteOIDCMapping(ctx, &DeleteOIDCMappingInput{MappingID: "map-1"})
			return err
		},
		"create resource policy": func() error {
			_, err := srv.handleCreateResourcePolicy(ctx, &CreateResourcePolicyInput{Body: createResourcePolicyRequest{
				ProjectID: "proj-1", ResourceType: "job", ResourceID: "job-1", UserID: "user-1", Actions: []string{domain.ScopeJobsRead},
			}})
			return err
		},
		"list resource policies": func() error {
			_, err := srv.handleListResourcePolicies(ctx, &ListResourcePoliciesInput{ResourceType: "job", ResourceID: "job-1"})
			return err
		},
		"delete resource policy": func() error {
			_, err := srv.handleDeleteResourcePolicy(ctx, &DeleteResourcePolicyInput{PolicyID: "policy-1"})
			return err
		},
		"create tag policy": func() error {
			_, err := srv.handleCreateTagPolicy(ctx, &CreateTagPolicyInput{Body: createTagPolicyRequest{
				ProjectID: "proj-1", ResourceType: "job", UserID: "user-1", TagKey: "team", Actions: []string{domain.ScopeJobsRead},
			}})
			return err
		},
		"list tag policies": func() error {
			_, err := srv.handleListTagPolicies(ctx, &ListTagPoliciesInput{})
			return err
		},
		"delete tag policy": func() error {
			_, err := srv.handleDeleteTagPolicy(ctx, &DeleteTagPolicyInput{PolicyID: "policy-1"})
			return err
		},
		"get workflow policy": func() error {
			_, err := srv.handleGetWorkflowPolicy(ctx, &GetWorkflowPolicyInput{ProjectID: "proj-1"})
			return err
		},
		"upsert workflow policy": func() error {
			_, err := srv.handleUpsertWorkflowPolicy(ctx, &UpsertWorkflowPolicyInput{ProjectID: "proj-1"})
			return err
		},
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := call()
			require.True(t, isHumaStatusError(err, http.StatusForbidden), "got %v", err)
		})
	}
}
