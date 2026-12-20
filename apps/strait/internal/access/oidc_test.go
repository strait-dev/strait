package access_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

type claimMappings struct {
	rows []domain.OIDCClaimMapping
	err  error
	// people are the subjects the organization knows as members, past or present.
	people    []string
	peopleErr error
}

func (m claimMappings) ListOIDCClaimMappings(context.Context, store.ProjectScope) ([]domain.OIDCClaimMapping, error) {
	return m.rows, m.err
}

func (m claimMappings) HasOrgMembershipRecord(_ context.Context, _ store.ProjectScope, userID string) (bool, error) {
	return slices.Contains(m.people, userID), m.peopleErr
}

func claimMapping(claim, value string, scopes, rolePermissions []string) domain.OIDCClaimMapping {
	return domain.OIDCClaimMapping{
		ProjectID: testProject, ClaimName: claim, ClaimValue: value,
		Scopes: scopes, RolePermissions: rolePermissions,
	}
}

func TestMachineClaimMapping(t *testing.T) {
	t.Parallel()
	deployer := claimMappings{rows: []domain.OIDCClaimMapping{
		claimMapping("azp", "deploy-bot", nil, []string{domain.PermissionJobsRead, domain.PermissionJobsWrite, domain.PermissionRunsRead}),
		claimMapping("groups", "operators", []string{domain.PermissionRunsWrite, domain.PermissionSecretsRead}, []string{domain.PermissionRunsWrite}),
	}}
	authenticate := func(mappings claimMappings, token access.MachineToken) (access.Actor, error) {
		return access.AuthenticateMachine(t.Context(), mappings, token, testProject)
	}

	t.Run("ACC-082 a matching claim gives the role's permissions and nothing else", func(t *testing.T) {
		t.Parallel()
		actor, err := authenticate(deployer, access.MachineToken{Subject: "client-1", Claims: map[string]any{"azp": "deploy-bot"}})

		require.NoError(t, err)
		assert.Equal(t, access.Actor{
			Kind: access.KindMachine, ID: "oidc:client-1", ProjectID: testProject,
			Scopes: []string{domain.PermissionJobsRead, domain.PermissionJobsWrite, domain.PermissionRunsRead},
		}, actor)
	})

	t.Run("ACC-082 mappings add up, and listed scopes never exceed the role", func(t *testing.T) {
		t.Parallel()
		actor, err := authenticate(deployer, access.MachineToken{Subject: "client-1", Claims: map[string]any{
			"azp": "deploy-bot", "groups": []any{"readers", "operators"},
		}})

		require.NoError(t, err)
		assert.ElementsMatch(t, []string{
			domain.PermissionJobsRead, domain.PermissionJobsWrite, domain.PermissionRunsRead, domain.PermissionRunsWrite,
		}, actor.Scopes)
	})

	t.Run("ACC-082 the token's own scopes narrow the mapping", func(t *testing.T) {
		t.Parallel()
		token := access.MachineToken{Subject: "client-1", Claims: map[string]any{"azp": "deploy-bot"}}

		token.Scopes = []string{domain.PermissionJobsRead, domain.PermissionSecretsRead}
		actor, err := authenticate(deployer, token)
		require.NoError(t, err)
		assert.Equal(t, []string{domain.PermissionJobsRead}, actor.Scopes)

		token.Scopes = []string{}
		_, err = authenticate(deployer, token)
		require.ErrorIs(t, err, access.ErrForbidden)
	})

	t.Run("ACC-082 an admin role never gives a machine the key or role scopes", func(t *testing.T) {
		t.Parallel()
		admin := claimMappings{rows: []domain.OIDCClaimMapping{claimMapping("sub", "client-1", nil, []string{domain.PermissionAll})}}

		actor, err := authenticate(admin, access.MachineToken{Subject: "client-1", Claims: map[string]any{"sub": "client-1"}})

		require.NoError(t, err)
		assert.Contains(t, actor.Scopes, domain.PermissionJobsWrite)
		assert.NotContains(t, actor.Scopes, domain.PermissionAll)
		assert.NotContains(t, actor.Scopes, domain.PermissionAPIKeysManage)
		assert.NotContains(t, actor.Scopes, domain.PermissionRBACManage)
	})

	foreign := claimMapping("azp", "deploy-bot", nil, []string{domain.PermissionJobsRead})
	foreign.ProjectID = "33333333-3333-3333-3333-333333333333"
	for name, tc := range map[string]struct {
		mappings claimMappings
		token    access.MachineToken
		project  string
	}{
		"no mapping configured":   {claimMappings{}, access.MachineToken{Subject: "c", Claims: map[string]any{"azp": "deploy-bot"}}, testProject},
		"another value":           {deployer, access.MachineToken{Subject: "c", Claims: map[string]any{"azp": "deploy-bot-2"}}, testProject},
		"another claim":           {deployer, access.MachineToken{Subject: "c", Claims: map[string]any{"client": "deploy-bot"}}, testProject},
		"a claim that is no text": {deployer, access.MachineToken{Subject: "c", Claims: map[string]any{"azp": true}}, testProject},
		"no subject":              {deployer, access.MachineToken{Claims: map[string]any{"azp": "deploy-bot"}}, testProject},
		"no project":              {deployer, access.MachineToken{Subject: "c", Claims: map[string]any{"azp": "deploy-bot"}}, ""},
		"a mapping of another project": {
			claimMappings{rows: []domain.OIDCClaimMapping{foreign}},
			access.MachineToken{Subject: "c", Claims: map[string]any{"azp": "deploy-bot"}},
			testProject,
		},
		"a mapping on the issuer": {
			claimMappings{rows: []domain.OIDCClaimMapping{claimMapping("iss", testIssuerName, nil, []string{domain.PermissionJobsRead})}},
			access.MachineToken{Subject: "c", Claims: map[string]any{"iss": testIssuerName}},
			testProject,
		},
	} {
		t.Run("ACC-082 an unmapped token is refused: "+name, func(t *testing.T) {
			t.Parallel()
			_, err := access.AuthenticateMachine(t.Context(), tc.mappings, tc.token, tc.project)

			require.ErrorIs(t, err, access.ErrForbidden)
		})
	}

	t.Run("ACC-082 a person of the organization is not a machine", func(t *testing.T) {
		t.Parallel()
		mappings := claimMappings{rows: deployer.rows, people: []string{"user-1"}}

		_, err := authenticate(mappings, access.MachineToken{Subject: "user-1", Claims: map[string]any{"azp": "deploy-bot"}})

		require.ErrorIs(t, err, access.ErrForbidden)
	})

	t.Run("an unreadable membership record admits nobody", func(t *testing.T) {
		t.Parallel()
		mappings := claimMappings{rows: deployer.rows, peopleErr: errors.New("down")}

		_, err := authenticate(mappings, access.MachineToken{Subject: "c", Claims: map[string]any{"azp": "deploy-bot"}})

		require.ErrorIs(t, err, access.ErrUnavailable)
	})

	t.Run("an unreadable mapping table admits nobody", func(t *testing.T) {
		t.Parallel()
		_, err := authenticate(claimMappings{err: errors.New("down")}, access.MachineToken{Subject: "c", Claims: map[string]any{"azp": "deploy-bot"}})

		require.ErrorIs(t, err, access.ErrUnavailable)
	})
}

type scopedClaimMappings struct {
	claimMappings

	ctxs []context.Context
}

func (m *scopedClaimMappings) ListOIDCClaimMappings(ctx context.Context, scope store.ProjectScope) ([]domain.OIDCClaimMapping, error) {
	m.ctxs = append(m.ctxs, ctx)
	return m.claimMappings.ListOIDCClaimMappings(ctx, scope)
}

func (m *scopedClaimMappings) HasOrgMembershipRecord(ctx context.Context, scope store.ProjectScope, userID string) (bool, error) {
	m.ctxs = append(m.ctxs, ctx)
	return m.claimMappings.HasOrgMembershipRecord(ctx, scope, userID)
}

// TestAuthenticateMachineScopesMappingLookups pins the project scope on the
// mapping and membership lookups before the final request scope exists.
func TestAuthenticateMachineScopesMappingLookups(t *testing.T) {
	t.Parallel()
	rows := []domain.OIDCClaimMapping{
		claimMapping("azp", "deploy-bot", nil, []string{domain.PermissionJobsRead}),
	}
	mappings := &scopedClaimMappings{}
	mappings.rows = rows

	actor, err := access.AuthenticateMachine(t.Context(), mappings, access.MachineToken{
		Subject: "client-1", Claims: map[string]any{"azp": "deploy-bot"},
	}, testProject)
	require.NoError(t, err)
	assert.Equal(t, testProject, actor.ProjectID)
	require.Len(t, mappings.ctxs, 2)
	for _, ctx := range mappings.ctxs {
		project, ok := store.ScopedProject(ctx)
		require.True(t, ok, "machine mapping lookup must carry a project scope")
		assert.Equal(t, testProject, project)
	}
}
