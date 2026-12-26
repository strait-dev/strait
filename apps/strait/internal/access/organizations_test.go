package access_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/store"
)

const testOrg = "org-1"

// orgMembers is one project's organization and its members' roles.
type orgMembers struct {
	org   string
	roles map[string]domain.OrgRole
	err   error
}

func (m orgMembers) ResolveOrgScope(_ context.Context, orgID string) (store.OrgScope, error) {
	if m.err != nil {
		return store.OrgScope{}, m.err
	}
	return store.NewOrgScope(orgID, testProject)
}

func (m orgMembers) GetOrgMembership(_ context.Context, _ store.ProjectScope, userID string) (domain.OrgMembership, error) {
	if m.err != nil {
		return domain.OrgMembership{}, m.err
	}
	return domain.OrgMembership{OrgID: m.org, Role: m.roles[userID]}, nil
}

func (m orgMembers) GetOrgRole(_ context.Context, org store.OrgScope, userID string) (domain.OrgRole, error) {
	if m.err != nil || org.OrgID() != m.org {
		return "", m.err
	}
	return m.roles[userID], nil
}

func testOrganizations() access.Organizations {
	return access.Organizations{Store: orgMembers{org: testOrg, roles: map[string]domain.OrgRole{
		"owner":  domain.OrgRoleOwner,
		"admin":  domain.OrgRoleAdmin,
		"member": domain.OrgRoleMember,
	}}}
}

func person(id string) access.Actor {
	return access.Actor{Kind: access.KindUser, ID: id, ProjectID: testProject}
}

func TestWhoMayCreateAnOrganizationKey(t *testing.T) {
	t.Parallel()

	projectAdminKey := access.Actor{Kind: access.KindAPIKey, ID: "apikey:k1", ProjectID: testProject, Scopes: []string{domain.PermissionAll}}
	orgKey := projectAdminKey
	orgKey.OrgID = testOrg

	cases := map[string]struct {
		actor   access.Actor
		allowed bool
	}{
		"the organization owner":                 {actor: person("owner"), allowed: true},
		"an organization admin":                  {actor: person("admin"), allowed: true},
		"a plain member":                         {actor: person("member")},
		"a project admin outside the org roles":  {actor: person("project-admin")},
		"a project key with every scope":         {actor: projectAdminKey},
		"an organization key":                    {actor: orgKey},
		"an OIDC machine":                        {actor: access.Actor{Kind: access.KindMachine, ID: "oidc:ci", Scopes: []string{domain.PermissionAll}}},
		"the management secret itself":           {actor: access.Actor{Kind: access.KindInternal}, allowed: true},
		"the management secret for the owner":    {actor: access.Actor{Kind: access.KindInternal, ID: "owner"}, allowed: true},
		"the management secret for a plain user": {actor: access.Actor{Kind: access.KindInternal, ID: "member"}},
	}
	for name, tc := range cases {
		t.Run("ACC-126 "+name, func(t *testing.T) {
			t.Parallel()

			err := testOrganizations().CanCreateKey(context.Background(), tc.actor, testProject, testOrg)

			if tc.allowed {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, access.ErrForbidden)
		})
	}

	t.Run("ACC-126 a key cannot name an organization its project is not in", func(t *testing.T) {
		t.Parallel()
		for _, actor := range []access.Actor{person("owner"), {Kind: access.KindInternal}} {
			err := testOrganizations().CanCreateKey(context.Background(), actor, testProject, "org-2")
			require.ErrorIs(t, err, access.ErrForbidden)
		}
		inNoOrg := access.Organizations{Store: orgMembers{}}
		err := inNoOrg.CanCreateKey(context.Background(), access.Actor{Kind: access.KindInternal}, testProject, "")
		assert.ErrorIs(t, err, access.ErrForbidden)
	})

	t.Run("ACC-126 a membership that cannot be read refuses", func(t *testing.T) {
		t.Parallel()
		down := access.Organizations{Store: orgMembers{err: errors.New("database is down")}}

		err := down.CanCreateKey(context.Background(), person("owner"), testProject, testOrg)

		require.ErrorIs(t, err, access.ErrUnavailable)
		_, err = down.Scope(context.Background(), testOrg)
		assert.ErrorIs(t, err, access.ErrUnavailable)
	})
}

func TestOrganizationOwnerWithoutAProjectRole(t *testing.T) {
	t.Parallel()

	t.Run("ACC-127 the owner has no permission in a project where they hold no role", func(t *testing.T) {
		t.Parallel()
		for _, permission := range domain.Permissions() {
			err := access.Authorize(context.Background(), grants{}, person("owner"),
				access.Request{Permission: permission, ProjectID: testProject})
			assert.ErrorIs(t, err, access.ErrForbidden, permission)
		}
	})

	t.Run("ACC-127 only the owner may grant themselves a role", func(t *testing.T) {
		t.Parallel()
		organizations := testOrganizations()

		assert.NoError(t, organizations.CanSelfGrant(context.Background(), person("owner"), testProject))
		assert.NoError(t, organizations.CanSelfGrant(context.Background(),
			access.Actor{Kind: access.KindInternal, ID: "owner"}, testProject))
		for _, actor := range []access.Actor{
			person("admin"),
			person("member"),
			person("stranger"),
			{Kind: access.KindInternal},
			{Kind: access.KindAPIKey, ID: "owner", ProjectID: testProject, Scopes: []string{domain.PermissionAll}},
		} {
			err := organizations.CanSelfGrant(context.Background(), actor, testProject)
			assert.ErrorIs(t, err, access.ErrForbidden, "%s %s", actor.Kind, actor.ID)
		}
	})

	t.Run("ACC-127 a scoped token without rbac:manage cannot self-grant", func(t *testing.T) {
		t.Parallel()
		limited := person("owner")
		limited.Ceiling = []string{domain.PermissionJobsRead}

		err := testOrganizations().CanSelfGrant(context.Background(), limited, testProject)

		assert.ErrorIs(t, err, access.ErrForbidden)
	})
}

func TestParseOrganizationRole(t *testing.T) {
	t.Parallel()

	for value, want := range map[string]domain.OrgRole{
		"":              domain.OrgRoleMember,
		"member":        domain.OrgRoleMember,
		"admin":         domain.OrgRoleAdmin,
		"owner":         domain.OrgRoleOwner,
		"member, owner": domain.OrgRoleOwner,
		"billing,admin": domain.OrgRoleAdmin,
	} {
		got, err := domain.ParseOrgRole(value)
		require.NoError(t, err, value)
		assert.Equal(t, want, got, value)
	}
	_, err := domain.ParseOrgRole("superuser")
	assert.Error(t, err)
}

func TestWhoMayManageAnOrganization(t *testing.T) {
	t.Parallel()
	orgKey := access.Actor{Kind: access.KindAPIKey, ID: "apikey:k1", ProjectID: testProject, OrgID: testOrg, Scopes: []string{domain.PermissionProjectsManage}}
	envKey := orgKey
	envKey.EnvironmentID = "env-1"
	weakKey := orgKey
	weakKey.Scopes = []string{domain.PermissionProjectsRead}
	projectKey := orgKey
	projectKey.OrgID = ""
	narrowOwner := person("owner")
	narrowOwner.Ceiling = []string{domain.PermissionProjectsRead}

	for name, tc := range map[string]struct {
		actor   access.Actor
		org     string
		allowed bool
	}{
		"an owner":                               {actor: person("owner"), org: testOrg, allowed: true},
		"an admin":                               {actor: person("admin"), org: testOrg, allowed: true},
		"a plain member":                         {actor: person("member"), org: testOrg},
		"a stranger":                             {actor: person("stranger"), org: testOrg},
		"an owner of another organization":       {actor: person("owner"), org: "org-2"},
		"an owner whose token lacks the scope":   {actor: narrowOwner, org: testOrg},
		"an organization key":                    {actor: orgKey, org: testOrg, allowed: true},
		"an organization key elsewhere":          {actor: orgKey, org: "org-2"},
		"an organization key without the scope":  {actor: weakKey, org: testOrg},
		"an environment-bound organization key":  {actor: envKey, org: testOrg},
		"a project key":                          {actor: projectKey, org: testOrg},
		"a machine":                              {actor: access.Actor{Kind: access.KindMachine, ID: "oidc:ci", Scopes: []string{domain.PermissionAll}}, org: testOrg},
		"the management secret itself":           {actor: access.Actor{Kind: access.KindInternal}, org: testOrg, allowed: true},
		"the management secret for the owner":    {actor: access.Actor{Kind: access.KindInternal, ID: "owner"}, org: testOrg, allowed: true},
		"the management secret for a plain user": {actor: access.Actor{Kind: access.KindInternal, ID: "member"}, org: testOrg},
		"no organization":                        {actor: access.Actor{Kind: access.KindInternal}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := testOrganizations().CanManage(t.Context(), tc.actor, tc.org, domain.PermissionProjectsManage)

			if tc.allowed {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, access.ErrForbidden)
		})
	}

	t.Run("a membership that cannot be read refuses", func(t *testing.T) {
		t.Parallel()
		organizations := access.Organizations{Store: orgMembers{org: testOrg, err: errors.New("down")}}

		err := organizations.CanManage(t.Context(), person("owner"), testOrg, domain.PermissionProjectsManage)

		require.ErrorIs(t, err, access.ErrUnavailable)
	})
}

// A refusal is shown as such only to a member of the organization; anyone else
// is told it does not exist, so the answer to this must not guess.
func TestOrganizationMembership(t *testing.T) {
	t.Parallel()

	for userID, want := range map[string]bool{"owner": true, "admin": true, "member": true, "stranger": false} {
		member, err := testOrganizations().IsMember(t.Context(), person(userID), testOrg)

		require.NoError(t, err, userID)
		assert.Equal(t, want, member, userID)
	}

	member, err := testOrganizations().IsMember(t.Context(), person("owner"), "another-org")
	require.NoError(t, err)
	assert.False(t, member)

	broken := access.Organizations{Store: orgMembers{org: testOrg, err: errors.New("down")}}
	member, err = broken.IsMember(t.Context(), person("owner"), testOrg)
	require.ErrorIs(t, err, access.ErrUnavailable)
	assert.False(t, member)
}
