package access_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
)

const (
	// siblingProject is another project of testOrg, and strangerProject one of
	// another organization.
	siblingProject  = "55555555-5555-5555-5555-555555555555"
	strangerProject = "66666666-6666-6666-6666-666666666666"
	otherOrg        = "org-2"
)

// tenantCaller is one credential kind, authenticated the way a request would be
// and holding everything it can hold in testProject.
type tenantCaller struct {
	name  string
	actor access.Actor
}

func tenantCallers(tb testing.TB) []tenantCaller {
	tb.Helper()
	full := []string{domain.PermissionJobsRead, domain.PermissionJobsWrite}
	key := func(orgID string) access.Actor {
		actor, _, err := keyAuthenticator(&domain.APIKey{
			ID: "key-1", ProjectID: testProject, OrgID: orgID, Scopes: full,
		}).Authenticate(tb.Context(), "198.51.100.1", testBearer)
		require.NoError(tb, err)
		return actor
	}
	issuer := newTestIssuer(tb)
	session, _, err := access.SessionAuthenticator{
		Verifier: issuer.verifier(), Store: memberOfTestOrg(), Lockout: &openLockout{},
	}.Authenticate(tb.Context(), "198.51.100.1", issuer.sign(tb, "key-1", sessionClaims("user-1", "session-1", time.Now())), testProject)
	require.NoError(tb, err)
	machine, err := access.AuthenticateMachine(tb.Context(),
		claimMappings{rows: []domain.OIDCClaimMapping{claimMapping("azp", "bot", nil, full)}},
		access.MachineToken{Subject: "client-1", Claims: map[string]any{"azp": "bot"}}, testProject)
	require.NoError(tb, err)

	return []tenantCaller{
		{"api key", key("")},
		{"organization key", key(testOrg)},
		{"session", session},
		{"oidc user", access.Actor{Kind: access.KindUser, ID: "user-1", ProjectID: testProject}},
		{"oidc machine", machine},
		{"run token", access.Actor{Kind: access.KindRunToken, ID: "run-1", ProjectID: testProject, Scopes: full}},
		{"management secret", access.Actor{Kind: access.KindInternal}},
	}
}

// tenantGrants gives user-1 the same role in testProject only.
func tenantGrants() grants {
	return grants{roles: map[string][]string{testProject + " user-1": {domain.PermissionJobsRead, domain.PermissionJobsWrite}}}
}

func TestTenantGrid(t *testing.T) {
	t.Parallel()
	callers := tenantCallers(t)

	for _, caller := range callers {
		for project, own := range map[string]bool{testProject: true, siblingProject: false, strangerProject: false} {
			for _, permission := range []string{domain.PermissionJobsRead, domain.PermissionJobsWrite} {
				allowed := own || caller.actor.Kind == access.KindInternal

				err := access.Authorize(t.Context(), tenantGrants(), caller.actor, access.Request{Permission: permission, ProjectID: project})

				if allowed {
					require.NoError(t, err, "ACC-139 %s %s in %s", caller.name, permission, project)
				} else {
					require.ErrorIs(t, err, access.ErrForbidden, "ACC-139 %s %s in %s", caller.name, permission, project)
				}
			}
		}

		own := access.CanReadOrg(caller.actor, testOrg)
		foreign := access.CanReadOrg(caller.actor, otherOrg)
		switch caller.name {
		case "management secret":
			require.NoError(t, own, caller.name)
			require.NoError(t, foreign, caller.name)
		case "organization key":
			require.NoError(t, own, "ACC-139 an organization key reads its own organization")
			require.ErrorIs(t, foreign, access.ErrForbidden, caller.name)
		default:
			require.ErrorIs(t, own, access.ErrForbidden, "ACC-139 %s reads one project at a time", caller.name)
			require.ErrorIs(t, foreign, access.ErrForbidden, caller.name)
		}
	}
}

// An organization-wide read covers every environment of every project, so a
// key bound to one environment never gets it.
func TestOrganizationReadNeedsAnUnboundKey(t *testing.T) {
	t.Parallel()
	bound := access.Actor{Kind: access.KindAPIKey, ProjectID: testProject, OrgID: testOrg, EnvironmentID: "env-a"}

	require.ErrorIs(t, access.CanReadOrg(bound, testOrg), access.ErrForbidden, "ACC-137")
}

// FuzzTenantGrid holds every credential to its own project whatever project and
// permission a request names.
func FuzzTenantGrid(f *testing.F) {
	for _, project := range []string{testProject, siblingProject, strangerProject, "", testProject + " ", "*"} {
		f.Add(project, domain.PermissionJobsRead)
		f.Add(project, domain.PermissionAll)
	}
	callers := tenantCallers(f)
	f.Fuzz(func(t *testing.T, project, permission string) {
		for i := range callers {
			caller := &callers[i]
			err := access.Authorize(context.Background(), tenantGrants(), caller.actor, access.Request{Permission: permission, ProjectID: project})

			if err == nil && caller.actor.Kind != access.KindInternal && project != testProject {
				t.Fatalf("%s reached project %q with %q", caller.name, project, permission)
			}
		}
	})
}
