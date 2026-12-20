package access_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

const (
	testProject = "11111111-1111-1111-1111-111111111111"
	testRawKey  = "strait_authz_test_key"
	testBearer  = "Bearer " + testRawKey
)

// grants is a person's permissions per "project user" pair.
type grants struct {
	roles    map[string][]string
	policies map[string]bool
	err      error
}

func (g grants) RolePermissions(_ context.Context, projectID, userID string) ([]string, error) {
	if g.err != nil {
		return nil, g.err
	}
	return g.roles[projectID+" "+userID], nil
}

func (g grants) PolicyAllows(_ context.Context, projectID, userID, permission string, resource access.Resource) bool {
	return g.policies[projectID+" "+userID+" "+permission+" "+resource.Type+"/"+resource.ID]
}

// openLockout never locks and counts what it was told.
type openLockout struct{ failures, resets int }

func (l *openLockout) IsBlockedScoped(context.Context, string, string) (bool, time.Duration) {
	return false, 0
}
func (l *openLockout) RecordFailureScoped(context.Context, string, string) { l.failures++ }
func (l *openLockout) ResetScoped(context.Context, string, string)         { l.resets++ }

func keyAuthenticator(key *domain.APIKey) access.KeyAuthenticator {
	return access.KeyAuthenticator{
		Lockout: &openLockout{},
		Lookup: func(_ context.Context, hash string) (*domain.APIKey, error) {
			if key == nil || hash != crypto.HashAPIKey(testRawKey) {
				return nil, store.ErrAPIKeyNotFound
			}
			return key, nil
		},
	}
}

func TestScopelessCredentialIsDenied(t *testing.T) {
	t.Parallel()

	for name, scopes := range map[string][]string{"nil": nil, "empty": {}} {
		t.Run("ACC-100 a key with "+name+" scopes never authenticates", func(t *testing.T) {
			t.Parallel()
			key := &domain.APIKey{ID: "k1", ProjectID: testProject, Scopes: scopes}

			_, got, err := keyAuthenticator(key).Authenticate(context.Background(), "10.0.0.1", testBearer)

			require.ErrorIs(t, err, access.ErrForbidden)
			assert.Nil(t, got)
		})

		t.Run("ACC-100 "+name+" scopes grant no permission to any kind of caller", func(t *testing.T) {
			t.Parallel()
			for _, kind := range []access.Kind{access.KindAPIKey, access.KindMachine, access.KindSSEToken, access.KindRunToken} {
				actor := access.Actor{Kind: kind, ID: "c", ProjectID: testProject, Scopes: scopes}
				for _, permission := range domain.Permissions() {
					err := access.Authorize(context.Background(), grants{}, actor, access.Request{Permission: permission, ProjectID: testProject})
					require.ErrorIs(t, err, access.ErrForbidden, "%s %s", kind, permission)
				}
				require.ErrorIs(t, access.CanGrant(actor, actor.Scopes, []string{domain.PermissionJobsRead}), access.ErrForbidden)
			}
		})
	}
}

func TestAuthorizePerson(t *testing.T) {
	t.Parallel()
	role := grants{
		roles:    map[string][]string{testProject + " u1": {domain.PermissionJobsRead}},
		policies: map[string]bool{testProject + " u1 " + domain.PermissionJobsWrite + " job/j1": true},
	}
	actor := access.Actor{Kind: access.KindUser, ID: "u1", ProjectID: testProject}
	check := func(a access.Actor, p access.Permissions, permission string, resource access.Resource) error {
		return access.Authorize(context.Background(), p, a, access.Request{Permission: permission, ProjectID: testProject, Resource: resource})
	}

	require.NoError(t, check(actor, role, domain.PermissionJobsRead, access.Resource{}))
	require.ErrorIs(t, check(actor, role, domain.PermissionJobsWrite, access.Resource{}), access.ErrForbidden)
	require.NoError(t, check(actor, role, domain.PermissionJobsWrite, access.Resource{Type: "job", ID: "j1"}))
	require.ErrorIs(t, check(actor, role, domain.PermissionJobsWrite, access.Resource{Type: "job", ID: "j2"}), access.ErrForbidden)

	// A token that asked for nothing gets nothing, whatever the role holds.
	limited := actor
	limited.Ceiling = []string{}
	require.ErrorIs(t, check(limited, role, domain.PermissionJobsRead, access.Resource{}), access.ErrForbidden)

	// A lookup that fails refuses the request.
	err := check(actor, grants{err: errors.New("database down")}, domain.PermissionJobsRead, access.Resource{})
	require.ErrorIs(t, err, access.ErrUnavailable)

	other := actor
	other.ProjectID = "22222222-2222-2222-2222-222222222222"
	require.ErrorIs(t, check(other, role, domain.PermissionJobsRead, access.Resource{}), access.ErrForbidden)
}

func TestCanGrantNeverExceedsTheCaller(t *testing.T) {
	t.Parallel()
	key := access.Actor{Kind: access.KindAPIKey}
	person := access.Actor{Kind: access.KindUser}
	limited := access.Actor{Kind: access.KindUser, Ceiling: []string{domain.PermissionJobsRead}}
	held := []string{domain.PermissionJobsRead, domain.PermissionJobsWrite}

	require.NoError(t, access.CanGrant(key, held, []string{domain.PermissionJobsRead}))
	require.ErrorIs(t, access.CanGrant(key, held, []string{domain.PermissionRBACManage}), access.ErrForbidden)
	require.ErrorIs(t, access.CanGrant(key, held, []string{domain.PermissionAll}), access.ErrForbidden)
	require.NoError(t, access.CanGrant(person, []string{domain.PermissionAll}, []string{domain.PermissionAll}))
	require.ErrorIs(t, access.CanGrant(limited, held, []string{domain.PermissionJobsWrite}), access.ErrForbidden)
	require.ErrorIs(t, access.CanGrant(access.Actor{}, nil, []string{domain.PermissionJobsRead}), access.ErrForbidden)
	require.NoError(t, access.CanGrant(access.Actor{Kind: access.KindInternal}, nil, []string{domain.PermissionAll}))
}
