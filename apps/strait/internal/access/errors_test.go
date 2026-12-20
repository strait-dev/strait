package access_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
)

// shutLockout has locked every address out.
type shutLockout struct{ openLockout }

func (*shutLockout) IsBlockedScoped(context.Context, string, string) (bool, time.Duration) {
	return true, time.Minute
}

func TestEachRefusalIsTyped(t *testing.T) {
	t.Parallel()
	past := time.Now().Add(-time.Hour)
	key := func(mutate func(*domain.APIKey)) *domain.APIKey {
		k := &domain.APIKey{ID: "k1", ProjectID: testProject, Scopes: []string{domain.PermissionJobsRead}}
		mutate(k)
		return k
	}
	authenticate := func(a access.KeyAuthenticator, header string) error {
		_, _, err := a.Authenticate(context.Background(), "10.0.0.1", header)
		return err
	}

	cases := []struct {
		name string
		err  func() error
		want []error
	}{
		{
			name: "Unauthenticated",
			err:  func() error { return authenticate(keyAuthenticator(nil), testBearer) },
			want: []error{access.ErrUnauthenticated},
		},
		{
			name: "Forbidden",
			err: func() error {
				actor := access.Actor{Kind: access.KindAPIKey, ProjectID: testProject, Scopes: []string{domain.PermissionJobsRead}}
				return access.Authorize(context.Background(), grants{}, actor, access.Request{Permission: domain.PermissionJobsWrite, ProjectID: testProject})
			},
			want: []error{access.ErrForbidden},
		},
		{
			name: "KeyRevoked",
			err: func() error {
				return authenticate(keyAuthenticator(key(func(k *domain.APIKey) { k.RevokedAt = &past })), testBearer)
			},
			want: []error{access.ErrKeyRevoked, access.ErrUnauthenticated},
		},
		{
			name: "KeyExpired",
			err: func() error {
				return authenticate(keyAuthenticator(key(func(k *domain.APIKey) { k.ExpiresAt = &past })), testBearer)
			},
			want: []error{access.ErrKeyExpired, access.ErrUnauthenticated},
		},
		{
			name: "GraceExpired",
			err: func() error {
				return authenticate(keyAuthenticator(key(func(k *domain.APIKey) {
					k.ReplacedByKeyID = "k2"
					k.GraceExpiresAt = &past
				})), testBearer)
			},
			want: []error{access.ErrGraceExpired, access.ErrUnauthenticated},
		},
		{
			name: "LockedOut",
			err: func() error {
				a := keyAuthenticator(nil)
				a.Lockout = &shutLockout{}
				return authenticate(a, testBearer)
			},
			want: []error{access.ErrLockedOut},
		},
		{
			name: "TokenInvalid",
			err: func() error {
				_, err := access.SessionVerifier{Issuer: testIssuerName, Audience: testSessionAudience}.
					Verify(context.Background(), "not-a-token")
				return err
			},
			want: []error{access.ErrTokenInvalid, access.ErrUnauthenticated},
		},
	}
	for _, tc := range cases {
		t.Run("ACC-147 "+tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.err()
			for _, want := range tc.want {
				require.ErrorIs(t, err, want)
			}
			var denial *access.DeniedError
			require.ErrorAs(t, err, &denial)
			assert.NotEmpty(t, access.Reason(err, ""))
		})
	}
}

func TestKeyAttemptsFeedTheLockout(t *testing.T) {
	t.Parallel()
	lockout := &openLockout{}
	a := keyAuthenticator(&domain.APIKey{ID: "k1", ProjectID: testProject, Scopes: []string{domain.PermissionJobsRead}})
	a.Lockout = lockout

	_, _, err := a.Authenticate(context.Background(), "10.0.0.1", "Bearer strait_wrong")
	require.ErrorIs(t, err, access.ErrUnauthenticated)
	actor, key, err := a.Authenticate(context.Background(), "10.0.0.1", testBearer)
	require.NoError(t, err)

	assert.Equal(t, 1, lockout.failures)
	assert.Equal(t, 1, lockout.resets)
	assert.Equal(t, access.KindAPIKey, actor.Kind)
	assert.Equal(t, "apikey:k1", actor.ID)
	assert.Equal(t, testProject, actor.ProjectID)
	assert.Equal(t, "k1", key.ID)
}
