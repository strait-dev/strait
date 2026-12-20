package access_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/ratelimit"
)

// attemptsPastBlock is more failed attempts than an address may make.
const attemptsPastBlock = 12

func TestOnlyAWrongKeyLeadsToABlock(t *testing.T) {
	t.Parallel()
	const address = "198.51.100.40"
	past := time.Now().Add(-time.Hour)
	key := func(change func(*domain.APIKey)) *domain.APIKey {
		k := &domain.APIKey{ID: "key-1", ProjectID: testProject, Scopes: []string{domain.PermissionJobsRead}}
		change(k)
		return k
	}

	for name, cause := range map[string]error{
		"a store that is down":     errors.New("connection refused"),
		"a store that is too slow": context.DeadlineExceeded,
	} {
		t.Run("ACC-220 "+name+" blocks nobody", func(t *testing.T) {
			t.Parallel()
			limiter, _, _ := limiterWithLog(t)
			down := access.KeyAuthenticator{
				Lockout: limiter,
				Lookup:  func(context.Context, string) (*domain.APIKey, error) { return nil, cause },
			}
			for range attemptsPastBlock {
				_, _, err := down.Authenticate(context.Background(), address, testBearer)
				require.ErrorIs(t, err, access.ErrUnavailable)
				require.ErrorIs(t, err, cause)
				require.NotErrorIs(t, err, access.ErrUnauthenticated)
			}

			up := keyAuthenticator(key(func(*domain.APIKey) {}))
			up.Lockout = limiter
			actor, _, err := up.Authenticate(context.Background(), address, testBearer)

			require.NoError(t, err)
			assert.Equal(t, "apikey:key-1", actor.ID)
		})
	}

	for name, tc := range map[string]struct {
		header string
		key    *domain.APIKey
	}{
		"an unknown key":                 {"Bearer strait_unknown", key(func(*domain.APIKey) {})},
		"a malformed key":                {"Bearer nothing", key(func(*domain.APIKey) {})},
		"a revoked key":                  {testBearer, key(func(k *domain.APIKey) { k.RevokedAt = &past })},
		"an expired key":                 {testBearer, key(func(k *domain.APIKey) { k.ExpiresAt = &past })},
		"a key rotated out of its grace": {testBearer, key(func(k *domain.APIKey) { k.ReplacedByKeyID, k.GraceExpiresAt = "key-2", &past })},
	} {
		t.Run("ACC-221 "+name+" still leads to a block", func(t *testing.T) {
			t.Parallel()
			limiter, _, _ := limiterWithLog(t)
			authenticator := keyAuthenticator(tc.key)
			authenticator.Lockout = limiter
			attempts := 0
			for ; attempts < attemptsPastBlock; attempts++ {
				_, _, err := authenticator.Authenticate(context.Background(), address, tc.header)
				if errors.Is(err, access.ErrLockedOut) {
					break
				}
				require.ErrorIs(t, err, access.ErrUnauthenticated)
			}

			assert.Less(t, attempts, attemptsPastBlock)
			blocked, _ := limiter.IsBlockedScoped(context.Background(), address, ratelimit.AuthScopeAPIKey)
			assert.True(t, blocked)
		})
	}
}
