package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/ratelimit"
)

// TestWorkerKeyLifetime pins that the worker plane and the REST authenticator
// stop a key for the same lifetime reasons.
func TestWorkerKeyLifetime(t *testing.T) {
	t.Parallel()

	t.Run("ACC-183 the worker plane and the REST authenticator stop a key at the same lifetimes", func(t *testing.T) {
		t.Parallel()
		past, future := time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
		for name, tc := range map[string]struct {
			key      domain.APIKey
			lifetime domain.KeyLifetime
			rest     error
		}{
			"live":              {key: domain.APIKey{ExpiresAt: &future, GraceExpiresAt: &future}},
			"revoked":           {key: domain.APIKey{RevokedAt: &past}, lifetime: domain.KeyRevoked, rest: access.ErrKeyRevoked},
			"revoked and aged":  {key: domain.APIKey{RevokedAt: &past, ExpiresAt: &past}, lifetime: domain.KeyRevoked, rest: access.ErrKeyRevoked},
			"expired":           {key: domain.APIKey{ExpiresAt: &past}, lifetime: domain.KeyExpired, rest: access.ErrKeyExpired},
			"past its rotation": {key: domain.APIKey{GraceExpiresAt: &past}, lifetime: domain.KeyGraceEnded, rest: access.ErrGraceExpired},
		} {
			key := tc.key
			key.ID, key.ProjectID, key.Scopes = "key-1", "project-1", []string{domain.PermissionWorkersConnect}
			rest := access.KeyAuthenticator{
				Lookup:  func(context.Context, string) (*domain.APIKey, error) { return &key, nil },
				Lockout: (*ratelimit.AuthLimiter)(nil),
			}
			_, _, restErr := rest.Authenticate(context.Background(), "192.0.2.1", "Bearer strait_abc")
			workerErr := validateWorkerAPIKey(&key)

			assert.Equal(t, tc.lifetime, key.LifetimeAt(time.Now()), name)
			if tc.rest == nil {
				require.NoError(t, restErr, name)
				require.NoError(t, workerErr, name)
				continue
			}
			require.ErrorIs(t, restErr, tc.rest, name)
			assert.Equal(t, codes.Unauthenticated, status.Code(workerErr), name)
		}
	})
}
