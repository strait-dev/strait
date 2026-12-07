package access_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/access"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The identity of a signed-in person comes from the signed token and nothing
// else: Authenticate takes no other claim about who is calling.
func TestSessionActor(t *testing.T) {
	t.Parallel()

	t.Run("ACC-066 the actor is the user and session of the token", func(t *testing.T) {
		t.Parallel()
		issuer := newTestIssuer(t)
		authenticator := access.SessionAuthenticator{Verifier: issuer.verifier(), Store: memberOfTestOrg(), Lockout: &openLockout{}}
		token := issuer.sign(t, "key-1", sessionClaims("user-1", "session-1", time.Now()))

		actor, _, err := authenticator.Authenticate(context.Background(), "10.0.0.1", token, testProject)

		require.NoError(t, err)
		assert.Equal(t, access.Actor{
			Kind:      access.KindUser,
			ID:        "user-1",
			ProjectID: testProject,
			SessionID: "session-1",
			RoleID:    "role-1",
		}, actor)
	})
}
