package rest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/access"
	"strait/internal/domain"
)

// TestActorOnContext pins that every kind of caller an auth middleware puts on
// the context is read back as the same caller with the same grant.
func TestActorOnContext(t *testing.T) {
	t.Parallel()

	t.Run("ACC-181 the actor read from a request is the actor authentication put on it", func(t *testing.T) {
		t.Parallel()
		read := []string{domain.PermissionRunsRead}
		for name, actor := range map[string]access.Actor{
			"api key":                 {Kind: access.KindAPIKey, ID: "apikey:k1", ProjectID: "p1", EnvironmentID: "e1", Scopes: read},
			"organization key":        {Kind: access.KindAPIKey, ID: "apikey:k2", ProjectID: "p1", OrgID: "o1", Scopes: read},
			"machine":                 {Kind: access.KindMachine, ID: "oidc:ci", ProjectID: "p1", Scopes: read},
			"stream token":            {Kind: access.KindSSEToken, ID: "sse:p1", ProjectID: "p1", EnvironmentID: "e1", Scopes: read},
			"run token":               {Kind: access.KindRunToken, ID: "run:r1", ProjectID: "p1"},
			"person":                  {Kind: access.KindUser, ID: "u1", ProjectID: "p1"},
			"person with a ceiling":   {Kind: access.KindUser, ID: "u1", ProjectID: "p1", Ceiling: read},
			"person allowing nothing": {Kind: access.KindUser, ID: "u1", Ceiling: []string{}},
		} {
			ctx := withActor(context.Background(), actor)
			assert.Equal(t, actor, accessActor(ctx), name)
			assert.False(t, isInternalCaller(ctx), name)
		}
		// A person with no ceiling still carries an empty grant, never the nil
		// one that marks the management secret.
		person := withActor(context.Background(), access.Actor{Kind: access.KindUser, ID: "u1"})
		assert.NotNil(t, scopesFromContext(person))
	})
}
