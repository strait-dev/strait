//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// SEC-102: a rotation that died leaves a key whose secret may have been delivered. It ends with the key it
// was made for.
func TestUnfinishedReplacement_SEC102_EndsWithItsKey(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	for name, end := range map[string]func(t *testing.T, scope store.ProjectScope, old *domain.APIKey){
		"SEC-102 the old key is revoked": func(t *testing.T, scope store.ProjectScope, old *domain.APIKey) {
			t.Helper()
			require.NoError(t, q.RevokeAPIKey(ctx, scope, old.ID))
		},
		"SEC-102 the old key is rotated by hand": func(t *testing.T, scope store.ProjectScope, old *domain.APIKey) {
			t.Helper()
			next := rotationKey(old.ProjectID)
			require.NoError(t, q.CreateRotatedAPIKeyScoped(ctx, scope, old.ID, next, time.Now().Add(time.Hour)))
			got, err := q.GetAPIKeyByHash(ctx, next.KeyHash)
			require.NoError(t, err)
			assert.Nil(t, got.RevokedAt, "the key of the manual rotation works")
		},
	} {
		t.Run(name, func(t *testing.T) {
			old := rotationKey(testutil.ID("proj-unfinished-" + newID()))
			require.NoError(t, q.CreateAPIKey(ctx, old))
			scope := scopedProject(old.ProjectID)
			unfinished := rotationKey(old.ProjectID)
			require.NoError(t, q.StartAPIKeyRotation(ctx, scope, old.ID, unfinished))
			end(t, scope, old)
			got, err := q.GetAPIKeyByHash(ctx, unfinished.KeyHash)
			require.NoError(t, err)
			assert.NotNil(t, got.RevokedAt)
		})
	}
}

func rotationKey(projectID string) *domain.APIKey {
	hash := newID()
	return &domain.APIKey{ProjectID: projectID, Name: hash, KeyHash: hash, KeyPrefix: hash[:8], Scopes: []string{"jobs:read"}}
}
