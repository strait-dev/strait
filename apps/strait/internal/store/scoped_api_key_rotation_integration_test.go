//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScopedAPIKeyRotationHoldsTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	newKey := func(projectID string) *domain.APIKey {
		return &domain.APIKey{ProjectID: projectID, Name: "key", KeyHash: "hash-" + newID(), KeyPrefix: "strait_", Scopes: []string{"jobs:read"}}
	}
	old := newKey(owner.ProjectID())
	require.NoError(t, q.CreateAPIKey(ctx, old))
	grace := time.Now().Add(time.Hour)

	rows := func(t *testing.T) string {
		t.Helper()
		var got string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT jsonb_agg(to_jsonb(k) ORDER BY k.id)::text FROM api_keys k`).Scan(&got))
		return got
	}

	t.Run("DB-008 a rotation from another project writes nothing", func(t *testing.T) {
		before := rows(t)
		err := q.CreateRotatedAPIKeyScoped(ctx, other, old.ID, newKey(other.ProjectID()), grace)
		require.ErrorIs(t, err, store.ErrAPIKeyNotFound)
		assert.Equal(t, before, rows(t))
	})

	t.Run("DB-011 a replacement for another project is refused", func(t *testing.T) {
		before := rows(t)
		err := q.CreateRotatedAPIKeyScoped(ctx, owner, old.ID, newKey(other.ProjectID()), grace)
		require.ErrorIs(t, err, store.ErrScopeMismatch)
		assert.Equal(t, before, rows(t))
	})

	t.Run("DB-008 the key's own project rotates it once", func(t *testing.T) {
		next := newKey(owner.ProjectID())
		require.NoError(t, q.CreateRotatedAPIKeyScoped(ctx, owner, old.ID, next, grace))
		got, err := q.GetAPIKeyByID(ctx, owner, old.ID)
		require.NoError(t, err)
		assert.Equal(t, next.ID, got.ReplacedByKeyID)

		before := rows(t)
		err = q.CreateRotatedAPIKeyScoped(ctx, owner, old.ID, newKey(owner.ProjectID()), grace)
		require.ErrorIs(t, err, store.ErrAPIKeyNotRotatable)
		assert.Equal(t, before, rows(t))
	})
}
