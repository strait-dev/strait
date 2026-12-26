//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

func TestGetProjectRedaction_DBG023_DBG026(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	q.SetSealer(testSealer(t))
	signing, err := store.DeriveAuditSigningKey("project-redaction")
	require.NoError(t, err)
	q.SetAuditSigningKey(signing)

	project := func(slug string) store.ProjectScope {
		p := &domain.Project{ID: newID(), OrgID: "org-redaction", Name: slug, Slug: slug}
		require.NoError(t, q.CreateProject(ctx, p))
		scope := scopedProject(p.ID)
		require.NoError(t, q.CreateEnvironment(ctx, scope, &domain.Environment{
			Name: slug, Slug: slug, Variables: map[string]string{"OWN": "value-of-" + slug},
		}))
		return scope
	}
	first, second := project("first"), project("second")
	require.NoError(t, q.UpdateProjectSettings(ctx, first, domain.ProjectSettingsPatch{HiddenFields: &[]string{"a.b", "c"}}))

	one, err := q.GetProjectRedaction(ctx, first)
	require.NoError(t, err)
	two, err := q.GetProjectRedaction(ctx, second)
	require.NoError(t, err)

	t.Run("DBG-023 the values are those of the project and of no other", func(t *testing.T) {
		require.Len(t, one.Sealed, 1)
		assert.Equal(t, "value-of-first", string(one.Sealed[0].Reveal()))
		require.Len(t, two.Sealed, 1)
		assert.Equal(t, "value-of-second", string(two.Sealed[0].Reveal()))
	})
	t.Run("DBG-026 the hidden fields are those of the project, none by default", func(t *testing.T) {
		assert.Equal(t, []string{"a.b", "c"}, one.HiddenFields)
		assert.Empty(t, two.HiddenFields)
	})
	t.Run("DBG-026 each project has a key of its own that stays the same", func(t *testing.T) {
		again, err := q.GetProjectRedaction(ctx, first)
		require.NoError(t, err)
		assert.Equal(t, crypto.HiddenFieldKeySize, one.Key.Len())
		assert.Equal(t, one.Key.Reveal(), again.Key.Reveal())
		assert.NotEqual(t, one.Key.Reveal(), two.Key.Reveal())
	})
}
