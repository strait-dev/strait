//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A request that lists the state of a run reads it through the project of the caller. The state of
// a run of another project is not listed.
func TestScopedRunStateReadHoldsTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	job := baseJob(newID(), owner.ProjectID())
	require.NoError(t, q.CreateJob(ctx, job))
	run := mustCreateRun(t, ctx, q, job)
	require.NoError(t, q.UpsertRunState(ctx, &domain.RunState{RunID: run.ID, StateKey: "cursor", Value: []byte(`"a"`)}))

	t.Run("DB-004 the owner lists the state of its run", func(t *testing.T) {
		items, err := q.ListRunStateScoped(ctx, owner, run.ID)
		require.NoError(t, err)
		require.Len(t, items, 1)
		assert.Equal(t, "cursor", items[0].StateKey)
	})
	t.Run("DB-004 another project lists nothing", func(t *testing.T) {
		items, err := q.ListRunStateScoped(ctx, other, run.ID)
		require.NoError(t, err)
		assert.Empty(t, items)
	})
	t.Run("DB-013 no scope is refused", func(t *testing.T) {
		_, err := q.ListRunStateScoped(ctx, store.ProjectScope{}, run.ID)
		require.ErrorIs(t, err, store.ErrMissingScope)
	})
}
