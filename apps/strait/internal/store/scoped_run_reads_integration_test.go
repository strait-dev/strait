//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScopedRunBatchReadHoldsTheScope(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	mine := mustCreateRun(t, ctx, q, mustCreateJob(t, ctx, q, owner.ProjectID()))
	theirs := mustCreateRun(t, ctx, q, mustCreateJob(t, ctx, q, other.ProjectID()))

	t.Run("DB-002 a batch read returns only the runs of the scope", func(t *testing.T) {
		got, err := q.GetRunsByIDsScoped(ctx, owner, []string{mine.ID, theirs.ID, newID()})
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, mine.ProjectID, got[mine.ID].ProjectID)
		assert.Equal(t, domain.RunStateQueued, got[mine.ID].Status)
	})
}
