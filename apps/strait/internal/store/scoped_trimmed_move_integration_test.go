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

// A move into dead_letter that trims the queue in its own transaction holds the project of the
// caller: another project cannot move the run, and nothing is hidden when it tries.
func TestUpdateRunStatusForActiveRunTrimmedScopedHoldsTheProject(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	old := deadLetters(t, ctx, q, job, 2)
	entrant := runningRunsOf(t, ctx, q, job, 1)[0]
	limits := store.DLQLimits{MaxPerJob: 2}
	fields := func() map[string]any {
		return map[string]any{"finished_at": time.Now(), "error": "gave up", "failure_reason": domain.FailureReasonCrash}
	}

	t.Run("DB-008 another project cannot move the run or trim the queue", func(t *testing.T) {
		err := q.UpdateRunStatusForActiveRunTrimmedScoped(ctx, other, entrant,
			domain.RunStateRunning, domain.RunStateDeadLetter, fields(), 1, limits)

		require.Error(t, err)
		assert.Empty(t, maskedRuns(t, ctx))
		run, getErr := q.GetRun(ctx, entrant)
		require.NoError(t, getErr)
		assert.Equal(t, domain.RunStateRunning, run.Status)
	})

	t.Run("DB-013 no scope is refused", func(t *testing.T) {
		err := q.UpdateRunStatusForActiveRunTrimmedScoped(ctx, store.ProjectScope{}, entrant,
			domain.RunStateRunning, domain.RunStateDeadLetter, fields(), 1, limits)

		require.ErrorIs(t, err, store.ErrMissingScope)
	})

	t.Run("DB-008 the owner moves the run and the oldest dead letter is hidden", func(t *testing.T) {
		require.NoError(t, q.UpdateRunStatusForActiveRunTrimmedScoped(ctx, owner, entrant,
			domain.RunStateRunning, domain.RunStateDeadLetter, fields(), 1, limits))

		assert.Equal(t, old[:1], maskedRuns(t, ctx))
		assert.Equal(t, 2, visibleLetters(t, ctx, job))
	})
}
