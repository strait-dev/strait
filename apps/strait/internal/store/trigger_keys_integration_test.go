//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/require"
)

// mustCreateKeyedRun inserts a run and claims its idempotency key in one
// transaction, as the run writer does.
func mustCreateKeyedRun(t *testing.T, ctx context.Context, q *store.Queries, run *domain.JobRun) {
	t.Helper()
	require.NoError(t, q.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		heldBy, err := store.ClaimTriggerKey(txCtx, tx, store.TriggerKey{
			ProjectID:    run.ProjectID,
			Kind:         store.TriggerKeyJob,
			DefinitionID: run.JobID,
			Key:          run.IdempotencyKey,
		}, run.ID)
		if err != nil {
			return err
		}
		require.Empty(t, heldBy)
		insert, err := store.PrepareRunInsert(run)
		if err != nil {
			return err
		}
		return store.InsertRun(txCtx, tx, run, insert)
	}))
}

func mustFinishRun(t *testing.T, ctx context.Context, q *store.Queries, runID string) {
	t.Helper()
	require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning,
		map[string]any{"started_at": time.Now().UTC()}))
	require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateCompleted,
		map[string]any{"finished_at": time.Now().UTC()}))
}

// ageTriggerKey moves a run's key into the past by age.
func ageTriggerKey(t *testing.T, ctx context.Context, runID, age string) {
	t.Helper()
	tag, err := testDB.Pool.Exec(ctx, `
		UPDATE trigger_keys
		SET created_at = NOW() - $2::interval, expires_at = NOW() - $2::interval + INTERVAL '24 hours'
		WHERE run_id = $1::uuid`, runID, age)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected())
}

// A paused run still holds its key, and an expired run never ran: the run insert
// refuses a second run for either, whatever the key row says.
func TestRunInsertRefusesAHeldKey(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)

	for _, state := range []domain.RunStateName{domain.RunStatePaused, domain.RunStateExpired} {
		t.Run("RUNS-022 no second run is inserted for the key of a run left "+string(state), func(t *testing.T) {
			mustClean(t, ctx)
			job := mustCreateJob(t, ctx, q, testutil.ID("project-held-key-"+string(state)))
			first := testutil.BuildRun(job, &testutil.RunOpts{IdempotencyKey: testutil.Ptr("k")})
			require.NoError(t, q.CreateRun(ctx, first))
			if state == domain.RunStatePaused {
				require.NoError(t, q.UpdateRunStatus(ctx, first.ID, domain.RunStateQueued, domain.RunStateRunning,
					map[string]any{"started_at": time.Now().UTC()}))
				require.NoError(t, q.UpdateRunStatus(ctx, first.ID, domain.RunStateRunning, state, nil))
			} else {
				require.NoError(t, q.UpdateRunStatus(ctx, first.ID, domain.RunStateQueued, state,
					map[string]any{"finished_at": time.Now().UTC()}))
			}

			err := q.CreateRun(ctx, testutil.BuildRun(job, &testutil.RunOpts{IdempotencyKey: testutil.Ptr("k")}))

			require.ErrorIs(t, err, domain.ErrIdempotencyConflict)
		})
	}
}
