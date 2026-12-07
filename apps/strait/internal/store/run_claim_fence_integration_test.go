//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sdkWrites are the writes a run token reaches, each as the holder of attempt 1.
func sdkWrites(q *store.Queries, run *domain.JobRun) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"ensure active":  func(ctx context.Context) error { return q.EnsureRunActiveForAttempt(ctx, run.ID, 1) },
		"hold the claim": func(ctx context.Context) error { return q.HoldRunClaim(ctx, run.ID, 1) },
		"event": func(ctx context.Context) error {
			return q.InsertEventForActiveRun(ctx, &domain.RunEvent{RunID: run.ID, Type: domain.EventLog, Level: "info", Message: "m"}, 1)
		},
		"annotate": func(ctx context.Context) error {
			return q.UpdateRunMetadataForActiveRun(ctx, run.ID, map[string]string{"k": "v"}, 1)
		},
		"checkpoint": func(ctx context.Context) error {
			return q.CreateRunCheckpointForActiveRun(ctx, &domain.RunCheckpoint{RunID: run.ID, State: json.RawMessage(`{}`)}, 1)
		},
		"output": func(ctx context.Context) error {
			return q.UpsertRunOutputForActiveRun(ctx, &domain.RunOutput{RunID: run.ID, OutputKey: "k", Value: json.RawMessage(`1`)}, 1)
		},
		"set state": func(ctx context.Context) error {
			return q.UpsertRunStateForActiveRun(ctx, &domain.RunState{RunID: run.ID, StateKey: "k", Value: json.RawMessage(`1`)}, 1)
		},
		"read state": func(ctx context.Context) error {
			_, err := q.GetRunStateForActiveRun(ctx, run.ID, "absent", 1)
			return err
		},
		"list state": func(ctx context.Context) error {
			_, err := q.ListRunStateForActiveRun(ctx, run.ID, 1)
			return err
		},
		"delete state": func(ctx context.Context) error { return q.DeleteRunStateForActiveRun(ctx, run.ID, "k", 1) },
		"set memory": func(ctx context.Context) error {
			return q.UpsertJobMemoryWithQuotaForActiveRun(ctx, run.ID,
				&domain.JobMemory{JobID: run.JobID, ProjectID: run.ProjectID, MemoryKey: "k", Value: json.RawMessage(`1`)}, 1024, 4096, 1)
		},
		"list memory": func(ctx context.Context) error {
			_, err := q.ListJobMemoryForActiveRun(ctx, run.ID, run.JobID, 1)
			return err
		},
		"delete memory": func(ctx context.Context) error { return q.DeleteJobMemoryForActiveRun(ctx, run.ID, run.JobID, "k", 1) },
		"resources": func(ctx context.Context) error {
			return q.CreateRunResourceSnapshotForActiveRun(ctx, &domain.RunResourceSnapshot{RunID: run.ID}, 1)
		},
		"iteration": func(ctx context.Context) error {
			return q.CreateRunIterationForActiveRun(ctx, &domain.RunIteration{RunID: run.ID, Iteration: 1}, 1)
		},
	}
}

func TestSDKWritesAreFencedByTheClaim(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	claimedRun := func(t *testing.T) (*domain.JobRun, context.Context) {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-claim-fence"))
		run := baseRun(job, newID())
		require.NoError(t, q.CreateRun(ctx, run))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		current, err := q.GetRunTokenState(ctx, run.ID)
		require.NoError(t, err)
		return run, store.WithRunClaim(ctx, run.ID, current.ClaimGeneration)
	}
	reclaim := func(t *testing.T, runID string) context.Context {
		t.Helper()
		require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateQueued, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning, nil))
		current, err := q.GetRunTokenState(ctx, runID)
		require.NoError(t, err)
		return store.WithRunClaim(ctx, runID, current.ClaimGeneration)
	}
	complete := func(ctx context.Context, runID string, from domain.RunStateName) error {
		return q.UpdateRunStatusForActiveRun(ctx, runID, from, domain.RunStateCompleted, nil, 1)
	}

	t.Run("ACC-089 a holder writes under its own claim", func(t *testing.T) {
		run, held := claimedRun(t)
		for name, write := range sdkWrites(q, run) {
			assert.NoError(t, write(held), name)
		}
		assert.NoError(t, q.UpdateHeartbeatForActiveRun(held, run.ID, 1))
		assert.NoError(t, complete(held, run.ID, domain.RunStateRunning))
	})

	t.Run("ACC-089 after a reclaim on the same attempt the old claim writes nothing", func(t *testing.T) {
		run, stale := claimedRun(t)
		fresh := reclaim(t, run.ID)

		for name, write := range sdkWrites(q, run) {
			assert.ErrorIs(t, write(stale), store.ErrRunConflict, name)
		}
		assert.ErrorIs(t, complete(stale, run.ID, domain.RunStateRunning), store.ErrRunConflict)
		assert.ErrorIs(t, q.UpdateRunStatusForActiveRun(stale, run.ID, domain.RunStateRunning, domain.RunStateFailed,
			map[string]any{"failure_reason": domain.FailureReasonJobError}, 1), store.ErrRunConflict)
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, got.Status)
		assert.NoError(t, complete(fresh, run.ID, domain.RunStateRunning), "the new holder is not affected")
	})

	t.Run("ACC-089 a holder that put its run into waiting still writes, but cannot finish it", func(t *testing.T) {
		run, held := claimedRun(t)
		require.NoError(t, q.UpdateRunStatus(held, run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))

		for name, write := range sdkWrites(q, run) {
			assert.NoError(t, write(held), name)
		}
		assert.Error(t, complete(held, run.ID, domain.RunStateRunning))

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		for name, write := range sdkWrites(q, run) {
			assert.ErrorIs(t, write(held), store.ErrRunConflict, "after the wake: "+name)
		}
	})

	t.Run("ACC-089 a paused and resumed run refuses the claim it was paused under", func(t *testing.T) {
		run, held := claimedRun(t)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStatePaused, nil))
		assert.ErrorIs(t, complete(held, run.ID, domain.RunStateRunning), store.ErrRunConflict)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStatePaused, domain.RunStateQueued, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		assert.ErrorIs(t, complete(held, run.ID, domain.RunStateRunning), store.ErrRunConflict)
		assert.ErrorIs(t, q.EnsureRunActiveForAttempt(held, run.ID, 1), store.ErrRunConflict)
	})
}
