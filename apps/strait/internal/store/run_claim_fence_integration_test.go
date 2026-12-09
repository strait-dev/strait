//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sdkWrites are the writes a run token reaches, each as the holder of attempt 1.
func sdkWrites(q *store.Queries, run *domain.JobRun) map[string]func(context.Context) error {
	return map[string]func(context.Context) error{
		"ensure active": func(ctx context.Context) error {
			return q.EnsureRunActiveForAttempt(ctx, scopedProject(run.ProjectID), run.ID, 1)
		},
		"hold the claim": func(ctx context.Context) error { return q.HoldRunClaim(ctx, run.ID, 1) },
		"event": func(ctx context.Context) error {
			return q.InsertEventForActiveRun(ctx, scopedProject(run.ProjectID), &domain.RunEvent{RunID: run.ID, Type: domain.EventLog, Level: "info", Message: "m"}, 1)
		},
		"annotate": func(ctx context.Context) error {
			return q.UpdateRunMetadataForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, map[string]string{"k": "v"}, 1)
		},
		"checkpoint": func(ctx context.Context) error {
			return q.CreateRunCheckpointForActiveRun(ctx, scopedProject(run.ProjectID), &domain.RunCheckpoint{RunID: run.ID, State: json.RawMessage(`{}`)}, 1)
		},
		"output": func(ctx context.Context) error {
			return q.UpsertRunOutputForActiveRun(ctx, scopedProject(run.ProjectID), &domain.RunOutput{RunID: run.ID, OutputKey: "k", Value: json.RawMessage(`1`)}, 1)
		},
		"set state": func(ctx context.Context) error {
			return q.UpsertRunStateForActiveRun(ctx, scopedProject(run.ProjectID), &domain.RunState{RunID: run.ID, StateKey: "k", Value: json.RawMessage(`1`)}, 1)
		},
		"read state": func(ctx context.Context) error {
			_, err := q.GetRunStateForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, "absent", 1)
			return err
		},
		"list state": func(ctx context.Context) error {
			_, err := q.ListRunStateForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, 1)
			return err
		},
		"delete state": func(ctx context.Context) error {
			return q.DeleteRunStateForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, "k", 1)
		},
		"set memory": func(ctx context.Context) error {
			return q.UpsertJobMemoryWithQuotaForActiveRun(ctx, scopedProject(run.ProjectID), run.ID,
				&domain.JobMemory{JobID: run.JobID, ProjectID: run.ProjectID, MemoryKey: "k", Value: json.RawMessage(`1`)}, 1024, 4096, 1)
		},
		"list memory": func(ctx context.Context) error {
			_, err := q.ListJobMemoryForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, run.JobID, 1)
			return err
		},
		"delete memory": func(ctx context.Context) error {
			return q.DeleteJobMemoryForActiveRun(ctx, scopedProject(run.ProjectID), run.ID, run.JobID, "k", 1)
		},
		"resources": func(ctx context.Context) error {
			return q.CreateRunResourceSnapshotForActiveRun(ctx, scopedProject(run.ProjectID), &domain.RunResourceSnapshot{RunID: run.ID}, 1)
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
			require.NoError(t, write(held), name)
		}
		assert.NoError(t, q.UpdateHeartbeatForActiveRun(held, scopedProject(run.ProjectID), run.ID, 1))
		assert.NoError(t, complete(held, run.ID, domain.RunStateRunning))
	})

	t.Run("ACC-089 after a reclaim on the same attempt the old claim writes nothing", func(t *testing.T) {
		run, stale := claimedRun(t)
		fresh := reclaim(t, run.ID)

		for name, write := range sdkWrites(q, run) {
			require.ErrorIs(t, write(stale), store.ErrRunConflict, name)
		}
		require.ErrorIs(t, complete(stale, run.ID, domain.RunStateRunning), store.ErrRunConflict)
		require.ErrorIs(t, q.UpdateRunStatusForActiveRun(stale, run.ID, domain.RunStateRunning, domain.RunStateFailed,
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
			require.NoError(t, write(held), name)
		}
		require.Error(t, complete(held, run.ID, domain.RunStateRunning))

		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateWaiting, domain.RunStateQueued, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		for name, write := range sdkWrites(q, run) {
			assert.ErrorIs(t, write(held), store.ErrRunConflict, "after the wake: "+name)
		}
	})

	t.Run("ACC-089 a paused and resumed run refuses the claim it was paused under", func(t *testing.T) {
		run, held := claimedRun(t)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStatePaused, nil))
		require.ErrorIs(t, complete(held, run.ID, domain.RunStateRunning), store.ErrRunConflict)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStatePaused, domain.RunStateQueued, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		require.ErrorIs(t, complete(held, run.ID, domain.RunStateRunning), store.ErrRunConflict)
		assert.ErrorIs(t, q.EnsureRunActiveForAttempt(held, scopedProject(run.ProjectID), run.ID, 1), store.ErrRunConflict)
	})
}

// beforeHeartbeat runs a step between a heartbeat's checks and its write.
type beforeHeartbeat struct {
	store.DBTX
	step func()
}

func (b beforeHeartbeat) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.Contains(sql, "UPDATE run_attempts") {
		b.step()
	}
	return b.DBTX.Exec(ctx, sql, args...)
}

// SendBatch carries a bound write, which names its project in the batch that holds it.
func (b beforeHeartbeat) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	for _, query := range batch.QueuedQueries {
		if strings.Contains(query.SQL, "UPDATE run_attempts") {
			b.step()
			break
		}
	}
	return b.DBTX.(interface {
		SendBatch(context.Context, *pgx.Batch) pgx.BatchResults
	}).SendBatch(ctx, batch)
}

func TestSDKHeartbeatIsFencedByTheClaim(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	claim := func(t *testing.T, runID string) context.Context {
		t.Helper()
		require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning, nil))
		current, err := q.GetRunTokenState(ctx, runID)
		require.NoError(t, err)
		return store.WithRunClaim(ctx, runID, current.ClaimGeneration)
	}
	claimedRun := func(t *testing.T) (*domain.JobRun, context.Context) {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-heartbeat-fence"))
		run := baseRun(job, newID())
		require.NoError(t, q.CreateRun(ctx, run))
		return run, claim(t, run.ID)
	}
	reclaim := func(t *testing.T, runID string) {
		t.Helper()
		require.NoError(t, q.UpdateRunStatus(ctx, runID, domain.RunStateRunning, domain.RunStateQueued, nil))
		claim(t, runID)
	}
	lease := func(t *testing.T, runID string) (heartbeat time.Time, length time.Duration) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT heartbeat_at, lease_duration FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`,
			runID).Scan(&heartbeat, &length))
		return heartbeat, length
	}

	t.Run("ACC-089 a superseded claim is refused and leaves the new lease alone", func(t *testing.T) {
		run, stale := claimedRun(t)
		reclaim(t, run.ID)
		_, err := testDB.Pool.Exec(ctx, `UPDATE run_attempts SET heartbeat_at = now() - interval '1 minute',
			lease_duration = interval '2 minutes' WHERE run_id = $1 AND outcome IS NULL`, run.ID)
		require.NoError(t, err)
		beatBefore, lengthBefore := lease(t, run.ID)

		require.ErrorIs(t, q.UpdateHeartbeatForActiveRun(stale, scopedProject(run.ProjectID), run.ID, 1), store.ErrRunConflict)

		beatAfter, lengthAfter := lease(t, run.ID)
		assert.Equal(t, beatBefore, beatAfter)
		assert.Equal(t, lengthBefore, lengthAfter)
	})

	t.Run("ACC-089 a claim lost between the check and the write is refused", func(t *testing.T) {
		run, held := claimedRun(t)
		racing := store.New(beforeHeartbeat{DBTX: testDB.Pool, step: func() { reclaim(t, run.ID) }})

		require.ErrorIs(t, racing.UpdateHeartbeatForActiveRun(held, scopedProject(run.ProjectID), run.ID, 1), store.ErrRunConflict)
	})

	t.Run("ACC-089 a holder that put its run into waiting is not refused", func(t *testing.T) {
		run, held := claimedRun(t)
		require.NoError(t, q.UpdateRunStatus(held, run.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))

		require.NoError(t, q.UpdateHeartbeatForActiveRun(held, scopedProject(run.ProjectID), run.ID, 1))
	})
}
