//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// chainJob creates a job that chains to another on the outcomes given.
func chainJob(t *testing.T, ctx context.Context, q *store.Queries, projectID, onComplete, onFailure string) *domain.Job {
	t.Helper()
	job := baseJob(newID(), projectID)
	job.OnCompleteTriggerJob = onComplete
	job.OnFailureTriggerJob = onFailure
	require.NoError(t, q.CreateJob(ctx, job))
	return job
}

func runningRunOf(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job) *domain.JobRun {
	t.Helper()
	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	require.NoError(t, q.CreateRun(ctx, run))
	return run
}

func pendingChains(t *testing.T, ctx context.Context, runID string) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM run_chains WHERE run_id = $1`, runID).Scan(&n))
	return n
}

func finishAt(state domain.RunStateName) map[string]any {
	fields := map[string]any{"finished_at": time.Now()}
	switch state {
	case domain.RunStateCompleted:
	case domain.RunStateCanceled:
		fields["error"] = "canceled"
	case domain.RunStateTimedOut:
		fields["error"] = "boom"
	default:
		fields["error"] = "boom"
		fields["failure_reason"] = domain.FailureReasonJobError
	}
	return fields
}

// TestRunChainsRecordedWithTheMove holds the promise of RUNS-236: the move that ends a run records
// what the run chains to in the same statement, so a crash after the commit cannot lose it.
func TestRunChainsRecordedWithTheMove(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-236 a run that ends in success records its chain", func(t *testing.T) {
		mustClean(t, ctx)
		job := chainJob(t, ctx, q, testutil.ID("project-chain-ok"), "next-job", "")
		run := runningRunOf(t, ctx, q, job)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, finishAt(domain.RunStateCompleted)))
		assert.Equal(t, 1, pendingChains(t, ctx, run.ID))
	})

	t.Run("RUNS-236 a run that ends in failure records the chain of a failure", func(t *testing.T) {
		for _, to := range []domain.RunStateName{domain.RunStateFailed, domain.RunStateTimedOut, domain.RunStateDeadLetter} {
			mustClean(t, ctx)
			job := chainJob(t, ctx, q, testutil.ID("project-chain-fail"), "", "alert-job")
			run := runningRunOf(t, ctx, q, job)
			require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, to, finishAt(to)), to)
			assert.Equal(t, 1, pendingChains(t, ctx, run.ID), to)
		}
	})

	t.Run("RUNS-236 a run records nothing for an outcome its job does not chain on", func(t *testing.T) {
		mustClean(t, ctx)
		job := chainJob(t, ctx, q, testutil.ID("project-chain-other"), "next-job", "")
		failed := runningRunOf(t, ctx, q, job)
		require.NoError(t, q.UpdateRunStatus(ctx, failed.ID, domain.RunStateRunning, domain.RunStateFailed, finishAt(domain.RunStateFailed)))
		assert.Zero(t, pendingChains(t, ctx, failed.ID), "a failure of a job that chains on success only")

		onlyFailure := chainJob(t, ctx, q, testutil.ID("project-chain-other"), "", "alert-job")
		completed := runningRunOf(t, ctx, q, onlyFailure)
		require.NoError(t, q.UpdateRunStatus(ctx, completed.ID, domain.RunStateRunning, domain.RunStateCompleted, finishAt(domain.RunStateCompleted)))
		assert.Zero(t, pendingChains(t, ctx, completed.ID), "a success of a job that chains on failure only")
	})

	t.Run("RUNS-236 a run records nothing for a job that chains to nothing, or for a canceled run", func(t *testing.T) {
		mustClean(t, ctx)
		plain := chainJob(t, ctx, q, testutil.ID("project-chain-none"), "", "")
		run := runningRunOf(t, ctx, q, plain)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, finishAt(domain.RunStateCompleted)))
		assert.Zero(t, pendingChains(t, ctx, run.ID))

		chained := chainJob(t, ctx, q, testutil.ID("project-chain-none"), "next-job", "alert-job")
		canceled := runningRunOf(t, ctx, q, chained)
		require.NoError(t, q.UpdateRunStatus(ctx, canceled.ID, domain.RunStateRunning, domain.RunStateCanceled, finishAt(domain.RunStateCanceled)))
		assert.Zero(t, pendingChains(t, ctx, canceled.ID))
	})

	t.Run("RUNS-236 the record rolls back with the move", func(t *testing.T) {
		mustClean(t, ctx)
		job := chainJob(t, ctx, q, testutil.ID("project-chain-rollback"), "next-job", "")
		run := runningRunOf(t, ctx, q, job)
		abort := errors.New("abort after the move")
		err := q.RunInTx(ctx, func(ctx context.Context, tq *store.Queries) error {
			if err := tq.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, finishAt(domain.RunStateCompleted)); err != nil {
				return err
			}
			return abort
		})
		require.ErrorIs(t, err, abort)
		assert.Zero(t, pendingChains(t, ctx, run.ID))
	})

	t.Run("RUNS-236 a retry records nothing and the end of the last attempt records one", func(t *testing.T) {
		mustClean(t, ctx)
		job := chainJob(t, ctx, q, testutil.ID("project-chain-retry"), "", "alert-job")
		run := runningRunOf(t, ctx, q, job)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{"attempt": 2}))
		assert.Zero(t, pendingChains(t, ctx, run.ID), "a run that goes back to the queue has not ended")
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateFailed, finishAt(domain.RunStateFailed)))
		assert.Equal(t, 1, pendingChains(t, ctx, run.ID))
	})
}

// TestRunChainLedger holds how the relay takes a record, retries it and gives it up.
func TestRunChainLedger(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	system := store.NewSystemScope("chain-relay-test")

	endedRun := func(t *testing.T, project string) *domain.JobRun {
		t.Helper()
		mustClean(t, ctx)
		job := chainJob(t, ctx, q, testutil.ID(project), "next-job", "")
		run := runningRunOf(t, ctx, q, job)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, finishAt(domain.RunStateCompleted)))
		return run
	}
	makeDue := func(t *testing.T, runID string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `UPDATE run_chains SET next_attempt_at = now() - interval '1 second' WHERE run_id = $1`, runID)
		require.NoError(t, err)
	}

	t.Run("RUNS-236 a record is left to the process that ended the run for a grace period", func(t *testing.T) {
		run := endedRun(t, "project-ledger-grace")
		claimed, err := q.ClaimRunChains(ctx, system, 10, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, claimed, "a record younger than the grace is not due")
		assert.Equal(t, 1, pendingChains(t, ctx, run.ID))
	})

	t.Run("RUNS-236 a due record is claimed once while its lease lasts", func(t *testing.T) {
		run := endedRun(t, "project-ledger-claim")
		makeDue(t, run.ID)

		claimed, err := q.ClaimRunChains(ctx, system, 10, time.Minute)
		require.NoError(t, err)
		require.Len(t, claimed, 1)
		assert.Equal(t, run.ID, claimed[0].RunID)
		assert.Equal(t, run.ProjectID, claimed[0].ProjectID)
		assert.Equal(t, 1, claimed[0].Attempts)

		again, err := q.ClaimRunChains(ctx, system, 10, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, again, "the lease holds the record against a second claim")

		_, err = testDB.Pool.Exec(ctx, `UPDATE run_chains SET claimed_until = now() - interval '1 second' WHERE run_id = $1`, run.ID)
		require.NoError(t, err)
		expired, err := q.ClaimRunChains(ctx, system, 10, time.Minute)
		require.NoError(t, err)
		require.Len(t, expired, 1, "a lapsed lease returns the record to the next pass")
		assert.Equal(t, 2, expired[0].Attempts)
	})

	t.Run("RUNS-236 a claim takes at most its limit, oldest due first", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-ledger-limit")
		ids := make([]string, 0, 3)
		for range 3 {
			job := chainJob(t, ctx, q, project, "next-job", "")
			run := runningRunOf(t, ctx, q, job)
			require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, finishAt(domain.RunStateCompleted)))
			ids = append(ids, run.ID)
		}
		for i, id := range ids {
			_, err := testDB.Pool.Exec(ctx, `UPDATE run_chains SET next_attempt_at = now() - make_interval(secs => $2) WHERE run_id = $1`, id, 30-i)
			require.NoError(t, err)
		}
		claimed, err := q.ClaimRunChains(ctx, system, 2, time.Minute)
		require.NoError(t, err)
		require.Len(t, claimed, 2)
		assert.Equal(t, ids[0], claimed[0].RunID)
		assert.Equal(t, ids[1], claimed[1].RunID)
	})

	t.Run("RUNS-236 finishing a record deletes it", func(t *testing.T) {
		run := endedRun(t, "project-ledger-finish")
		scope, err := store.NewProjectScope(run.ProjectID)
		require.NoError(t, err)
		require.NoError(t, q.FinishRunChain(ctx, scope, run.ID))
		assert.Zero(t, pendingChains(t, ctx, run.ID))
		require.NoError(t, q.FinishRunChain(ctx, scope, run.ID), "finishing a record that is gone is not an error")
	})

	t.Run("RUNS-236 finishing a record is held to its project", func(t *testing.T) {
		run := endedRun(t, "project-ledger-foreign")
		foreign, err := store.NewProjectScope(testutil.ID("project-ledger-other"))
		require.NoError(t, err)
		require.NoError(t, q.FinishRunChain(ctx, foreign, run.ID))
		assert.Equal(t, 1, pendingChains(t, ctx, run.ID), "another project cannot delete the record")
	})

	t.Run("RUNS-236 a failed attempt backs the record off and a hopeless one is given up", func(t *testing.T) {
		run := endedRun(t, "project-ledger-retry")
		makeDue(t, run.ID)
		claimed, err := q.ClaimRunChains(ctx, system, 10, time.Minute)
		require.NoError(t, err)
		require.Len(t, claimed, 1)

		gaveUp, err := q.RetryRunChain(ctx, system, run.ID, time.Hour, "queue is full", 3)
		require.NoError(t, err)
		assert.False(t, gaveUp)
		var due bool
		var lastError string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT next_attempt_at > now() + interval '59 minutes', last_error FROM run_chains WHERE run_id = $1`, run.ID).Scan(&due, &lastError))
		assert.True(t, due)
		assert.Equal(t, "queue is full", lastError)
		_, err = testDB.Pool.Exec(ctx, `UPDATE run_chains SET attempts = 3 WHERE run_id = $1`, run.ID)
		require.NoError(t, err)

		gaveUp, err = q.RetryRunChain(ctx, system, run.ID, time.Hour, "queue is full", 3)
		require.NoError(t, err)
		assert.True(t, gaveUp, "the third attempt is the last")
		makeDue(t, run.ID)
		after, err := q.ClaimRunChains(ctx, system, 10, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, after, "a record given up on is not claimed again")
		stats, err := q.RunChainStats(ctx, system)
		require.NoError(t, err)
		assert.Equal(t, 1, stats.Failed)
		assert.Zero(t, stats.Pending)
	})

	t.Run("RUNS-236 retention deletes the record with its run", func(t *testing.T) {
		run := endedRun(t, "project-ledger-retention")
		_, err := testDB.Pool.Exec(ctx, `DELETE FROM runs WHERE id = $1`, run.ID)
		require.NoError(t, err)
		makeDue(t, run.ID)
		claimed, err := q.ClaimRunChains(ctx, system, 10, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, claimed, "a record whose run is gone is dropped by the claim")
		assert.Zero(t, pendingChains(t, ctx, run.ID))
	})
}
