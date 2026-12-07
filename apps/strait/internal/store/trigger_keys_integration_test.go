//go:build integration

package store_test

import (
	"context"
	"slices"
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

// A workflow run's key is claimed by the transaction that creates the run, so a
// start that does not finish leaves the key free.
func TestWorkflowRunBootstrapClaimsItsKey(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)

	type fixture struct {
		workflowID, projectID, stepID string
	}
	setup := func(t *testing.T) fixture {
		t.Helper()
		mustClean(t, ctx)
		projectID := testutil.ID("project-workflow-key-" + newID())
		wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &projectID})
		job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
		step := testutil.MustCreateWorkflowStep(t, ctx, q, wf.ID, &testutil.WorkflowStepOpts{
			JobID: &job.ID, StepRef: testutil.Ptr("only"),
		})
		return fixture{workflowID: wf.ID, projectID: projectID, stepID: step.ID}
	}
	// copies is how often the one step run is written: twice breaks its primary
	// key, which fails the start after the run and its key were written.
	start := func(f fixture, copies int) (*domain.WorkflowRun, error) {
		run := testutil.BuildWorkflowRun(f.workflowID, &testutil.WorkflowRunOpts{ProjectID: &f.projectID})
		run.IdempotencyKey = "chain:source"
		step := domain.WorkflowStepRun{
			ID: newID(), WorkflowRunID: run.ID, WorkflowStepID: f.stepID, StepRef: "only", Status: domain.StepPending,
		}
		return run, q.CreateWorkflowRunBootstrap(ctx, run, slices.Repeat([]domain.WorkflowStepRun{step}, copies), time.Now().UTC(), 1)
	}
	count := func(t *testing.T, f fixture) int {
		t.Helper()
		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM workflow_runs WHERE workflow_id = $1`, f.workflowID).Scan(&n))
		return n
	}

	t.Run("RUNS-266 a second start under the key creates nothing and names the first run", func(t *testing.T) {
		f := setup(t)
		first, err := start(f, 1)
		require.NoError(t, err)

		// The workflow is at its limit of one, and the key still answers first.
		_, err = start(f, 1)

		var held *store.TriggerKeyHeldError
		require.ErrorAs(t, err, &held)
		require.Equal(t, first.ID, held.RunID)
		require.Equal(t, 1, count(t, f))
	})

	t.Run("RUNS-266 a start that fails leaves the key free", func(t *testing.T) {
		f := setup(t)
		_, err := start(f, 2)
		require.Error(t, err)
		require.Zero(t, count(t, f))

		_, err = start(f, 1)

		require.NoError(t, err)
		require.Equal(t, 1, count(t, f))
	})
}
