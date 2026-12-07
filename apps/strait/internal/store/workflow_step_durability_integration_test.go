//go:build integration

package store_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func progressionEventCount(t *testing.T, ctx context.Context, stepRunID string) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM workflow_progression_events WHERE step_run_id = $1`, stepRunID).Scan(&n))
	return n
}

func stepRunStatus(t *testing.T, ctx context.Context, q *store.Queries, id string) domain.StepRunStatus {
	t.Helper()
	sr, err := q.GetWorkflowStepRun(ctx, id)
	require.NoError(t, err)
	require.NotNil(t, sr)
	return sr.Status
}

func TestWorkflowStepDurability(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("DUR-005 a completed step and its progression event are one write", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-complete"), domain.StepRunning)

		require.NoError(t, q.CompleteStepRunWithProgression(ctx, stepRun.ID,
			domain.StepRunning, domain.StepCompleted,
			map[string]any{"finished_at": time.Now()}, wfRun.ID, stepRun.StepRef))

		assert.Equal(t, domain.StepCompleted, stepRunStatus(t, ctx, q, stepRun.ID))
		assert.Equal(t, 1, progressionEventCount(t, ctx, stepRun.ID))
	})

	t.Run("DUR-005 a step that cannot complete leaves no progression event", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-conflict"), domain.StepPending)

		// The step is pending, not running: the guarded update conflicts and the
		// event must roll back with it.
		err := q.CompleteStepRunWithProgression(ctx, stepRun.ID,
			domain.StepRunning, domain.StepCompleted,
			map[string]any{"finished_at": time.Now()}, wfRun.ID, stepRun.StepRef)
		require.Error(t, err)

		assert.Equal(t, domain.StepPending, stepRunStatus(t, ctx, q, stepRun.ID))
		assert.Zero(t, progressionEventCount(t, ctx, stepRun.ID))
	})

	t.Run("DUR-031 an approval step waits only with its approval row", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-approval"), domain.StepPending)
		now := time.Now().UTC()
		approval := &domain.WorkflowStepApproval{
			ID:                "approval:" + stepRun.ID,
			WorkflowRunID:     wfRun.ID,
			WorkflowStepRunID: stepRun.ID,
			Approvers:         []string{"user-a"},
			Status:            domain.ApprovalStatusPending,
			RequestedAt:       now,
		}

		require.NoError(t, q.MarkApprovalStepWaiting(ctx, stepRun.ID, now, approval))

		assert.Equal(t, domain.StepWaiting, stepRunStatus(t, ctx, q, stepRun.ID))
		got, err := q.GetWorkflowStepApprovalByStepRunID(ctx, stepRun.ID)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, domain.ApprovalStatusPending, got.Status)
	})

	t.Run("DUR-031 a failed approval write leaves the step unstarted", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-approval-rollback"), domain.StepPending)
		now := time.Now().UTC()
		approval := &domain.WorkflowStepApproval{
			ID:                "approval:" + stepRun.ID,
			WorkflowRunID:     wfRun.ID,
			WorkflowStepRunID: stepRun.ID,
			Approvers:         []string{"user-a"},
			Status:            domain.ApprovalStatusPending,
			RequestedAt:       now,
		}
		// An approval with the same ID already exists for another step run, so
		// the insert inside the write fails.
		_, _, anotherStep := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-approval-other"), domain.StepWaiting)
		other := *approval
		other.WorkflowRunID = anotherStep.WorkflowRunID
		other.WorkflowStepRunID = anotherStep.ID
		require.NoError(t, q.CreateWorkflowStepApproval(ctx, &other))

		err := q.MarkApprovalStepWaiting(ctx, stepRun.ID, now, approval)
		require.Error(t, err)

		assert.Equal(t, domain.StepPending, stepRunStatus(t, ctx, q, stepRun.ID),
			"the status change rolls back with the failed approval row")
	})

	t.Run("DUR-031 a step waiting with no wait row is found and reopened", func(t *testing.T) {
		mustClean(t, ctx)
		_, _, lost := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-lost-wait"), domain.StepWaiting)
		_, err := testDB.Pool.Exec(ctx,
			`UPDATE workflow_step_runs SET started_at = NOW() - interval '5 minutes' WHERE id = $1`, lost.ID)
		require.NoError(t, err)
		_, _, kept := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-kept-wait"), domain.StepWaiting)
		_, err = testDB.Pool.Exec(ctx,
			`UPDATE workflow_step_runs SET started_at = NOW() - interval '5 minutes' WHERE id = $1`, kept.ID)
		require.NoError(t, err)
		require.NoError(t, q.CreateWorkflowStepApproval(ctx, &domain.WorkflowStepApproval{
			ID:                "approval:" + kept.ID,
			WorkflowRunID:     kept.WorkflowRunID,
			WorkflowStepRunID: kept.ID,
			Approvers:         []string{},
			Status:            domain.ApprovalStatusPending,
			RequestedAt:       time.Now().UTC(),
		}))

		_, err = testDB.Pool.Exec(ctx, `UPDATE workflow_runs SET status = 'running'`)
		require.NoError(t, err)

		found, err := q.ListWaitingStepRunsWithoutWait(ctx, 30*time.Second, 10)
		require.NoError(t, err)
		require.Len(t, found, 1)
		assert.Equal(t, lost.ID, found[0].StepRunID)

		reopened, err := q.ReopenWaitingStepRun(ctx, lost.ID)
		require.NoError(t, err)
		assert.True(t, reopened)
		assert.Equal(t, domain.StepPending, stepRunStatus(t, ctx, q, lost.ID))

		reopened, err = q.ReopenWaitingStepRun(ctx, kept.ID)
		require.NoError(t, err)
		assert.False(t, reopened, "a step with its approval row is never reopened")
		assert.Equal(t, domain.StepWaiting, stepRunStatus(t, ctx, q, kept.ID))
	})

	t.Run("DUR-005 a completed step with no progression event is found once", func(t *testing.T) {
		mustClean(t, ctx)
		wf, wfRun, done := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-missing-event"), domain.StepCompleted)
		_ = wf
		_, err := testDB.Pool.Exec(ctx,
			`UPDATE workflow_step_runs SET finished_at = NOW() - interval '5 minutes' WHERE id = $1`, done.ID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE workflow_runs SET status = 'running' WHERE id = $1`, wfRun.ID)
		require.NoError(t, err)
		// A dependent that never started.
		dependentStep := done.WorkflowStepID
		_, err = testDB.Pool.Exec(ctx, `
			INSERT INTO workflow_step_runs (id, workflow_run_id, workflow_step_id, step_ref, status, deps_completed, deps_required)
			VALUES ($1, $2, $3, 'dependent', 'pending', 0, 1)`, testutil.ID("dependent-"+done.ID), wfRun.ID, dependentStep)
		require.NoError(t, err)

		missing, err := q.ListStepRunsMissingProgression(ctx, 30*time.Second, 10)
		require.NoError(t, err)
		require.Len(t, missing, 1)
		assert.Equal(t, done.ID, missing[0].StepRunID)

		require.NoError(t, q.CreateWorkflowProgressionEvent(ctx, wfRun.ID, done.ID, done.StepRef, string(domain.StepCompleted)))

		missing, err = q.ListStepRunsMissingProgression(ctx, 30*time.Second, 10)
		require.NoError(t, err)
		assert.Empty(t, missing, "the step has its event now")
	})

	t.Run("DUR-005 a running step whose job run is final is found", func(t *testing.T) {
		mustClean(t, ctx)
		_, _, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-orphan"), domain.StepRunning)
		job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(testutil.ID("project-durable-orphan"))})
		run := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: new(domain.RunStateRunning)})
		_, err := testDB.Pool.Exec(ctx, `UPDATE job_runs SET workflow_step_run_id = $1 WHERE id = $2`, stepRun.ID, run.ID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE workflow_step_runs SET job_run_id = $1 WHERE id = $2`, run.ID, stepRun.ID)
		require.NoError(t, err)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now().Add(-5 * time.Minute)}))

		orphans, err := q.ListOrphanedStepRuns(ctx)
		require.NoError(t, err)
		require.Len(t, orphans, 1)
		assert.Equal(t, stepRun.ID, orphans[0].StepRunID)
		assert.Equal(t, run.ID, orphans[0].JobRunID)
	})

	t.Run("PIPE-060 a bootstrap that fails part way leaves no run and no step runs", func(t *testing.T) {
		mustClean(t, ctx)
		wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: new(testutil.ID("project-bootstrap-rollback"))})
		job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(testutil.ID("project-bootstrap-rollback"))})
		step := testutil.MustCreateWorkflowStep(t, ctx, q, wf.ID, &testutil.WorkflowStepOpts{JobID: new(job.ID), StepRef: new("first")})
		run := testutil.BuildWorkflowRun(wf.ID, &testutil.WorkflowRunOpts{ProjectID: new(testutil.ID("project-bootstrap-rollback"))})
		good := testutil.BuildWorkflowStepRun(run.ID, step.ID, &testutil.WorkflowStepRunOpts{StepRef: new("first")})
		// The second step run points at a step that does not exist, so its insert fails
		// after the run and the first step run were already written in the transaction.
		bad := testutil.BuildWorkflowStepRun(run.ID, testutil.ID("no-such-step"), &testutil.WorkflowStepRunOpts{StepRef: new("second")})

		err := q.CreateWorkflowRunBootstrap(ctx, run, []domain.WorkflowStepRun{*good, *bad}, time.Now(), 0)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "create workflow step run bootstrap second", "the error is wrapped and names the step")
		var runs, stepRuns int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM workflow_runs WHERE id = $1`, run.ID).Scan(&runs))
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM workflow_step_runs WHERE workflow_run_id = $1`, run.ID).Scan(&stepRuns))
		assert.Zero(t, runs, "no partial run")
		assert.Zero(t, stepRuns, "no partial step runs")
	})

	t.Run("PIPE-089 only one of two callers wins the right to start a step", func(t *testing.T) {
		mustClean(t, ctx)
		_, _, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-start-claim"), domain.StepWaiting)

		results := make(chan bool, 8)
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				won, err := q.ClaimStepRunStart(ctx, stepRun.ID, 30*time.Second)
				assert.NoError(t, err)
				results <- won
			}()
		}
		wg.Wait()
		close(results)
		winners := 0
		for won := range results {
			if won {
				winners++
			}
		}
		assert.Equal(t, 1, winners)

		require.NoError(t, q.ReleaseStepRunStartClaim(ctx, stepRun.ID))
		won, err := q.ClaimStepRunStart(ctx, stepRun.ID, 30*time.Second)
		require.NoError(t, err)
		assert.True(t, won, "a released claim can be taken again")

		_, err = testDB.Pool.Exec(ctx, `UPDATE workflow_step_runs SET started_at = NOW() - interval '1 minute' WHERE id = $1`, stepRun.ID)
		require.NoError(t, err)
		won, err = q.ClaimStepRunStart(ctx, stepRun.ID, 30*time.Second)
		require.NoError(t, err)
		assert.True(t, won, "a claim older than the lease is taken over")

		_, err = testDB.Pool.Exec(ctx, `UPDATE workflow_step_runs SET status = 'running', started_at = NOW() - interval '1 minute' WHERE id = $1`, stepRun.ID)
		require.NoError(t, err)
		won, err = q.ClaimStepRunStart(ctx, stepRun.ID, 30*time.Second)
		require.NoError(t, err)
		assert.False(t, won, "a running step is never claimed")
		notStarted, err := q.StepRunNotStarted(ctx, stepRun.ID)
		require.NoError(t, err)
		assert.False(t, notStarted, "a running step is started")
	})
}
