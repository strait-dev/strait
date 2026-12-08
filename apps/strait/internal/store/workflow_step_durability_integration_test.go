//go:build integration

package store_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func depsCompleted(t *testing.T, ctx context.Context, q *store.Queries, id string) int {
	t.Helper()
	sr, err := q.GetWorkflowStepRun(ctx, id)
	require.NoError(t, err)
	require.NotNil(t, sr)
	return sr.DepsCompleted
}

// mustAddDependent adds a step run that waits for required dependencies.
func mustAddDependent(t *testing.T, ctx context.Context, parent *domain.WorkflowStepRun, ref string, required int) string {
	t.Helper()
	id := testutil.ID(ref + "-" + parent.ID)
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO workflow_step_runs (id, workflow_run_id, workflow_step_id, step_ref, status, deps_completed, deps_required, created_at)
		VALUES ($1, $2, $3, $4, 'waiting', 0, $5, NOW() - interval '5 minutes')`,
		id, parent.WorkflowRunID, parent.WorkflowStepID, ref, required)
	require.NoError(t, err)
	return id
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

	t.Run("DUR-005 a step is ended and counted for its dependents in one write, once", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-complete"), domain.StepRunning)
		join := mustAddDependent(t, ctx, stepRun, "join", 2)
		finishedAt := time.Now()
		end := []store.StepResolution{{
			WorkflowRunID: wfRun.ID, StepRunID: stepRun.ID, StepRef: stepRun.StepRef,
			From: domain.StepRunning, Status: domain.StepCompleted, FinishedAt: &finishedAt,
			Dependents: []string{"join"},
		}}

		advances, err := q.ResolveStepRuns(ctx, end)
		require.NoError(t, err)

		assert.Equal(t, []string{stepRun.ID}, advances[wfRun.ID].Resolved)
		assert.Equal(t, domain.StepCompleted, stepRunStatus(t, ctx, q, stepRun.ID))
		assert.Equal(t, 1, depsCompleted(t, ctx, q, join))

		end[0].From = domain.StepCompleted
		advances, err = q.ResolveStepRuns(ctx, end)
		require.NoError(t, err)
		assert.Empty(t, advances[wfRun.ID].Resolved, "the step was counted before")
		assert.Equal(t, 1, depsCompleted(t, ctx, q, join))
	})

	t.Run("DUR-005 a step that no longer holds the expected status counts for nothing", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-conflict"), domain.StepPending)
		join := mustAddDependent(t, ctx, stepRun, "join", 1)

		advances, err := q.ResolveStepRuns(ctx, []store.StepResolution{{
			WorkflowRunID: wfRun.ID, StepRunID: stepRun.ID, StepRef: stepRun.StepRef,
			From: domain.StepRunning, Status: domain.StepCompleted, Dependents: []string{"join"},
		}})
		require.NoError(t, err)

		assert.Empty(t, advances[wfRun.ID].Resolved)
		assert.Equal(t, domain.StepPending, stepRunStatus(t, ctx, q, stepRun.ID))
		assert.Zero(t, depsCompleted(t, ctx, q, join))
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

	scheduled := func(t *testing.T) []string {
		t.Helper()
		_, err := q.ScheduleStepRepairs(ctx, 30*time.Second, 10)
		require.NoError(t, err)
		rows, err := testDB.Pool.Query(ctx,
			`DELETE FROM timers WHERE kind = 'step_advance' RETURNING subject_id`)
		require.NoError(t, err)
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		return ids
	}

	t.Run("DUR-005 an ended step that was never counted is scheduled for repair", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, done := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-uncounted"), domain.StepCompleted)
		_, err := testDB.Pool.Exec(ctx,
			`UPDATE workflow_step_runs SET finished_at = NOW() - interval '5 minutes' WHERE id = $1`, done.ID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE workflow_runs SET status = 'running' WHERE id = $1`, wfRun.ID)
		require.NoError(t, err)

		assert.Equal(t, []string{done.ID}, scheduled(t))

		_, err = q.ResolveStepRuns(ctx, []store.StepResolution{{
			WorkflowRunID: wfRun.ID, StepRunID: done.ID, StepRef: done.StepRef,
			From: domain.StepCompleted, Status: domain.StepCompleted,
		}})
		require.NoError(t, err)

		assert.Empty(t, scheduled(t), "the step is counted now")
	})

	t.Run("DUR-005 a ready step of an idle run that never started is scheduled for repair", func(t *testing.T) {
		mustClean(t, ctx)
		_, wfRun, busy := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-unstarted"), domain.StepRunning)
		ready := mustAddDependent(t, ctx, busy, "ready", 0)
		_, err := testDB.Pool.Exec(ctx, `UPDATE workflow_runs SET status = 'running' WHERE id = $1`, wfRun.ID)
		require.NoError(t, err)

		assert.Empty(t, scheduled(t), "the running step will advance the run")

		_, err = testDB.Pool.Exec(ctx, `
			UPDATE workflow_step_runs SET status = 'completed', advanced = true, finished_at = NOW() - interval '5 minutes'
			WHERE id = $1`, busy.ID)
		require.NoError(t, err)

		_, err = testDB.Pool.Exec(ctx,
			`UPDATE workflow_step_runs SET created_at = NOW() - interval '5 minutes' WHERE id = $1`, ready)
		require.NoError(t, err)
		assert.Equal(t, []string{ready}, scheduled(t))
	})

	t.Run("DUR-005 a running step whose job run is final is found", func(t *testing.T) {
		mustClean(t, ctx)
		_, _, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-durable-orphan"), domain.StepRunning)
		job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(testutil.ID("project-durable-orphan"))})
		run := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: new(domain.RunStateRunning)})
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET workflow_step_run_id = $1 WHERE id = $2`, stepRun.ID, run.ID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE workflow_step_runs SET job_run_id = $1 WHERE id = $2`, run.ID, stepRun.ID)
		require.NoError(t, err)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted,
			map[string]any{"finished_at": time.Now().Add(-5 * time.Minute)}))

		// The statement that ended the run gave the step its timer, which owns the step.
		owned, err := q.ListOrphanedStepRuns(ctx)
		require.NoError(t, err)
		assert.Empty(t, owned, "a step with a step_advance timer is left to the timer")

		// A step whose run ended outside that statement has no timer.
		_, err = testDB.Pool.Exec(ctx, `DELETE FROM timers WHERE kind = 'step_advance' AND subject_id = $1`, stepRun.ID)
		require.NoError(t, err)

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
		// The second step run carries a malformed step id, so its insert fails after
		// the run and the first step run were already written in the transaction.
		bad := testutil.BuildWorkflowStepRun(run.ID, "not-a-uuid", &testutil.WorkflowStepRunOpts{StepRef: new("second")})

		err := q.CreateWorkflowRunBootstrap(ctx, run, []domain.WorkflowStepRun{*good, *bad}, time.Now(), 0)

		require.Error(t, err)
		assert.Contains(t, err.Error(), "create workflow step run bootstrap second", "the error is wrapped and names the step")
		var runs, stepRuns int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM workflow_runs WHERE id = $1`, run.ID).Scan(&runs))
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM workflow_step_runs WHERE workflow_run_id = $1`, run.ID).Scan(&stepRuns))
		assert.Zero(t, runs, "no partial run")
		assert.Zero(t, stepRuns, "no partial step runs")
	})

	t.Run("PIPE-089 only one of two callers starts a step", func(t *testing.T) {
		mustClean(t, ctx)
		_, _, stepRun := mustCreateWorkflowStepFixture(t, ctx, q, testutil.ID("project-start-once"), domain.StepWaiting)

		results := make(chan error, 8)
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				results <- q.StartStepRuns(ctx, []string{stepRun.ID},
					[]string{testutil.ID(fmt.Sprintf("job-run-%d", i))}, time.Now())
			})
		}
		wg.Wait()
		close(results)
		winners := 0
		for err := range results {
			if err == nil {
				winners++
				continue
			}
			require.ErrorIs(t, err, store.ErrStepRunStarted)
		}
		assert.Equal(t, 1, winners)
		assert.Equal(t, domain.StepRunning, stepRunStatus(t, ctx, q, stepRun.ID))
	})
}
