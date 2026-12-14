//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestListRunningStepRunsByPipelineRun(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-running-step-runs"), domain.StepRunning)

	// Create a second step run in pending status.
	pendingSR := testutil.BuildPipelineStepRun(wfRun.ID, stepRun.PipelineStepID, &testutil.PipelineStepRunOpts{
		Status:  testutil.Ptr(domain.StepPending),
		StepRef: new("pending-step"),
	})
	require.NoError(t, q.CreatePipelineStepRun(ctx,
		pendingSR))

	running, err := q.ListRunningStepRunsByPipelineRun(ctx, wfRun.ID, 100)
	require.NoError(t, err)
	require.Len(t, running,

		1)
	require.Equal(t, stepRun.
		ID, running[0].ID)

	// Empty case.
	empty, err := q.ListRunningStepRunsByPipelineRun(ctx, newID(), 100)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestListStepRunStatusesByPipelineRun(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-step-run-statuses"), domain.StepRunning)

	statuses, err := q.ListStepRunStatusesByPipelineRun(ctx, wfRun.ID)
	require.NoError(t, err)
	require.Len(t, statuses,

		1)
	require.Equal(t, domain.
		StepRunning,
		statuses[stepRun.StepRef])

	// Empty case.
	empty, err := q.ListStepRunStatusesByPipelineRun(ctx, newID())
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestListStepRunsByPipelineRun_CursorMovesForward(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	wf, wfRun, first := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-step-run-cursor-"+newID()), domain.StepPending)
	stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(wf.ProjectID)})
	secondStep := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{
		JobID:   new(stepJob.ID),
		StepRef: new("cursor-second-" + newID()),
	})
	second := testutil.MustCreatePipelineStepRun(t, ctx, q, wfRun.ID, secondStep.ID, &testutil.PipelineStepRunOpts{
		Status:  new(domain.StepPending),
		StepRef: new(secondStep.StepRef),
	})
	thirdStep := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{
		JobID:   new(stepJob.ID),
		StepRef: new("cursor-third-" + newID()),
	})
	third := testutil.MustCreatePipelineStepRun(t, ctx, q, wfRun.ID, thirdStep.ID, &testutil.PipelineStepRunOpts{
		Status:  new(domain.StepPending),
		StepRef: new(thirdStep.StepRef),
	})

	baseTime := time.Date(2026, 5, 20, 12, 0, 0, 0, time.UTC)
	for i, stepRunID := range []string{first.ID, second.ID, third.ID} {
		if _, err := testDB.Pool.Exec(ctx, `
			UPDATE pipeline_step_runs
			SET created_at = $2
			WHERE id = $1
		`, stepRunID, baseTime.Add(time.Duration(i)*time.Minute)); err != nil {
			require.Failf(t, "test failure",

				"set step run created_at(%d): %v", i, err)
		}
	}

	page1, err := q.ListStepRunsByPipelineRun(ctx, wfRun.ID, 2, nil)
	require.NoError(t, err)
	require.False(t, len(page1) != 2 ||
		page1[0].
			ID != first.ID ||
		page1[1].
			ID != second.
			ID)

	cursor := page1[1].CreatedAt
	page2, err := q.ListStepRunsByPipelineRun(ctx, wfRun.ID, 2, &domain.PageCursor{CreatedAt: cursor})
	require.NoError(t, err)
	require.False(t, len(page2) != 1 ||
		page2[0].
			ID != third.ID)
}

func TestUpdateStepRunStatusFrom(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, _, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-step-run-status-from"), domain.StepPending)
	require.NoError(t, q.UpdateStepRunStatusFrom(ctx, stepRun.ID,
		domain.StepPending,

		domain.StepRunning,

		map[string]any{"started_at": time.Now().UTC().Truncate(time.Microsecond)}))

	// Transition from pending to running.

	got, err := q.GetPipelineStepRun(ctx, stepRun.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		StepRunning,
		got.Status,
	)
	require.NotNil(t, got.StartedAt)

	var xminBeforeNoOp string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text
		FROM pipeline_step_runs
		WHERE id = $1`,

		stepRun.ID).Scan(
		&xminBeforeNoOp))
	require.NoError(t, q.UpdateStepRunStatusFrom(ctx, stepRun.ID,
		domain.StepRunning,

		domain.StepRunning,

		map[string]any{"started_at": *got.StartedAt}))

	var xminAfterNoOp string
	var statusAfterNoOp domain.StepRunStatus
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text, status
		FROM pipeline_step_runs
		WHERE id = $1`,

		stepRun.ID,
	).Scan(&xminAfterNoOp, &statusAfterNoOp))
	require.Equal(t, xminBeforeNoOp,

		xminAfterNoOp,
	)
	require.Equal(t, domain.
		StepRunning,
		statusAfterNoOp,
	)
	require.NoError(t, q.UpdateStepRunStatusFrom(ctx, stepRun.ID,
		domain.StepRunning,

		domain.StepRunning,

		map[string]any{"attempt": 2}))

	var xminAfterChange string
	var attemptAfterChange int
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text, attempt
		FROM pipeline_step_runs
		WHERE id = $1`,

		stepRun.
			ID).Scan(&xminAfterChange,
		&attemptAfterChange))
	require.NotEqual(t, xminAfterNoOp,

		xminAfterChange,
	)
	require.Equal(t, 2, attemptAfterChange)

	// Conflict: try from pending again (already running).
	err = q.UpdateStepRunStatusFrom(ctx, stepRun.ID, domain.StepPending, domain.StepCompleted, nil)
	require.Error(t, err)

	// Invalid field.
	err = q.UpdateStepRunStatusFrom(ctx, stepRun.ID, domain.StepRunning, domain.StepCompleted, map[string]any{
		"bad_field": "x",
	})
	require.Error(t, err)
}

func TestCountNonTerminalStepRuns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, _ := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-count-non-terminal"), domain.StepPending)

	count, err := q.CountNonTerminalStepRuns(ctx, wfRun.ID)
	require.NoError(t, err)
	require.Equal(t, 1, count)

	// Empty case.
	zeroCount, err := q.CountNonTerminalStepRuns(ctx, newID())
	require.NoError(t, err)
	require.Equal(t, 0, zeroCount)
}

func TestListFailedStepRunRefs(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-failed-step-refs"), domain.StepFailed)

	refs, err := q.ListFailedStepRunRefs(ctx, wfRun.ID)
	require.NoError(t, err)
	require.Len(t, refs, 1)
	require.Equal(t, stepRun.
		StepRef,
		refs[0])

	// Empty case.
	empty, err := q.ListFailedStepRunRefs(ctx, newID())
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestCancelNonTerminalStepRuns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, _ := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-cancel-step-runs"), domain.StepPending)

	now := time.Now().UTC()
	affected, err := q.CancelNonTerminalStepRuns(ctx, wfRun.ID, now, "pipeline canceled")
	require.NoError(t, err)
	require.EqualValues(t, 1, affected)

	// Calling again should affect 0.
	affected2, err := q.CancelNonTerminalStepRuns(ctx, wfRun.ID, now, "pipeline canceled")
	require.NoError(t, err)
	require.EqualValues(t, 0, affected2)
}

func TestSkipStepRunsByRefs(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-skip-step-runs"), domain.StepPending)

	now := time.Now().UTC()
	affected, err := q.SkipStepRunsByRefs(ctx, wfRun.ID, []string{stepRun.StepRef}, now)
	require.NoError(t, err)
	require.EqualValues(t, 1, affected)

	got, err := q.GetPipelineStepRun(ctx, stepRun.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		StepSkipped,
		got.Status,
	)

	// Empty refs returns 0.
	zero, err := q.SkipStepRunsByRefs(ctx, wfRun.ID, []string{}, now)
	require.NoError(t, err)
	require.EqualValues(t, 0, zero)
}

func TestGetStepOutputs(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-step-outputs"), domain.StepCompleted)
	require.NoError(t, q.UpdateStepRunStatus(ctx,
		stepRun.ID, domain.
			StepCompleted,
		map[string]any{"output": json.RawMessage(`{"result":"ok"}`)}))

	// Set output on the step run.

	outputs, err := q.GetStepOutputs(ctx, wfRun.ID, []string{stepRun.StepRef})
	require.NoError(t, err)
	require.Len(t, outputs,

		1)

	outStr := string(outputs[stepRun.StepRef])
	require.False(t, !strings.Contains(outStr, `"result"`) || !strings.Contains(outStr,
		`"ok"`))

	// Unknown step ref.
	empty, err := q.GetStepOutputs(ctx, wfRun.ID, []string{"nonexistent"})
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestListRunnableStepRunsByPipelineRun(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-runnable-step-runs")
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
	step := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{JobID: new(stepJob.ID), StepRef: new("runnable-step")})
	wfRun := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})

	// Create a step run with deps_completed == deps_required (runnable).
	sr := &domain.PipelineStepRun{
		PipelineRunID:  wfRun.ID,
		PipelineStepID: step.ID,
		StepRef:        step.StepRef,
		Status:         domain.StepPending,
		DepsCompleted:  1,
		DepsRequired:   1,
	}
	require.NoError(t, q.CreatePipelineStepRun(ctx,
		sr))

	runnable, err := q.ListRunnableStepRunsByPipelineRun(ctx, wfRun.ID, 100)
	require.NoError(t, err)
	require.Len(t, runnable,

		1)
	require.Equal(t, sr.ID,

		runnable[0].ID)

	// Empty case.
	empty, err := q.ListRunnableStepRunsByPipelineRun(ctx, newID(), 100)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestGetCostGateDefaultAction(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	// Empty result for a nonexistent step run.
	action, err := q.GetCostGateDefaultAction(ctx, newID())
	require.NoError(t, err)
	require.Empty(t, action)
}

func TestGetCostGateDefaultAction_UsesVersionSnapshot(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-cost-gate-snapshot-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
		Name:      new("pipeline-" + newID()),
		Slug:      new("pipeline-slug-" + newID()),
	})
	stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
	stepRef := "cost-gate-" + newID()
	step := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{
		JobID:   new(stepJob.ID),
		StepRef: new(stepRef),
	})
	if _, err := testDB.Pool.Exec(ctx, `
		UPDATE pipeline_steps
		SET cost_gate_default_action = 'reject'
		WHERE id = $1
	`, step.ID); err != nil {
		require.Failf(t, "test failure",

			"set snapshot cost gate action: %v", err)
	}
	require.NoError(t, q.CreatePipelineVersionSnapshot(ctx, wf.ID,
		1))

	wfRun := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, wfRun.ID, step.ID, &testutil.PipelineStepRunOpts{
		Status:  new(domain.StepWaiting),
		StepRef: new(stepRef),
	})
	if _, err := testDB.Pool.Exec(ctx, `
		UPDATE pipeline_steps
		SET cost_gate_default_action = 'approve'
		WHERE id = $1
	`, step.ID); err != nil {
		require.Failf(t, "test failure",

			"mutate live cost gate action: %v", err)
	}

	action, err := q.GetCostGateDefaultAction(ctx, stepRun.ID)
	require.NoError(t, err)
	require.Equal(t, "reject",

		action,
	)
}

func TestGetCostGateDefaultAction_UsesPipelineRunVersion(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-cost-gate-version-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
		Name:      new("pipeline-" + newID()),
		Slug:      new("pipeline-slug-" + newID()),
	})
	stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
	stepRef := "cost-gate-version-" + newID()
	step := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{
		JobID:   new(stepJob.ID),
		StepRef: new(stepRef),
	})
	if _, err := testDB.Pool.Exec(ctx, `
		UPDATE pipeline_steps
		SET cost_gate_default_action = 'reject'
		WHERE id = $1
	`, step.ID); err != nil {
		require.Failf(t, "test failure",

			"set v1 cost gate action: %v", err)
	}
	require.NoError(t, q.CreatePipelineVersionSnapshot(ctx, wf.ID,
		1))

	if _, err := testDB.Pool.Exec(ctx, `UPDATE pipelines SET version = 2 WHERE id = $1`, wf.ID); err != nil {
		require.Failf(t, "test failure",

			"set pipeline version 2: %v", err)
	}
	if _, err := testDB.Pool.Exec(ctx, `
		UPDATE pipeline_steps
		SET cost_gate_default_action = 'approve'
		WHERE id = $1
	`, step.ID); err != nil {
		require.Failf(t, "test failure",

			"set v2 cost gate action: %v", err)
	}
	require.NoError(t, q.CreatePipelineVersionSnapshot(ctx, wf.ID,
		2))

	v1Run := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{
		ProjectID: new(projectID),
	})
	v1Run.PipelineVersion = 1
	if _, err := testDB.Pool.Exec(ctx, `UPDATE pipeline_runs SET pipeline_version = 1 WHERE id = $1`, v1Run.ID); err != nil {
		require.Failf(t, "test failure",

			"pin pipeline run to v1: %v", err)
	}
	v1StepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, v1Run.ID, step.ID, &testutil.PipelineStepRunOpts{
		Status:  new(domain.StepWaiting),
		StepRef: new(stepRef),
	})

	v2Run := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{
		ProjectID: new(projectID),
	})
	v2Run.PipelineVersion = 2
	if _, err := testDB.Pool.Exec(ctx, `UPDATE pipeline_runs SET pipeline_version = 2 WHERE id = $1`, v2Run.ID); err != nil {
		require.Failf(t, "test failure",

			"pin pipeline run to v2: %v", err)
	}
	v2StepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, v2Run.ID, step.ID, &testutil.PipelineStepRunOpts{
		Status:  new(domain.StepWaiting),
		StepRef: new(stepRef),
	})

	v1Action, err := q.GetCostGateDefaultAction(ctx, v1StepRun.ID)
	require.NoError(t, err)
	require.Equal(t, "reject",

		v1Action,
	)

	v2Action, err := q.GetCostGateDefaultAction(ctx, v2StepRun.ID)
	require.NoError(t, err)
	require.Equal(t, "approve",

		v2Action,
	)
}

func TestListOrphanedStepRuns_Empty(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orphans, err := q.ListOrphanedStepRuns(ctx)
	require.NoError(t, err)
	require.Empty(t, orphans)
}

func TestGetPipelineStepRun_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, err := q.GetPipelineStepRun(ctx, newID())
	require.ErrorIs(t, err, store.
		ErrPipelineStepRunNotFound)
}

func TestIncrementStepRunAttempt_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	err := q.IncrementStepRunAttempt(ctx, newID(), 2)
	require.Error(t, err)
	require.ErrorIs(t, err, store.
		ErrPipelineStepRunNotFound)
}
