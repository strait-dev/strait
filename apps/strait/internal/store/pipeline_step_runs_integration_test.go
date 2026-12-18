//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestConform_ListRunningStepRunsByPipelineRun(t *testing.T) {
	watchPipelines(t)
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

func TestConform_ListStepRunStatusesByPipelineRun(t *testing.T) {
	watchPipelines(t)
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

func TestConform_ListStepRunsByPipelineRun_CursorMovesForward(t *testing.T) {
	watchPipelines(t)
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

func TestConform_UpdateStepRunStatusFrom(t *testing.T) {
	watchPipelines(t)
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

func TestConform_CountNonTerminalStepRuns(t *testing.T) {
	watchPipelines(t)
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

func TestConform_ListFailedStepRunRefs(t *testing.T) {
	watchPipelines(t)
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

func TestConform_CancelNonTerminalStepRuns(t *testing.T) {
	watchPipelines(t)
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

func TestConform_SkipStepRunsByRefs(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-skip-step-runs"), domain.StepPending)

	now := time.Now().UTC()
	skipped, err := q.SkipStepRunsByRefs(ctx, wfRun.ID, []string{stepRun.StepRef}, now)
	require.NoError(t, err)
	require.EqualValues(t, 1, skipped.Steps)
	require.Empty(t, skipped.AskedPeople)

	got, err := q.GetPipelineStepRun(ctx, stepRun.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		StepSkipped,
		got.Status,
	)

	// Empty refs returns 0.
	zero, err := q.SkipStepRunsByRefs(ctx, wfRun.ID, []string{}, now)
	require.NoError(t, err)
	require.Zero(t, zero)
}

// A dependent that started (an operator completed the step between it and the failed one) keeps
// running: skip_dependents skips only the steps that have not started, as the step table allows.
func TestConform_SkipStepRunsByRefsLeavesStartedSteps(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("PIPE-085 skip_dependents leaves a running dependent and skips the waiting ones", func(t *testing.T) {
		_, wfRun, running := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-skip-started"), domain.StepRunning)
		waiting := mustAddDependent(t, ctx, running, "approve", 0)
		_, err := testDB.Pool.Exec(ctx, `UPDATE pipeline_step_runs SET started_at = NOW() WHERE id = $1`, waiting)
		require.NoError(t, err)
		pending := mustAddDependent(t, ctx, running, "later", 1)

		skipped, err := q.SkipStepRunsByRefs(ctx, wfRun.ID, []string{running.StepRef, "approve", "later"}, time.Now().UTC())
		require.NoError(t, err)
		assert.EqualValues(t, 2, skipped.Steps)
		assert.Equal(t, domain.StepRunning, stepRunStatus(t, ctx, q, running.ID))
		assert.Equal(t, domain.StepSkipped, stepRunStatus(t, ctx, q, waiting))
		assert.Equal(t, domain.StepSkipped, stepRunStatus(t, ctx, q, pending))
	})
}

func TestConform_GetStepOutputs(t *testing.T) {
	watchPipelines(t)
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

	outStr := string(outputs[stepRun.StepRef].Inline)
	require.False(t, !strings.Contains(outStr, `"result"`) || !strings.Contains(outStr,
		`"ok"`))

	// Unknown step ref.
	empty, err := q.GetStepOutputs(ctx, wfRun.ID, []string{"nonexistent"})
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestConform_ListRunnableStepRunsByPipelineRun(t *testing.T) {
	watchPipelines(t)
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

func TestConform_ListOrphanedStepRuns_Empty(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	orphans, err := q.ListOrphanedStepRuns(ctx)
	require.NoError(t, err)
	require.Empty(t, orphans)
}

func TestConform_GetPipelineStepRun_NotFound(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, err := q.GetPipelineStepRun(ctx, newID())
	require.ErrorIs(t, err, store.
		ErrPipelineStepRunNotFound)
}

func TestConform_IncrementStepRunAttempt_NotFound(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	err := q.IncrementStepRunAttempt(ctx, newID(), 2)
	require.Error(t, err)
	require.ErrorIs(t, err, store.
		ErrPipelineStepRunNotFound)
}

func TestConform_GetStepRunByPipelineRunAndRef_LookupAndNotFound(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, testutil.ID("project-step-run-by-ref"), domain.StepPending)

	got, err := q.GetStepRunByPipelineRunAndRef(ctx, wfRun.ID, stepRun.StepRef)
	require.NoError(t, err)
	require.Equal(t, stepRun.
		ID, got.
		ID)

	// Not found.
	_, err = q.GetStepRunByPipelineRunAndRef(ctx, wfRun.ID, "nonexistent-ref")
	require.ErrorIs(t, err, store.ErrPipelineStepRunNotFound)
}
