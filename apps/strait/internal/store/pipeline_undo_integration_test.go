//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestConform_PipelineUndoRows(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	project, other := testutil.ID("undo"), testutil.ID("undo-other")
	scope, err := store.NewProjectScope(project)
	require.NoError(t, err)
	foreign, err := store.NewProjectScope(other)
	require.NoError(t, err)
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &project})
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &project})
	step := &domain.PipelineStep{
		PipelineID: wf.ID, StepRef: "charge", StepType: domain.PipelineStepTypeJob, JobID: job.ID, CompensationJobID: job.ID,
		RetryBackoff: domain.RetryBackoffFixed, RetryInitialDelaySecs: 30, RetryMaxDelaySecs: 90,
	}
	require.NoError(t, testutil.AddPipelineStep(ctx, q, step))

	newRun := func(t *testing.T, status domain.PipelineRunStatus) *domain.PipelineRun {
		t.Helper()
		run := &domain.PipelineRun{ID: newID(), PipelineID: wf.ID, PipelineVersion: wf.Version, ProjectID: project, Status: status, TriggeredBy: domain.TriggerManual}
		if status == domain.WfStatusFailed {
			run.FailureReason = domain.FailureReasonJobError
		}
		require.NoError(t, q.CreatePipelineRun(ctx, run))
		return run
	}
	undoTimers := func(t *testing.T, runID string) (n int, dueIn float64) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT count(*), COALESCE(max(extract(epoch FROM fire_at - now())), 0)::float8
			FROM timers WHERE kind = 'undo' AND subject_id = $1`, runID).Scan(&n, &dueIn))
		return n, dueIn
	}

	t.Run("PIPE-158 only a final run that did not complete starts an undo, once and in its own project", func(t *testing.T) {
		for status, want := range map[domain.PipelineRunStatus]bool{
			domain.WfStatusRunning: false, domain.WfStatusPaused: false, domain.WfStatusCompleted: false,
			domain.WfStatusFailed: true, domain.WfStatusTimedOut: true, domain.WfStatusCanceled: true,
		} {
			run := newRun(t, status)
			begun, err := q.BeginPipelineUndo(ctx, foreign, run.ID)
			require.NoError(t, err)
			assert.False(t, begun, "another project starts nothing")
			begun, err = q.BeginPipelineUndo(ctx, scope, run.ID)
			require.NoError(t, err)
			assert.Equal(t, want, begun, status)
			again, err := q.BeginPipelineUndo(ctx, scope, run.ID)
			require.NoError(t, err)
			assert.False(t, again)
			n, _ := undoTimers(t, run.ID)
			assert.Equal(t, want, n == 1, status)
		}
	})

	t.Run("PIPE-160 a wake brings the undo forward and never back, and an ended undo has no wake", func(t *testing.T) {
		run := newRun(t, domain.WfStatusFailed)
		_, err := q.BeginPipelineUndo(ctx, scope, run.ID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `DELETE FROM timers WHERE subject_id = $1`, run.ID)
		require.NoError(t, err)

		for _, wake := range []struct {
			delay time.Duration
			due   float64
		}{{time.Minute, 60}, {20 * time.Second, 20}, {time.Hour, 20}} {
			require.NoError(t, q.WakePipelineUndo(ctx, scope, run.ID, wake.delay))
			_, due := undoTimers(t, run.ID)
			assert.InDelta(t, wake.due, due, 5)
		}
		require.ErrorIs(t, q.EndPipelineUndo(ctx, foreign, run.ID, domain.UndoDone), store.ErrPipelineRunStatusConflict)
		require.NoError(t, q.EndPipelineUndo(ctx, scope, run.ID, domain.UndoDone))
		require.ErrorIs(t, q.EndPipelineUndo(ctx, scope, run.ID, domain.UndoFailed), store.ErrPipelineRunStatusConflict)
		_, err = testDB.Pool.Exec(ctx, `DELETE FROM timers WHERE subject_id = $1`, run.ID)
		require.NoError(t, err)
		require.NoError(t, q.WakePipelineUndo(ctx, scope, run.ID, 0))
		n, _ := undoTimers(t, run.ID)
		assert.Zero(t, n)

		var states []string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT array_agg(payload->>'undo_state' ORDER BY id) FROM event_outbox
			WHERE topic = 'pipeline_run.undo_changed' AND aggregate_id = $1`, run.ID).Scan(&states))
		assert.Equal(t, []string{"running", "done"}, states, "each move of the undo is one event")
	})

	t.Run("PIPE-162 a saved plan is kept, and a step that started is not started again", func(t *testing.T) {
		run := newRun(t, domain.WfStatusFailed)
		stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, run.ID, step.ID, &testutil.PipelineStepRunOpts{StepRef: new("charge")})
		planned := domain.CompensationRun{
			ID: newID(), PipelineRunID: run.ID, StepRunID: stepRun.ID, StepRef: "charge", CompensationJobID: job.ID,
			Input: json.RawMessage(`{"first":true}`),
		}
		require.NoError(t, q.CreateUndoSteps(ctx, scope, []domain.CompensationRun{planned}, nil))
		second := planned
		second.ID, second.Input = newID(), json.RawMessage(`{"first":false}`)
		require.NoError(t, q.CreateUndoSteps(ctx, scope, []domain.CompensationRun{second}, nil))

		jobRun := testutil.MustCreateRun(t, ctx, q, job, nil)
		require.NoError(t, q.StartUndoSteps(ctx, scope, []string{planned.ID}, []string{jobRun.ID}))
		require.ErrorIs(t, q.StartUndoSteps(ctx, scope, []string{planned.ID}, []string{jobRun.ID}), store.ErrStepRunStarted)
		require.NoError(t, q.SettleUndoSteps(ctx, scope, run.ID))

		steps, err := q.ListUndoSteps(ctx, scope, run.ID)
		require.NoError(t, err)
		require.Len(t, steps, 1)
		assert.Equal(t, planned.ID, steps[0].ID)
		assert.JSONEq(t, `{"first":true}`, string(steps[0].Input))
		assert.Equal(t, domain.CompensationRunning, steps[0].Status, "its job has not ended")
		assert.Equal(t, jobRun.ID, steps[0].JobRunID)

		hidden, err := q.ListUndoSteps(ctx, foreign, run.ID)
		require.NoError(t, err)
		assert.Empty(t, hidden)
		work, err := q.ListUndoStepWork(ctx, foreign, run.ID)
		require.NoError(t, err)
		assert.Empty(t, work)
	})

	t.Run("PIPE-099 the reaper reads what a step set about its retries", func(t *testing.T) {
		run := newRun(t, domain.WfStatusRunning)
		stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, run.ID, step.ID, &testutil.PipelineStepRunOpts{StepRef: new("charge")})
		settings, err := q.ListRetrySettingsOfSteps(ctx, store.NewSystemScope("test"), []string{stepRun.ID, newID()})
		require.NoError(t, err)
		require.Len(t, settings, 1)
		got := settings[stepRun.ID]
		assert.Equal(t, domain.RetryBackoffFixed, got.RetryBackoff)
		assert.Equal(t, []int{30, 90}, []int{got.RetryInitialDelaySecs, got.RetryMaxDelaySecs})
	})
}

// A scope of one environment reads the decisions, the work and the undo of a pipeline run without the steps that ran in
// another environment, as it reads the list of the steps. The undo itself reads with the scope of the project.
func TestPipelineStepReads_PIPE315_LeaveOutTheStepsOfAnotherEnvironment(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	project := testutil.ID("step-reads")
	scope := testutil.AccessProjectScope(project)
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: &project})
	environments := map[string]*domain.Environment{}
	for _, slug := range []string{"here", "elsewhere"} {
		environments[slug] = &domain.Environment{ProjectID: project, Name: slug, Slug: slug}
		require.NoError(t, q.CreateEnvironment(ctx, scope, environments[slug]))
	}
	here, err := store.NewScope(project, environments["here"].ID)
	require.NoError(t, err)

	// Each step is named after where its job run and its undo ran.
	refs := []string{"here-here", "here-elsewhere", "elsewhere-here"}
	jobs := map[string]*domain.Job{}
	for slug, environment := range environments {
		job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &project})
		job.EnvironmentID = environment.ID
		require.NoError(t, q.CreateJob(ctx, job))
		jobs[slug] = job
	}
	steps := make([]*domain.PipelineStep, len(refs))
	for i, ref := range refs {
		stepIn, undoIn, _ := strings.Cut(ref, "-")
		steps[i] = &domain.PipelineStep{
			PipelineID: wf.ID, StepRef: ref, StepType: domain.PipelineStepTypeJob, JobID: jobs[stepIn].ID, CompensationJobID: jobs[undoIn].ID,
		}
		require.NoError(t, testutil.AddPipelineStep(ctx, q, steps[i]))
	}
	run := &domain.PipelineRun{
		ID: newID(), PipelineID: wf.ID, PipelineVersion: wf.Version, ProjectID: project, EnvironmentID: environments["here"].ID,
		Status: domain.WfStatusFailed, FailureReason: domain.FailureReasonJobError, TriggeredBy: domain.TriggerManual,
	}
	require.NoError(t, q.CreatePipelineRun(ctx, run))
	completed, done := domain.RunStateCompleted, domain.StepCompleted
	undoRuns := make([]string, len(refs))
	for i, ref := range refs {
		stepIn, undoIn, _ := strings.Cut(ref, "-")
		jobRun := testutil.MustCreateRun(t, ctx, q, jobs[stepIn], &testutil.RunOpts{Status: &completed})
		stepRun := testutil.MustCreatePipelineStepRun(t, ctx, q, run.ID, steps[i].ID, &testutil.PipelineStepRunOpts{
			StepRef: &ref, JobRunID: &jobRun.ID, Status: &done,
		})
		require.NoError(t, q.CreatePipelineStepDecision(ctx, &domain.PipelineStepDecision{
			PipelineRunID: run.ID, StepRunID: stepRun.ID, StepRef: ref, DecisionType: "retry", Decision: "retry",
		}))
		undo := domain.CompensationRun{
			ID: newID(), PipelineRunID: run.ID, StepRunID: stepRun.ID, StepRef: ref, CompensationJobID: jobs[undoIn].ID, Input: json.RawMessage(`{}`),
		}
		require.NoError(t, q.CreateUndoSteps(ctx, scope, []domain.CompensationRun{undo}, nil))
		undoRun := testutil.MustCreateRun(t, ctx, q, jobs[undoIn], &testutil.RunOpts{Status: &completed})
		require.NoError(t, q.StartUndoSteps(ctx, scope, []string{undo.ID}, []string{undoRun.ID}))
		undoRuns[i] = undoRun.ID
	}

	for _, tc := range []struct {
		name  string
		scope store.TenantScope
		steps []string
		undo  []string
	}{
		{name: "the project", scope: scope, steps: refs, undo: refs},
		{name: "one environment", scope: here, steps: refs[:2], undo: refs[:1]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decisions, err := q.ListPipelineStepDecisions(ctx, tc.scope, run.ID, "", "", 10, nil)
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.steps, lo.Map(decisions, func(d domain.PipelineStepDecision, _ int) string { return d.StepRef }))
			work, err := q.ListUndoStepWork(ctx, tc.scope, run.ID)
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.steps, lo.Map(work, func(w store.UndoStepWork, _ int) string { return w.StepRef }))
			undo, err := q.ListUndoSteps(ctx, tc.scope, run.ID)
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.undo, lo.Map(undo, func(u domain.CompensationRun, _ int) string { return u.StepRef }))
		})
	}

	// Retention deletes the run of an undo job before its pipeline run. Its job says where it ran.
	_, err = testDB.Pool.Exec(ctx, `DELETE FROM runs WHERE id = ANY($1::uuid[])`, undoRuns)
	require.NoError(t, err)
	undo, err := q.ListUndoSteps(ctx, here, run.ID)
	require.NoError(t, err)
	assert.Equal(t, refs[:1], lo.Map(undo, func(u domain.CompensationRun, _ int) string { return u.StepRef }))
}
