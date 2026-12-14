//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// ListJobSLOs.

func TestSLO_ListJobSLOs_HappyPath_INS053(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-slo-list"))
	slo := &domain.JobSLO{
		ID:          newID(),
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		Metric:      "success_rate",
		Target:      99.9,
		WindowHours: 24,
	}
	require.NoError(t, q.CreateJobSLO(ctx, slo))

	results, err := q.ListJobSLOs(ctx, job.ID)
	require.NoError(t, err)
	require.Len(t, results,

		1)
	require.Equal(t, "success_rate",

		results[0].
			Metric)
}

func TestSLO_ListJobSLOs_Empty(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	results, err := q.ListJobSLOs(ctx, newID())
	require.NoError(t, err)
	require.Empty(t, results)
}

func TestSLO_ListJobSLOs_WithEvaluation(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-slo-eval"))
	slo := &domain.JobSLO{
		ID:          newID(),
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		Metric:      "p95_latency_secs",
		Target:      5.0,
		WindowHours: 168,
	}
	require.NoError(t, q.CreateJobSLO(ctx, slo))

	eval := &domain.JobSLOEvaluation{
		ID:              newID(),
		SLOID:           slo.ID,
		CurrentValue:    4.5,
		BudgetRemaining: 0.5,
		EvaluatedAt:     time.Now().UTC(),
	}
	require.NoError(t, q.InsertSLOEvaluation(ctx,
		eval))

	results, err := q.ListJobSLOs(ctx, job.ID)
	require.NoError(t, err)
	require.Len(t, results,

		1)
	require.False(t, results[0].CurrentValue ==
		nil || *results[0].CurrentValue !=
		4.5,
	)
}

// DeleteJobSLO.

func TestSLO_DeleteJobSLO_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-slo-delete"))
	slo := &domain.JobSLO{
		ID:          newID(),
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		Metric:      "success_rate",
		Target:      99.0,
		WindowHours: 24,
	}
	require.NoError(t, q.CreateJobSLO(ctx, slo))
	require.NoError(t, q.DeleteJobSLO(ctx, slo.ID))

	got, err := q.GetJobSLO(ctx, slo.ID)
	require.ErrorIs(t, err, store.ErrJobSLONotFound)
	require.Nil(t, got)
}

func TestSLO_DeleteJobSLO_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	err := q.DeleteJobSLO(ctx, newID())
	require.Error(t, err)
}

func TestSLO_DeleteJobSLO_Idempotent(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-slo-delete-idem"))
	slo := &domain.JobSLO{
		ID:          newID(),
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		Metric:      "success_rate",
		Target:      99.0,
		WindowHours: 24,
	}
	require.NoError(t, q.CreateJobSLO(ctx, slo))
	require.NoError(t, q.DeleteJobSLO(ctx, slo.ID))
	require.Error(t, q.DeleteJobSLO(ctx,
		slo.ID),
	)

	// Second delete should error.
}

// GetJobSLO.

func TestSLO_GetJobSLO_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-slo-get"))
	slo := &domain.JobSLO{
		ID:          newID(),
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		Metric:      "p99_latency_secs",
		Target:      1.0,
		WindowHours: 720,
	}
	require.NoError(t, q.CreateJobSLO(ctx, slo))

	got, err := q.GetJobSLO(ctx, slo.ID)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, "p99_latency_secs",

		got.Metric,
	)
	require.InDelta(t, 1.0, got.
		Target, 1e-9)
}

func TestSLO_GetJobSLO_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	got, err := q.GetJobSLO(ctx, newID())
	require.ErrorIs(t, err, store.ErrJobSLONotFound)
	require.Nil(t, got)
}

// ListAllJobSLOs.

func TestSLO_ListAllJobSLOs_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job1 := mustCreateJob(t, ctx, q, testutil.ID("project-slo-all-1"))
	job2 := mustCreateJob(t, ctx, q, testutil.ID("project-slo-all-2"))

	for _, jid := range []string{job1.ID, job2.ID} {
		slo := &domain.JobSLO{
			ID:          newID(),
			JobID:       jid,
			ProjectID:   testutil.ID("project-slo-all-1"),
			Metric:      "success_rate",
			Target:      99.0,
			WindowHours: 24,
		}
		require.NoError(t, q.CreateJobSLO(ctx, slo))
	}

	all, err := q.ListAllJobSLOs(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(
		t,
		len(all), 2)
}

func TestSLO_ListAllJobSLOs_Empty(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	all, err := q.ListAllJobSLOs(ctx)
	require.NoError(t, err)
	require.Empty(t, all)
}

// An objective never looks back further than its project keeps finished runs:
// a longer window is refused, and shortening retention afterwards shortens what
// the evaluator reads without changing the objective.
func TestSLO_WindowIsCappedByRunRetention_INS054(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-slo-retention")
	job := mustCreateJob(t, ctx, q, projectID)
	objective := func(windowHours int) *domain.JobSLO {
		return &domain.JobSLO{
			ID: newID(), JobID: job.ID, ProjectID: projectID,
			Metric: domain.SLOMetricSuccessRate, Target: 99, WindowHours: windowHours,
		}
	}
	setRunDays := func(days int) {
		require.NoError(t, q.UpdateProjectSettings(ctx, scopedProject(projectID),
			domain.ProjectSettingsPatch{RetentionRunsDays: &days}))
	}

	// The table accepts only the three windows it knows.
	for _, windowHours := range []int{-1, 0, 721} {
		require.Error(t, q.CreateJobSLO(ctx, objective(windowHours)), "window_hours %d", windowHours)
	}

	// With no settings the default of 30 days applies.
	require.NoError(t, q.CreateJobSLO(ctx, objective(720)))

	setRunDays(7)
	require.NoError(t, q.CreateJobSLO(ctx, objective(168)))
	longer := objective(720)
	longer.Metric = domain.SLOMetricP95LatencySecs
	require.ErrorIs(t, q.CreateJobSLO(ctx, longer), store.ErrSLOWindowTooLong)

	setRunDays(1)
	all, err := q.ListAllJobSLOs(ctx)
	require.NoError(t, err)
	require.Len(t, all, 2)
	for _, slo := range all {
		require.Equal(t, 24*time.Hour, slo.Window(), "window_hours %d", slo.WindowHours)
	}
	listed, err := q.ListJobSLOs(ctx, job.ID)
	require.NoError(t, err)
	require.Len(t, listed, 2)
	require.Equal(t, []int{168, 720}, []int{listed[0].WindowHours, listed[1].WindowHours})
	require.Equal(t, 24*time.Hour, listed[1].Window())
}

// GetEndpointHealthScore.

func TestHealth_GetEndpointHealthScore_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	score := &domain.EndpointHealthScore{
		EndpointURL:   "https://example.com/health-get",
		HealthScore:   85.0,
		SuccessRate:   0.95,
		TimeoutRate:   0.01,
		LatencyScore:  0.9,
		TotalRequests: 100,
		LastLatencyMs: 120.5,
	}
	require.NoError(t, q.UpsertEndpointHealthScore(ctx, score))

	got, err := q.GetEndpointHealthScore(ctx, "https://example.com/health-get")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.InDelta(t, 85.0,
		got.
			HealthScore, 1e-9,
	)
	require.EqualValues(t, 100, got.
		TotalRequests,
	)
}

func TestHealth_GetEndpointHealthScore_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	got, err := q.GetEndpointHealthScore(ctx, "https://nonexistent.example.com/health")
	require.NoError(t, err)
	require.Nil(t, got)
}

// UpsertEndpointHealthScore.

func TestHealth_UpsertEndpointHealthScore_Insert(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	score := &domain.EndpointHealthScore{
		EndpointURL:   "https://example.com/health-insert",
		HealthScore:   90.0,
		SuccessRate:   0.98,
		TimeoutRate:   0.0,
		LatencyScore:  0.95,
		TotalRequests: 50,
		LastLatencyMs: 80.0,
	}
	require.NoError(t, q.UpsertEndpointHealthScore(ctx, score))

	got, err := q.GetEndpointHealthScore(ctx, score.EndpointURL)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.InDelta(t, 0.98,
		got.
			SuccessRate, 1e-9,
	)
}

func TestHealth_UpsertEndpointHealthScore_Update(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	endpoint := "https://example.com/health-update"
	initial := &domain.EndpointHealthScore{
		EndpointURL:   endpoint,
		HealthScore:   50.0,
		SuccessRate:   0.5,
		TimeoutRate:   0.1,
		LatencyScore:  0.5,
		TotalRequests: 10,
		LastLatencyMs: 200.0,
	}
	require.NoError(t, q.UpsertEndpointHealthScore(ctx, initial))

	gotInitial, err := q.GetEndpointHealthScore(ctx, endpoint)
	require.NoError(t, err)
	require.NotNil(t, gotInitial)

	initialUpdatedAt := gotInitial.UpdatedAt
	var xminBeforeNoop string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text
		FROM endpoint_health_scores
		WHERE endpoint_url = $1`,

		endpoint,
	).Scan(&xminBeforeNoop))

	same := &domain.EndpointHealthScore{
		EndpointURL:   endpoint,
		HealthScore:   50.0,
		SuccessRate:   0.5,
		TimeoutRate:   0.1,
		LatencyScore:  0.5,
		TotalRequests: 10,
		LastLatencyMs: 200.0,
	}
	require.NoError(t, q.UpsertEndpointHealthScore(ctx, same))

	var xminAfterNoop string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT xmin::text
		FROM endpoint_health_scores
		WHERE endpoint_url = $1`,

		endpoint,
	).Scan(&xminAfterNoop))
	require.Equal(t, xminBeforeNoop,

		xminAfterNoop,
	)

	gotSame, err := q.GetEndpointHealthScore(ctx, endpoint)
	require.NoError(t, err)
	require.NotNil(t, gotSame)
	require.True(t, gotSame.
		UpdatedAt.
		Equal(initialUpdatedAt))

	updated := &domain.EndpointHealthScore{
		EndpointURL:   endpoint,
		HealthScore:   90.0,
		SuccessRate:   0.99,
		TimeoutRate:   0.0,
		LatencyScore:  0.95,
		TotalRequests: 200,
		LastLatencyMs: 50.0,
	}
	require.NoError(t, q.UpsertEndpointHealthScore(ctx, updated))

	got, err := q.GetEndpointHealthScore(ctx, endpoint)
	require.NoError(t, err)
	require.InDelta(t, 90.0,
		got.
			HealthScore, 1e-9,
	)
	require.EqualValues(t, 200, got.
		TotalRequests,
	)
}

func TestHealth_UpsertEndpointHealthScore_ZeroValues(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	score := &domain.EndpointHealthScore{
		EndpointURL:   "https://example.com/health-zero",
		HealthScore:   0.0,
		SuccessRate:   0.0,
		TimeoutRate:   0.0,
		LatencyScore:  0.0,
		TotalRequests: 0,
		LastLatencyMs: 0.0,
	}
	require.NoError(t, q.UpsertEndpointHealthScore(ctx, score))

	got, err := q.GetEndpointHealthScore(ctx, score.EndpointURL)
	require.NoError(t, err)
	require.NotNil(t, got)
}

// CreatePipelineRunBootstrap.

func TestPipelineRun_CreatePipelineRunBootstrap_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-bootstrap-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
	step := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{
		JobID:   new(stepJob.ID),
		StepRef: new("step-a"),
	})

	run := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	stepRuns := []domain.PipelineStepRun{
		{
			ID:             newID(),
			PipelineRunID:  run.ID,
			PipelineStepID: step.ID,
			StepRef:        "step-a",
			Status:         domain.StepPending,
		},
	}
	now := time.Now().UTC()
	require.NoError(t, q.CreatePipelineRunBootstrap(ctx, run, stepRuns,
		now, 0),
	)

	got, err := q.GetPipelineRun(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		WfStatusRunning,
		got.
			Status)
	require.NotNil(t, got.StartedAt)
}

func TestPipelineRun_CreatePipelineRunBootstrap_MultipleSteps(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-bootstrap-multi-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	stepJob := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
	stepA := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{
		JobID:   new(stepJob.ID),
		StepRef: new("step-a"),
	})
	stepB := testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{
		JobID:   new(stepJob.ID),
		StepRef: new("step-b"),
	})

	run := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	stepRuns := []domain.PipelineStepRun{
		{ID: newID(), PipelineRunID: run.ID, PipelineStepID: stepA.ID, StepRef: "step-a", Status: domain.StepPending},
		{ID: newID(), PipelineRunID: run.ID, PipelineStepID: stepB.ID, StepRef: "step-b", Status: domain.StepPending},
	}
	require.NoError(t, q.CreatePipelineRunBootstrap(ctx, run, stepRuns,
		time.
			Now().UTC(), 0))

	got, err := q.GetPipelineRun(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		WfStatusRunning,
		got.
			Status)
}

func TestPipelineRun_CreatePipelineRunBootstrap_NoSteps(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-bootstrap-no-steps-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})

	run := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	require.NoError(t, q.CreatePipelineRunBootstrap(ctx, run, nil,
		time.Now().UTC(), 0),
	)

	got, err := q.GetPipelineRun(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, domain.
		WfStatusRunning,
		got.
			Status)
}

// ListStalledPipelineRuns.

func TestPipelineRun_ListStalledPipelineRuns_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-stalled-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})

	// Create a running pipeline run with started_at in the past.
	run := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	require.NoError(t, q.CreatePipelineRun(ctx,
		run))

	past := time.Now().UTC().Add(-2 * time.Hour)
	require.NoError(t, q.UpdatePipelineRunStatus(ctx, run.ID, domain.
		WfStatusPending,

		domain.WfStatusRunning, map[string]any{"started_at": past}))

	stalled, err := q.ListStalledPipelineRuns(ctx, 1*time.Hour)
	require.NoError(t, err)

	found := false
	for _, r := range stalled {
		if r.ID == run.ID {
			found = true
		}
	}
	require.True(t, found)
}

func TestPipelineRun_ListStalledPipelineRuns_ExcludesRecentRuns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-stalled-recent-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})

	// Create a recently started running pipeline.
	run := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	require.NoError(t, q.CreatePipelineRun(ctx,
		run))
	require.NoError(t, q.UpdatePipelineRunStatus(ctx, run.ID, domain.
		WfStatusPending,

		domain.WfStatusRunning, map[string]any{"started_at": time.Now().UTC()}))

	stalled, err := q.ListStalledPipelineRuns(ctx, 1*time.Hour)
	require.NoError(t, err)

	for _, r := range stalled {
		require.NotEqual(t, run.
			ID, r.ID)
	}
}

func TestPipelineRun_ListStalledPipelineRuns_Empty(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	stalled, err := q.ListStalledPipelineRuns(ctx, 1*time.Hour)
	require.NoError(t, err)
	require.Empty(t, stalled)
}

// CountActivePipelineRunsByVersion.

func TestPipelineRun_CountActivePipelineRunsByVersion_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-count-ver-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	versionID := "v-" + newID()

	// Create 2 active runs with this version.
	for range 2 {
		run := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
		run.PipelineVersionID = versionID
		require.NoError(t, q.CreatePipelineRun(ctx,
			run))
	}

	count, err := q.CountActivePipelineRunsByVersion(ctx, wf.ID, versionID)
	require.NoError(t, err)
	require.Equal(t, 2, count)
}

func TestPipelineRun_CountActivePipelineRunsByVersion_ExcludesTerminal(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-count-terminal-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	versionID := "v-" + newID()

	// One pending, one completed.
	pending := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	pending.PipelineVersionID = versionID
	require.NoError(t, q.CreatePipelineRun(ctx,
		pending))

	completed := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{
		ProjectID: new(projectID),
		Status:    testutil.Ptr(domain.WfStatusCompleted),
	})
	completed.PipelineVersionID = versionID
	require.NoError(t, q.CreatePipelineRun(ctx,
		completed))

	count, err := q.CountActivePipelineRunsByVersion(ctx, wf.ID, versionID)
	require.NoError(t, err)
	require.Equal(t, 1, count)
}

func TestPipelineRun_CountActivePipelineRunsByVersion_Zero(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	count, err := q.CountActivePipelineRunsByVersion(ctx, newID(), "v-nonexistent")
	require.NoError(t, err)
	require.Equal(t, 0, count)
}

// ListActivePipelineVersions.

func TestPipelineRun_ListActivePipelineVersions_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-active-ver-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	vID1 := testutil.ID("v1-" + newID())
	vID2 := testutil.ID("v2-" + newID())

	for _, vid := range []string{vID1, vID2} {
		run := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
		run.PipelineVersionID = vid
		require.NoError(t, q.CreatePipelineRun(ctx,
			run))
	}

	versions, err := q.ListActivePipelineVersions(ctx, wf.ID)
	require.NoError(t, err)
	require.GreaterOrEqual(
		t,
		len(versions), 2)
}

func TestPipelineRun_ListActivePipelineVersions_Empty(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	versions, err := q.ListActivePipelineVersions(ctx, newID())
	require.NoError(t, err)
	require.Empty(t, versions)
}

func TestPipelineRun_ListActivePipelineVersions_StatusCounts(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-ver-counts-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	vid := "v-counts-" + newID()

	// 1 pending, 1 running.
	pending := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	pending.PipelineVersionID = vid
	require.NoError(t, q.CreatePipelineRun(ctx,
		pending))

	running := testutil.BuildPipelineRun(wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	running.PipelineVersionID = vid
	require.NoError(t, q.CreatePipelineRun(ctx,
		running))
	require.NoError(t, q.UpdatePipelineRunStatus(ctx, running.ID,
		domain.WfStatusPending,

		domain.WfStatusRunning,
		map[string]any{"started_at": time.Now().UTC()}))

	versions, err := q.ListActivePipelineVersions(ctx, wf.ID)
	require.NoError(t, err)

	found := false
	for _, v := range versions {
		if v.VersionID == vid {
			found = true
			require.Equal(t, 1, v.Pending)
			require.Equal(t, 1, v.Running)
			require.Equal(t, 2, v.Total)
		}
	}
	require.True(t, found)
}

// GetPipelineSnapshot.
// getPipelineSnapshotByVersion is private, tested indirectly via GetOrCreatePipelineSnapshot.

func TestPipelineSnapshot_GetPipelineSnapshot_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-snapshot-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})

	snapshot, err := q.GetOrCreatePipelineSnapshot(ctx, &domain.Pipeline{
		ID:        wf.ID,
		ProjectID: projectID,
		Name:      wf.Name,
		Slug:      wf.Slug,
		Version:   1,
	}, nil)
	require.NoError(t, err)

	got, err := q.GetPipelineSnapshot(ctx, projectID, snapshot.ID)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, wf.ID,

		got.PipelineID,
	)

	// Verify definition is valid JSON.
	var def json.RawMessage
	require.NoError(t, json.
		Unmarshal(got.Definition,
			&def))
}

func TestPipelineSnapshot_GetPipelineSnapshot_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	got, err := q.GetPipelineSnapshot(ctx, newID(), newID())
	require.ErrorIs(t, err, store.ErrPipelineSnapshotNotFound)
	require.Nil(t, got)
}

// TestPipelineSnapshot_GetPipelineSnapshot_CrossTenant guards the tenant
// scoping added to pipeline_snapshots: a snapshot id from one project must not
// resolve under another project's scope.
func TestPipelineSnapshot_GetPipelineSnapshot_CrossTenant(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	ownerProject := testutil.ID("project-wf-snap-owner-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(ownerProject),
	})
	snapshot, err := q.GetOrCreatePipelineSnapshot(ctx, &domain.Pipeline{
		ID:        wf.ID,
		ProjectID: ownerProject,
		Name:      wf.Name,
		Slug:      wf.Slug,
		Version:   1,
	}, nil)
	require.NoError(t, err)

	owned, err := q.GetPipelineSnapshot(ctx, ownerProject, snapshot.ID)
	require.NoError(t, err)
	require.NotNil(t, owned)

	other, err := q.GetPipelineSnapshot(ctx, testutil.ID("project-wf-snap-attacker-"+newID()), snapshot.ID)
	require.ErrorIs(t, err, store.ErrPipelineSnapshotNotFound)
	require.Nil(t, other, "snapshot must not resolve under a different project")
}

// TestPipelineSnapshot_VersionlessDedup is the regression guard for unbounded
// duplicate snapshots: a versionless pipeline (no version_id) re-creating the
// same definition must reuse the existing snapshot rather than insert a new row
// each time (the ON CONFLICT partial index only covers non-empty version_id values).
func TestPipelineSnapshot_VersionlessDedup(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-wf-snap-versionless-" + newID())
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})
	create := func() (*domain.PipelineSnapshot, error) {
		return q.GetOrCreatePipelineSnapshot(ctx, &domain.Pipeline{
			ID:        wf.ID,
			ProjectID: projectID,
			Name:      wf.Name,
			Slug:      wf.Slug,
			Version:   1,
			// No VersionID: exercises the versionless path.
		}, nil)
	}

	first, err := create()
	require.NoError(t, err)
	second, err := create()
	require.NoError(t, err)
	require.Equal(t, first.ID, second.ID, "identical versionless definition must dedupe to one snapshot")
}

func TestPipelineSnapshot_GetPipelineSnapshot_Dedup(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-snapshot-dedup-" + newID())
	versionID := "vid-" + newID()
	require.NoError(t, q.SetProjectContext(ctx,
		projectID))

	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})

	wfObj := &domain.Pipeline{
		ID:        wf.ID,
		ProjectID: projectID,
		Name:      wf.Name,
		Slug:      wf.Slug,
		Version:   1,
		VersionID: versionID,
	}

	snap1, err := q.GetOrCreatePipelineSnapshot(ctx, wfObj, nil)
	require.NoError(t, err)

	snap2, err := q.GetOrCreatePipelineSnapshot(ctx, wfObj, nil)
	require.NoError(t, err)
	require.Equal(t, snap2.
		ID,
		snap1.
			ID)
}

func TestPipelineSnapshot_DedupIncludesStepOverrides(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-wf-snapshot-override-" + newID())
	versionID := "vid-" + newID()
	require.NoError(t, q.SetProjectContext(ctx,
		projectID))

	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: new(projectID),
	})

	wfObj := &domain.Pipeline{
		ID:        wf.ID,
		ProjectID: projectID,
		Name:      wf.Name,
		Slug:      wf.Slug,
		Version:   1,
		VersionID: versionID,
	}
	stepA := domain.PipelineStep{ID: newID(), PipelineID: wf.ID, StepRef: "a", JobID: newID()}
	stepB := domain.PipelineStep{ID: newID(), PipelineID: wf.ID, StepRef: "b", JobID: newID(), DependsOn: []string{"a"}}

	full, err := q.GetOrCreatePipelineSnapshot(ctx, wfObj, []domain.PipelineStep{stepA, stepB})
	require.NoError(t, err)

	override, err := q.GetOrCreatePipelineSnapshot(ctx, wfObj, []domain.PipelineStep{stepA})
	require.NoError(t, err)
	require.NotEqual(t, override.
		ID,
		full.ID)

	overrideAgain, err := q.GetOrCreatePipelineSnapshot(ctx, wfObj, []domain.PipelineStep{stepA})
	require.NoError(t, err)
	require.Equal(t, override.
		ID, overrideAgain.
		ID)

	got, err := q.GetPipelineSnapshot(ctx, projectID, override.ID)
	require.NoError(t, err)

	def, err := store.ParseSnapshotDefinition(got.Definition)
	require.NoError(t, err)
	require.False(t, len(def.
		Steps) !=
		1 || def.
		Steps[0].StepRef !=
		"a")
}

// ReplayWebhookDelivery.

func TestWebhookDelivery_ReplayWebhookDelivery_HappyPath_EVT145(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-webhook-replay"))
	run := mustCreateRun(t, ctx, q, job)

	run.Status = domain.RunStateCompleted
	original, err := q.EnqueueRunWebhook(ctx, job, run, 3)
	require.NoError(t, err)

	replayed, err := q.ReplayWebhookDeliveryScoped(ctx, scopedProject(job.ProjectID), original.ID)
	require.NoError(t, err)
	require.NotEqual(t, original.
		ID,
		replayed.ID,
	)
	require.Equal(t, domain.
		WebhookStatusPending,

		replayed.Status,
	)
	require.Equal(t, 0, replayed.
		Attempts,
	)
}

func TestWebhookDelivery_ReplayWebhookDelivery_NotFound_EVT146(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, err := q.ReplayWebhookDeliveryScoped(ctx, scopedProject(testutil.ID("missing-project")), newID())
	require.Error(t, err)
}

func TestWebhookDelivery_ReplayWebhookDelivery_PreservesJobID(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-webhook-replay-job"))
	run := mustCreateRun(t, ctx, q, job)

	run.Status = domain.RunStateCompleted
	original, err := q.EnqueueRunWebhook(ctx, job, run, 3)
	require.NoError(t, err)

	replayed, err := q.ReplayWebhookDeliveryScoped(ctx, scopedProject(job.ProjectID), original.ID)
	require.NoError(t, err)
	require.Equal(t, original.
		JobID,
		replayed.JobID,
	)
}

// CountPendingWebhookDeliveries.

func TestWebhookDelivery_CountPendingWebhookDeliveries_HappyPath(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-webhook-count"))
	run := mustCreateRun(t, ctx, q, job)

	run.Status = domain.RunStateCompleted
	if _, err := q.EnqueueRunWebhook(ctx, job, run, 3); err != nil {
		require.Failf(t, "test failure",

			"EnqueueRunWebhook() error = %v", err)
	}

	count, err := q.CountPendingWebhookDeliveries(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(
		t,
		count,
		int64(1))
}

func TestWebhookDelivery_CountPendingWebhookDeliveries_Zero(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	count, err := q.CountPendingWebhookDeliveries(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 0, count)
}

func TestWebhookDelivery_CountPendingWebhookDeliveries_ExcludesDelivered(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-webhook-count-delivered"))
	run := mustCreateRun(t, ctx, q, job)

	run.Status = domain.RunStateCompleted
	delivery, err := q.EnqueueRunWebhook(ctx, job, run, 3)
	require.NoError(t, err)

	// Mark as delivered.
	now := time.Now().UTC()
	delivery.Status = domain.WebhookStatusDelivered
	delivery.DeliveredAt = &now
	require.NoError(t, q.UpdateWebhookDelivery(ctx,
		delivery))

	count, err := q.CountPendingWebhookDeliveries(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 0, count)
}
