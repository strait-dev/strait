//go:build integration

package rest

import (
	"net/http"
	"slices"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// TestRunsList_REST562 reads the one list of runs: a run of every kind is in it once, and each filter takes every kind.
func TestRunsList_REST562(t *testing.T) {
	k := newKindRuns(t)
	job, pipeline, workflow := k.run(t, domain.RunKindJob), k.run(t, domain.RunKindPipeline), k.run(t, domain.RunKindWorkflow)
	child := k.below(t, workflow)
	step := k.stepRun(t, pipeline)
	other := testutil.ID("run-kinds-other")
	require.NoError(t, k.admin.CreateProject(t.Context(), &domain.Project{ID: other, OrgID: "org-other", Name: "other"}))
	otherJob := testutil.MustCreateJob(t, t.Context(), k.admin, &testutil.JobOpts{ProjectID: &other})
	testutil.MustCreateRun(t, t.Context(), k.admin, otherJob, nil)

	reader := k.keyWith(t, "", domain.PermissionRunsRead)
	list := func(t *testing.T, query string) []RunSummary {
		t.Helper()
		return answered[Page[RunSummary]](t, k.bearer(http.MethodGet, "/v2/runs"+query, reader, ""), http.StatusOK).Data
	}
	ids := func(runs []RunSummary) []string {
		return lo.Map(runs, func(run RunSummary, _ int) string { return run.ID })
	}

	all := []string{job, pipeline, workflow, child, step}
	for query, want := range map[string][]string{
		"":                              all,
		"?kind=job":                     {job, child, step},
		"?kind=pipeline":                {pipeline},
		"?kind=workflow":                {workflow},
		"?target_id=" + k.job.ID:        {job, child, step},
		"?target_id=" + k.pipeline:      {pipeline},
		"?target_id=" + k.workflow:      {workflow},
		"?parent_run_id=" + workflow:    {child},
		"?parent_run_id=" + pipeline:    {step},
		"?top_level=true":               {job, pipeline, workflow},
		"?status=running":               {pipeline},
		"?statuses=running&kind=job":    {},
		"?status=queued&top_level=true": {job, workflow},
	} {
		assert.ElementsMatch(t, want, ids(list(t, query)), "query %q", query)
	}

	for _, run := range list(t, "") {
		want := map[string]RunTarget{
			job: {Kind: domain.RunKindJob, ID: k.job.ID}, pipeline: {Kind: domain.RunKindPipeline, ID: k.pipeline},
			workflow: {Kind: domain.RunKindWorkflow, ID: k.workflow}, child: {Kind: domain.RunKindJob, ID: k.job.ID},
			step: {Kind: domain.RunKindJob, ID: k.job.ID},
		}[run.ID]
		assert.Equal(t, want, RunTarget{Kind: run.Target.Kind, ID: run.Target.ID})
		assert.Equal(t, want.Kind, run.Kind)
	}

	var paged []string
	for cursor, pages := "", 0; ; pages++ {
		require.Less(t, pages, 10, "the pages never end")
		page := answered[Page[RunSummary]](t, k.bearer(http.MethodGet, "/v2/runs?limit=2&cursor="+cursor, reader, ""), http.StatusOK)
		paged = append(paged, ids(page.Data)...)
		if !page.HasMore {
			break
		}
		cursor = *page.NextCursor
	}
	assert.Equal(t, ids(list(t, "")), paged, "the pages hold each run once, in the order of the whole list")
	slices.Sort(paged)
	assert.Len(t, slices.Compact(paged), len(all))

	jobsOnly := k.keyWith(t, "", domain.PermissionJobsRead, domain.PermissionPipelinesRead, domain.PermissionWorkflowsRead)
	assert.Equal(t, http.StatusForbidden, k.bearer(http.MethodGet, "/v2/runs", jobsOnly, "").Code)
}

// TestRunsList_REST562_APipelineRunWithTenSteps counts the runs of a pipeline whose steps all run at once.
func TestRunsList_REST562_APipelineRunWithTenSteps(t *testing.T) {
	k := newKindRuns(t)
	wide := testutil.MustCreatePipeline(t, t.Context(), k.admin, &testutil.PipelineOpts{ProjectID: &k.project})
	for i := range 10 {
		require.NoError(t, testutil.AddPipelineStep(t.Context(), k.admin, &domain.PipelineStep{
			PipelineID: wide.ID, StepRef: "step-" + string(rune('a'+i)), StepType: domain.PipelineStepTypeJob, JobID: k.job.ID,
		}))
	}
	runOf(t, k.post("/v2/pipelines/"+wide.ID+"/trigger", `{}`), http.StatusCreated)

	for query, want := range map[string]int{"": 11, "?top_level=true": 1} {
		page := answered[Page[RunSummary]](t, k.internal(http.MethodGet, "/v2/runs"+query, k.project, ""), http.StatusOK)
		assert.Len(t, page.Data, want, "query %q", query)
	}
}
