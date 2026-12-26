package bundle

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestExportBundle_EmptyJobs verifies exporting with no jobs produces empty job list.
func TestExportBundle_EmptyJobs(t *testing.T) {
	t.Parallel()

	b := mustExportBundle(t, "proj-1", nil, nil, nil, nil, nil, nil)

	require.NotNil(t, b)
	assert.Empty(t, b.Resources.Jobs)
	assert.Equal(t, Version, b.Version)
	assert.Equal(t, "proj-1", b.SourceProjectID)
}

// TestExportBundle_EmptyPipelines verifies exporting with jobs but no pipelines.
func TestExportBundle_EmptyPipelines(t *testing.T) {
	t.Parallel()

	jobs := []domain.Job{
		{ID: "j1", Slug: "test-job", Name: "Test", EndpointURL: "https://example.com"},
	}

	b := mustExportBundle(t, "proj-1", jobs, nil, nil, nil, nil, nil)

	require.Len(t, b.Resources.Jobs, 1)
	assert.Equal(t, "test-job", b.Resources.Jobs[0].Slug)
	assert.Empty(t, b.Resources.Pipelines)
}

// TestExportBundle_MissingSlugMapping verifies that a job ID not in the slug map
// fails the export with a typed error instead of writing an empty job slug.
func TestExportBundle_MissingSlugMapping(t *testing.T) {
	t.Parallel()

	pipelines := []domain.Pipeline{
		{ID: "wf1", Slug: "my-wf", Name: "Pipeline"},
	}
	steps := map[string][]domain.PipelineStep{
		"wf1": {
			{ID: "s1", PipelineID: "wf1", JobID: "missing-job-id", StepRef: "step-1"},
		},
	}

	b, err := ExportBundle("proj-1", nil, pipelines, steps, nil, map[string]string{}, nil)

	require.Nil(t, b)
	var missing *MissingJobSlugError
	require.ErrorAs(t, err, &missing)
	assert.Equal(t, "step-1", missing.StepRef)
}

// TestExportBundle_NilMaps_BUN004 verifies nil maps do not cause panics.
func TestExportBundle_NilMaps_BUN004(t *testing.T) {
	t.Parallel()

	jobs := []domain.Job{
		{ID: "j1", Slug: "job-1"},
	}
	pipelines := []domain.Pipeline{
		{ID: "wf1", Slug: "wf-1"},
	}

	// All maps are nil.
	b := mustExportBundle(t, "proj-1", jobs, pipelines, nil, nil, nil, nil)

	require.NotNil(t, b)
	require.Len(t, b.Resources.Jobs, 1)
	assert.Empty(t, b.Resources.Jobs[0].EnvironmentSlug)

	// Without its environment the job would move to the whole project.
	jobs[0].EnvironmentID = "env-1"
	_, err := ExportBundle("proj-1", jobs, pipelines, nil, nil, nil, nil)
	var missing *MissingReferenceError
	require.ErrorAs(t, err, &missing)
	assert.Equal(t, "environment_slug", missing.Field)
}

// TestExportBundle_LargeBundle_BUN016 verifies exporting 1000 jobs and 100 pipelines.
func TestExportBundle_LargeBundle_BUN016(t *testing.T) {
	t.Parallel()

	jobs := make([]domain.Job, 1000)
	jobIDToSlug := make(map[string]string, 1000)
	for i := range jobs {
		id := fmt.Sprintf("job-%d", i)
		slug := fmt.Sprintf("slug-%d", i)
		jobs[i] = domain.Job{ID: id, Slug: slug, Name: slug, EndpointURL: "https://example.com"}
		jobIDToSlug[id] = slug
	}

	pipelines := make([]domain.Pipeline, 100)
	steps := make(map[string][]domain.PipelineStep, 100)
	for i := range pipelines {
		wfID := fmt.Sprintf("wf-%d", i)
		pipelines[i] = domain.Pipeline{ID: wfID, Slug: fmt.Sprintf("wf-slug-%d", i), Name: fmt.Sprintf("WF %d", i)}
		steps[wfID] = []domain.PipelineStep{
			{ID: fmt.Sprintf("step-%d", i), PipelineID: wfID, JobID: fmt.Sprintf("job-%d", i%1000), StepRef: "s1"},
		}
	}

	b := mustExportBundle(t, "proj-1", jobs, pipelines, steps, nil, jobIDToSlug, nil)

	assert.Len(t, b.Resources.Jobs, 1000)
	require.Len(t, b.Resources.Pipelines, 100)

	// Verify step slug resolution for the first pipeline.
	require.Len(t, b.Resources.Pipelines[0].Steps, 1)
	assert.Equal(t, "slug-0", b.Resources.Pipelines[0].Steps[0].JobSlug)
}

// FuzzExportBundle_BUN017 fuzzes the number of jobs and pipelines passed to ExportBundle.
func FuzzExportBundle_BUN017(f *testing.F) {
	f.Add(0, 0)
	f.Add(1, 0)
	f.Add(0, 1)
	f.Add(5, 3)
	f.Add(50, 10)

	f.Fuzz(func(t *testing.T, numJobs, numPipelines int) {
		// Clamp to reasonable bounds.
		if numJobs < 0 {
			numJobs = 0
		}
		if numJobs > 200 {
			numJobs = 200
		}
		if numPipelines < 0 {
			numPipelines = 0
		}
		if numPipelines > 50 {
			numPipelines = 50
		}

		jobs := make([]domain.Job, numJobs)
		for i := range jobs {
			jobs[i] = domain.Job{
				ID:   fmt.Sprintf("j-%d", i),
				Slug: fmt.Sprintf("s-%d", i),
			}
		}

		pipelines := make([]domain.Pipeline, numPipelines)
		for i := range pipelines {
			pipelines[i] = domain.Pipeline{
				ID:   fmt.Sprintf("wf-%d", i),
				Slug: fmt.Sprintf("wfs-%d", i),
			}
		}

		b := mustExportBundle(t, "proj", jobs, pipelines, nil, nil, nil, nil)
		require.NotNil(t, b)
		assert.Len(t, b.Resources.Jobs, numJobs)
		assert.Len(t, b.Resources.Pipelines, numPipelines)
	})
}
