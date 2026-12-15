//go:build integration

package store_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

func TestIntegration_ListStepsByPipeline_ReturnsMoreThanFiveHundredSteps(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-large-pipeline-" + newID())
	require.NoError(t, q.SetProjectContext(ctx,
		projectID,
	))

	name := "large pipeline"
	slug := "large-pipeline-" + newID()
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{
		ProjectID: &projectID,
		Name:      &name,
		Slug:      &slug,
	})
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID})

	const stepCount = 501
	for i := range stepCount {
		stepRef := fmt.Sprintf("step-%03d", i)
		testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{
			JobID:   &job.ID,
			StepRef: &stepRef,
		})
	}

	steps, err := q.ListStepsByPipeline(ctx, wf.ID)
	require.NoError(t, err)
	require.Len(t, steps, stepCount)
}
