//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A version's steps are its own: editing the pipeline, which replaces the live
// step rows, changes nothing a run pinned to an earlier version reads.
func TestPinnedPipelineVersionReadsItsOwnSteps(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	projectID := newID()

	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: new(projectID)})
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
	step := func(ref string) *domain.PipelineStep {
		return testutil.MustCreatePipelineStep(t, ctx, q, wf.ID, &testutil.PipelineStepOpts{JobID: new(job.ID), StepRef: new(ref)})
	}
	first := []*domain.PipelineStep{step("build"), step("publish")}
	require.NoError(t, q.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
	pinned := wf.Version

	run := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	for _, s := range first {
		testutil.MustCreatePipelineStepRun(t, ctx, q, run.ID, s.ID, &testutil.PipelineStepRunOpts{StepRef: new(s.StepRef)})
	}

	// The edit the API makes: replace the live rows and save the next version.
	require.NoError(t, q.UpdatePipeline(ctx, wf))
	require.Greater(t, wf.Version, pinned)
	t.Run("PIPE-022 a pipeline that has run can have its steps replaced", func(t *testing.T) {
		require.NoError(t, q.DeleteStepsByPipeline(ctx, wf.ID))
	})
	replaced := step("build")
	require.NoError(t, q.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))

	refs := func(steps []domain.PipelineStep) []string {
		return lo.Map(steps, func(s domain.PipelineStep, _ int) string { return s.StepRef })
	}
	ids := func(steps []domain.PipelineStep) []string {
		return lo.Map(steps, func(s domain.PipelineStep, _ int) string { return s.ID })
	}

	t.Run("PIPE-054 the pinned version keeps a step the edit removed", func(t *testing.T) {
		steps, err := q.ListStepsByPipelineVersion(ctx, wf.ID, pinned)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"build", "publish"}, refs(steps))
		assert.ElementsMatch(t, []string{first[0].ID, first[1].ID}, ids(steps), "the ids its step runs name")
	})

	t.Run("PIPE-054 the new version holds only its own steps", func(t *testing.T) {
		steps, err := q.ListStepsByPipelineVersion(ctx, wf.ID, wf.Version)
		require.NoError(t, err)
		assert.Equal(t, []string{"build"}, refs(steps))
		assert.Equal(t, []string{replaced.ID}, ids(steps))
	})

	t.Run("PIPE-054 a run can be started on the earlier version", func(t *testing.T) {
		steps, err := q.ListStepsByPipelineVersion(ctx, wf.ID, pinned)
		require.NoError(t, err)
		again := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
		for _, s := range steps {
			testutil.MustCreatePipelineStepRun(t, ctx, q, again.ID, s.ID, &testutil.PipelineStepRunOpts{StepRef: new(s.StepRef)})
		}
	})
}
