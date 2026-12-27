//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// A version's steps are its own: editing the pipeline, which replaces the live
// step rows, changes nothing a run pinned to an earlier version reads.
func TestConform_PinnedPipelineVersionReadsItsOwnSteps(t *testing.T) {
	watchPipelines(t)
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
	pinned := wf.Version

	run := testutil.MustCreatePipelineRun(t, ctx, q, wf.ID, &testutil.PipelineRunOpts{ProjectID: new(projectID)})
	for _, s := range first {
		testutil.MustCreatePipelineStepRun(t, ctx, q, run.ID, s.ID, &testutil.PipelineStepRunOpts{StepRef: new(s.StepRef)})
	}

	// The edit the API makes: the new steps are the next version.
	next := []domain.PipelineStep{{JobID: job.ID, StepRef: "build"}}
	t.Run("PIPE-022 a pipeline that has run can have its steps replaced", func(t *testing.T) {
		require.NoError(t, q.PublishPipeline(ctx, wf, next))
		require.Greater(t, wf.Version, pinned)
	})
	replaced := next[0]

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

// A version gives back every field of a step as it was written. The test fills each field, so a field added to
// the step and left out of what is stored fails it.
func TestPipelineVersionDefinition_PIPE028(t *testing.T) {
	watchPipelines(t)
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	projectID := newID()
	wf := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: new(projectID)})
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})

	child := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: new(projectID)})

	t.Run("PIPE-028 every field of a step reads back as it was written", func(t *testing.T) {
		whole := domain.PipelineStep{JobID: job.ID, SubPipelineID: child.ID, CompensationJobID: job.ID, StepType: domain.PipelineStepTypeJob}
		fields := reflect.ValueOf(&whole).Elem()
		for i := range fields.NumField() {
			field, name := fields.Field(i), fields.Type().Field(i).Name
			if !field.IsZero() {
				continue
			}
			switch value := field.Addr().Interface().(type) {
			case *json.RawMessage:
				*value = json.RawMessage(`{"of": "` + name + `"}`)
			case *[]string:
				*value = []string{name}
			case *time.Time:
				*value = time.Date(2026, time.March, 4, 5, 6, 7, 0, time.UTC)
			default:
				switch field.Kind() {
				case reflect.String:
					field.SetString(name)
				case reflect.Int, reflect.Int64:
					field.SetInt(int64(i + 1))
				default:
					t.Fatalf("fill the field %s of a kind this test does not know", name)
				}
			}
		}
		steps := []domain.PipelineStep{whole}
		require.NoError(t, q.PublishPipeline(ctx, wf, steps))

		got, err := q.ListStepsByPipelineVersion(ctx, wf.ID, wf.Version)
		require.NoError(t, err)
		assert.Empty(t, cmp.Diff(steps, got), "the publish returns what it stored")
		// The store gives a step its id, its pipeline and its time; the rest is the author's.
		whole.ID, whole.PipelineID, whole.CreatedAt = steps[0].ID, steps[0].PipelineID, steps[0].CreatedAt
		assert.Empty(t, cmp.Diff([]domain.PipelineStep{whole}, got))
	})

	t.Run("PIPE-028 a version with no steps reads as empty", func(t *testing.T) {
		require.NoError(t, q.PublishPipeline(ctx, wf, nil))
		got, err := q.ListStepsByPipelineVersion(ctx, wf.ID, wf.Version)
		require.NoError(t, err)
		assert.NotNil(t, got)
		assert.Empty(t, got)
	})

	t.Run("PIPE-028 a definition that is not a list of steps is an error", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO pipeline_versions (id, project_id, pipeline_id, version, definition)
			SELECT $1, project_id, pipeline_id, 9000, jsonb_set(definition, '{steps}', '"broken"')
			FROM pipeline_versions WHERE pipeline_id = $2 AND version = $3`, newID(), wf.ID, wf.Version)
		require.NoError(t, err)
		_, err = q.ListStepsByPipelineVersion(ctx, wf.ID, 9000)
		require.ErrorContains(t, err, "list pipeline steps")
	})
}

// A step that sets no delay is stored without one, so its runs retry with the delays of the job.
func TestPIPE099_AStepWithoutABackoffKeepsTheDelaysOfItsJob(t *testing.T) {
	ctx := t.Context()
	mustClean(t, ctx)
	q := mustStore(t)
	projectID := newID()
	pipeline := testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: new(projectID)})
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: new(projectID)})
	require.NoError(t, q.PublishPipeline(ctx, pipeline, []domain.PipelineStep{
		{JobID: job.ID, StepRef: "plain"},
		{JobID: job.ID, StepRef: "own", RetryBackoff: domain.RetryBackoffFixed},
	}))

	steps, err := q.ListStepsByPipelineVersion(ctx, pipeline.ID, pipeline.Version)
	require.NoError(t, err)
	rules := domain.RetryPolicy{Backoff: domain.RetryBackoffCustom, DelaysSecs: []int{7, 70}}
	got := lo.SliceToMap(steps, func(step domain.PipelineStep) (string, domain.RetryPolicy) { return step.StepRef, rules.ForStep(&step) })
	assert.Equal(t, map[string]domain.RetryPolicy{"plain": rules, "own": {Backoff: domain.RetryBackoffFixed}}, got)
}
