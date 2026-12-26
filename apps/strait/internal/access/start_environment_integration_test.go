//go:build integration

package access_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/testutil"
)

// The check reads the stored steps the engine runs from, so it sees the
// compensation and sub-pipeline references of a version, and the real
// not-found answers.
func TestStoredStartEnvironment_ACC154_ACC159(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, scope := f.project(t, "org-start-env")

	environment := func(slug string) string {
		env := &domain.Environment{ProjectID: project.ID, Name: slug, Slug: slug}
		require.NoError(t, f.q.CreateEnvironment(ctx, scope, env))
		return env.ID
	}
	here, there := environment("start-here"), environment("start-there")

	job := func(slug, environmentID string) string {
		j := &domain.Job{
			ProjectID: project.ID, Name: slug, Slug: slug, EnvironmentID: environmentID,
			EndpointURL: "https://example.com/run", Enabled: true,
		}
		require.NoError(t, f.q.CreateJob(ctx, j))
		return j.ID
	}
	local, remote := job("local", here), job("remote", there)

	pipeline := func(slug string, step domain.PipelineStep) string {
		wf := &domain.Pipeline{ProjectID: project.ID, Name: slug, Slug: slug, Enabled: true, Version: 1}
		require.NoError(t, f.q.CreatePipeline(ctx, wf))
		step.PipelineID, step.StepRef, step.DependsOn = wf.ID, "run", []string{}
		require.NoError(t, testutil.AddPipelineStep(ctx, f.q, &step))
		return wf.ID
	}
	inside := pipeline("inside", domain.PipelineStep{JobID: local})
	outside := pipeline("outside", domain.PipelineStep{JobID: remote})
	compensates := pipeline("compensates", domain.PipelineStep{JobID: local, CompensationJobID: remote})
	nests := pipeline("nests", domain.PipelineStep{StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: outside})

	targets := access.StartTargets{Store: f.q}
	key := access.Actor{Kind: access.KindAPIKey, ProjectID: project.ID, EnvironmentID: here}

	require.NoError(t, targets.CheckEnvironment(ctx, key, "job", local))
	require.NoError(t, targets.CheckEnvironment(ctx, key, "pipeline", inside))
	require.NoError(t, targets.CheckRunEnvironment(ctx, key, inside, 1))

	for name, id := range map[string]string{"another environment": outside, "compensation": compensates, "sub-pipeline": nests} {
		require.ErrorIs(t, targets.CheckEnvironment(ctx, key, "pipeline", id), access.ErrForbidden, name)
		require.ErrorIs(t, targets.CheckRunEnvironment(ctx, key, id, 1), access.ErrForbidden, name)
	}

	require.ErrorIs(t, targets.CheckEnvironment(ctx, key, "job", testutil.ID("no-such-job")), access.ErrForbidden)
	assert.ErrorIs(t, targets.CheckEnvironment(ctx, key, "pipeline", testutil.ID("no-such-pipeline")), access.ErrForbidden)
}

// The batch check of many runs evaluates the same stored rules and returns the
// same refusal per run as the single-run check.
func TestStoredStartEnvironmentBatchMatchesSingleChecks(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, scope := f.project(t, "org-start-env-batch")
	environment := func(slug string) string {
		env := &domain.Environment{ProjectID: project.ID, Name: slug, Slug: slug}
		require.NoError(t, f.q.CreateEnvironment(ctx, scope, env))
		return env.ID
	}
	here, there := environment("batch-here"), environment("batch-there")
	job := func(slug, environmentID string) string {
		j := &domain.Job{
			ProjectID: project.ID, Name: slug, Slug: slug, EnvironmentID: environmentID,
			EndpointURL: "https://example.com/run", Enabled: true,
		}
		require.NoError(t, f.q.CreateJob(ctx, j))
		return j.ID
	}
	local, remote := job("batch-local", here), job("batch-remote", there)
	pipeline := func(slug string, step domain.PipelineStep) string {
		wf := &domain.Pipeline{ProjectID: project.ID, Name: slug, Slug: slug, Enabled: true, Version: 1}
		require.NoError(t, f.q.CreatePipeline(ctx, wf))
		step.PipelineID, step.StepRef, step.DependsOn = wf.ID, "run", []string{}
		require.NoError(t, testutil.AddPipelineStep(ctx, f.q, &step))
		return wf.ID
	}
	inside := pipeline("batch-inside", domain.PipelineStep{JobID: local})
	outside := pipeline("batch-outside", domain.PipelineStep{JobID: remote})
	compensates := pipeline("batch-compensates", domain.PipelineStep{JobID: local, CompensationJobID: remote})
	nests := pipeline("batch-nests", domain.PipelineStep{StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: outside})

	runs := []*domain.PipelineRun{
		{PipelineID: inside, PipelineVersion: 1, ProjectID: project.ID, EnvironmentID: here},
		{PipelineID: outside, PipelineVersion: 1, ProjectID: project.ID, EnvironmentID: here},
		{PipelineID: compensates, PipelineVersion: 1, ProjectID: project.ID, EnvironmentID: here},
		{PipelineID: nests, PipelineVersion: 1, ProjectID: project.ID, EnvironmentID: here},
		{PipelineID: inside, PipelineVersion: 1, ProjectID: project.ID, EnvironmentID: there},
		{PipelineID: testutil.ID("no-such-pipeline"), PipelineVersion: 1, ProjectID: project.ID, EnvironmentID: here},
		{PipelineID: inside, PipelineVersion: 1, ProjectID: project.ID, EnvironmentID: here},
	}
	targets := access.StartTargets{Store: f.q}
	key := access.Actor{Kind: access.KindAPIKey, ProjectID: project.ID, EnvironmentID: here}
	want := make([]error, len(runs))
	for i, run := range runs {
		want[i] = targets.CheckPipelineRun(ctx, key, run)
	}
	got := targets.CheckPipelineRuns(ctx, scope, key, runs)
	for i := range runs {
		if want[i] == nil {
			assert.NoError(t, got[i], "run %d", i)
			continue
		}
		require.Error(t, got[i], "run %d", i)
		assert.ErrorIs(t, got[i], access.ErrForbidden, "run %d", i)
		assert.Equal(t, want[i].Error(), got[i].Error(), "run %d", i)
	}
}
