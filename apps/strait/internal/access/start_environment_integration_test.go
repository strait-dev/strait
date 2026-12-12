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
// compensation and sub-workflow references of a version, and the real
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

	workflow := func(slug string, step domain.WorkflowStep) string {
		wf := &domain.Workflow{ProjectID: project.ID, Name: slug, Slug: slug, Enabled: true, Version: 1}
		require.NoError(t, f.q.CreateWorkflow(ctx, wf))
		step.WorkflowID, step.StepRef, step.DependsOn = wf.ID, "run", []string{}
		require.NoError(t, f.q.CreateWorkflowStep(ctx, &step))
		require.NoError(t, f.q.CreateWorkflowVersionSnapshot(ctx, wf.ID, 1))
		return wf.ID
	}
	inside := workflow("inside", domain.WorkflowStep{JobID: local})
	outside := workflow("outside", domain.WorkflowStep{JobID: remote})
	compensates := workflow("compensates", domain.WorkflowStep{JobID: local, CompensationJobID: remote})
	nests := workflow("nests", domain.WorkflowStep{StepType: domain.WorkflowStepTypeSubWorkflow, SubWorkflowID: outside})

	targets := access.StartTargets{Store: f.q}
	key := access.Actor{Kind: access.KindAPIKey, ProjectID: project.ID, EnvironmentID: here}

	require.NoError(t, targets.CheckEnvironment(ctx, key, "job", local))
	require.NoError(t, targets.CheckEnvironment(ctx, key, "workflow", inside))
	require.NoError(t, targets.CheckRunEnvironment(ctx, key, inside, 1))

	for name, id := range map[string]string{"another environment": outside, "compensation": compensates, "sub-workflow": nests} {
		require.ErrorIs(t, targets.CheckEnvironment(ctx, key, "workflow", id), access.ErrForbidden, name)
		require.ErrorIs(t, targets.CheckRunEnvironment(ctx, key, id, 1), access.ErrForbidden, name)
	}
	chain := func(job domain.Job) error {
		job.ProjectID = project.ID
		return targets.CheckChainEnvironment(ctx, key, &job)
	}
	require.NoError(t, chain(domain.Job{OnCompleteTriggerJob: "local", OnFailureTriggerWorkflow: "inside"}))
	require.ErrorIs(t, chain(domain.Job{OnCompleteTriggerJob: "remote"}), access.ErrForbidden)
	require.ErrorIs(t, chain(domain.Job{OnCompleteTriggerWorkflow: "outside"}), access.ErrForbidden)
	require.ErrorIs(t, chain(domain.Job{OnFailureTriggerJob: "no-such-slug"}), access.ErrForbidden)
	require.ErrorIs(t, chain(domain.Job{OnFailureTriggerWorkflow: "no-such-slug"}), access.ErrForbidden)

	require.ErrorIs(t, targets.CheckEnvironment(ctx, key, "job", testutil.ID("no-such-job")), access.ErrForbidden)
	assert.ErrorIs(t, targets.CheckEnvironment(ctx, key, "workflow", testutil.ID("no-such-workflow")), access.ErrForbidden)
}
