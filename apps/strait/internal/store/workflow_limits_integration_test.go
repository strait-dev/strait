//go:build integration

package store_test

import (
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A project sets the limits of its workflow runs, and the engine reads them by themselves and with the quota.
func TestWorkflowLimitsOfAProject(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)
	project := &domain.Project{ID: newID(), OrgID: "org-" + newID(), Name: "limits"}
	require.NoError(t, q.CreateProject(ctx, project))
	scope := scopedProject(project.ID)
	read := func() domain.WorkflowLimits {
		limits, err := q.WorkflowRunLimits(ctx, scope)
		require.NoError(t, err)
		quota, err := q.GetProjectQuota(ctx, scope)
		require.NoError(t, err)
		assert.Equal(t, limits, quota.WorkflowLimits())
		return limits
	}
	assert.Equal(t, domain.WorkflowLimits{Steps: 1000, Branches: 200, Cleanup: 5 * time.Minute}, read())

	require.NoError(t, q.UpdateProjectSettings(ctx, scope, domain.ProjectSettingsPatch{WorkflowMaxSteps: lo.ToPtr(10000)}))
	assert.Equal(t, domain.WorkflowLimits{Steps: 10000, Branches: 200, Cleanup: 5 * time.Minute}, read())
	require.NoError(t, q.UpdateProjectSettings(ctx, scope, domain.ProjectSettingsPatch{
		WorkflowMaxBranches: lo.ToPtr(1000), WorkflowCleanupTimeoutSecs: lo.ToPtr(60),
	}))
	want := domain.WorkflowLimits{Steps: 10000, Branches: 1000, Cleanup: time.Minute}
	assert.Equal(t, want, read(), "an absent field stays")
	settings, err := q.GetProjectSettings(ctx, scope)
	require.NoError(t, err)
	assert.Equal(t, []int{10000, 1000, 60}, []int{settings.WorkflowMaxSteps, settings.WorkflowMaxBranches, settings.WorkflowCleanupTimeoutSecs})

	require.ErrorIs(t, q.UpdateProjectSettings(ctx, scope, domain.ProjectSettingsPatch{WorkflowMaxSteps: lo.ToPtr(10001)}), domain.ErrInvalidProjectSettings)
	assert.Equal(t, want, read())
	assert.Equal(t, domain.DefaultWorkflowLimits(), (*store.ProjectQuota)(nil).WorkflowLimits())
}

// The branches of a group are counted once each, at any depth, without those of other groups, runs and projects.
func TestWFL138_BranchesOfAWorkflowRunAreCountedByGroup(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)
	project, run, other := newID(), newID(), newID()
	for i, row := range []struct{ project, run, branch string }{
		{project, run, ""},
		{project, run, "pages:0:a"},
		{project, run, "pages:0:a"},
		{project, run, "pages:0:a/inner:1:x"},
		{project, run, "pages:0:b/inner:1:y"},
		{project, run, "pages:1:z"},
		{project, run, "pages_0:0:q"},
		{project, other, "pages:0:c"},
	} {
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state, result)
			VALUES ($1, gen_random_uuid(), $2, $3, 1, $4, 'work', 'run', 'completed', '1')`, row.run, row.project, i, row.branch)
		require.NoError(t, err)
	}
	groups := []string{"pages:0:", "pages:0:a/inner:1:", "pages:1:", "none:0:"}

	counts, err := q.CountWorkflowBranches(ctx, scopedProject(project), run, groups, nil)
	require.NoError(t, err)
	assert.Equal(t, []int{2, 1, 1, 0}, counts)
	counts, err = q.CountWorkflowBranches(ctx, scopedProject(project), run, groups, []string{"pages:0:a", "pages:1:z"})
	require.NoError(t, err)
	assert.Equal(t, []int{1, 1, 0, 0}, counts, "the branches the save names are left out")
	counts, err = q.CountWorkflowBranches(ctx, scopedProject(newID()), run, groups, nil)
	require.NoError(t, err)
	assert.Equal(t, []int{0, 0, 0, 0}, counts, "another project sees none")
}
