//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The lists of a project's workflows, workflow runs and dead letters hold the project of the
// caller. The rows of another project are not listed, and a call without a project is refused.
func TestScopedProjectListsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	projectID := owner.ProjectID()

	wf := testutil.MustCreateWorkflow(t, ctx, q, &testutil.WorkflowOpts{ProjectID: &projectID})
	running := domain.WfStatusRunning
	wfRun := testutil.MustCreateWorkflowRun(t, ctx, q, wf.ID, &testutil.WorkflowRunOpts{
		ProjectID: &projectID, Status: &running,
	})
	_, err := testDB.Pool.Exec(ctx, `UPDATE workflows SET tags = '{"team":"core"}'::jsonb WHERE id = $1`, wf.ID)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `UPDATE workflow_runs SET tags = '{"team":"core"}'::jsonb WHERE id = $1`, wfRun.ID)
	require.NoError(t, err)

	job := baseJob(newID(), projectID)
	require.NoError(t, q.CreateJob(ctx, job))
	dead := mustCreateRun(t, ctx, q, job)
	require.NoError(t, q.UpdateRunStatus(ctx, dead.ID, domain.RunStateQueued, domain.RunStateRunning, nil))
	require.NoError(t, q.UpdateRunStatus(ctx, dead.ID, domain.RunStateRunning, domain.RunStateDeadLetter,
		map[string]any{"failure_reason": domain.FailureReasonJobError}))

	reads := []struct {
		name  string
		count func(scope store.ProjectScope) (int, error)
	}{
		{"ListWorkflowsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListWorkflowsScoped(ctx, scope, 10, nil)
			return len(rows), err
		}},
		{"ListWorkflowsByTagScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListWorkflowsByTagScoped(ctx, scope, "team", "core", 10, nil)
			return len(rows), err
		}},
		{"ListWorkflowRunsByProjectScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListWorkflowRunsByProjectScoped(ctx, scope, nil, 10, nil)
			return len(rows), err
		}},
		{"ListWorkflowRunsByTagScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListWorkflowRunsByTagScoped(ctx, scope, "team", "core", 10, nil)
			return len(rows), err
		}},
		{"ListDeadLetterRunsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListDeadLetterRunsScoped(ctx, scope, 10, nil)
			return len(rows), err
		}},
		{"ListDeadLetterRunsFilteredScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListDeadLetterRunsFilteredScoped(ctx, scope, nil, nil, 10, nil)
			return len(rows), err
		}},
	}
	for _, read := range reads {
		t.Run("DB-004 the owner lists its rows: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Equal(t, 1, n)
		})
		t.Run("DB-004 another project lists nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(other)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.count(store.ProjectScope{})
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}
}
