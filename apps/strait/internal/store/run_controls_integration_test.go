//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The lock of a cancel covers what the cancel reaches: below a workflow run the runs of every project, below a job run
// those of its own project only.
func TestRUNS480_TheLockOfACancelCoversWhatItReaches(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	own := mustCreateJob(t, ctx, q, testutil.ID("project-lock-trees"))
	other := mustCreateJob(t, ctx, q, testutil.ID("project-lock-trees-other"))
	var all []string
	newRun := func(job *domain.Job, state domain.RunStateName, parent string) string {
		run := baseRun(job, newID())
		run.Status, run.ParentRunID = state, parent
		require.NoError(t, q.CreateRun(ctx, run))
		all = append(all, run.ID)
		return run.ID
	}
	tree := func(workflow bool) (root, foreign, below, ended string) {
		root = newRun(own, domain.RunStateRunning, "")
		if workflow {
			_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET kind = 'workflow' WHERE id = $1`, root)
			require.NoError(t, err)
		}
		foreign = newRun(other, domain.RunStateRunning, root)
		below = newRun(other, domain.RunStateQueued, foreign)
		return root, foreign, below, newRun(own, domain.RunStateCompleted, root)
	}
	locked := func(ids ...string) []string {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		require.NoError(t, store.New(tx).LockRunTreesToCancel(ctx, scopedProject(own.ProjectID), ids))
		var held []string
		for _, id := range all {
			if _, err := testDB.Pool.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE NOWAIT`, id); err != nil {
				require.ErrorContains(t, err, "55P03")
				held = append(held, id)
			}
		}
		return held
	}

	workflow, foreign, below, _ := tree(true)
	assert.ElementsMatch(t, []string{workflow, foreign, below}, locked(workflow))
	job, _, _, _ := tree(false)
	assert.Equal(t, []string{job}, locked(job))
	assert.Empty(t, locked(foreign), "a run of another project is no root")
}

// The cancel of a workflow run says whose jobs it ended below it, for the runs that wait for one of them.
func TestRUNS485_AWorkflowCancelNamesTheJobsItEnded(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-cancel-jobs"))
	scope := scopedProject(job.ProjectID)
	root, child := baseRun(job, newID()), baseRun(job, newID())
	root.Status, child.ParentRunID = domain.RunStateRunning, root.ID
	require.NoError(t, q.CreateRun(ctx, root))
	require.NoError(t, q.CreateRun(ctx, child))
	_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET kind = 'workflow' WHERE id = $1`, root.ID)
	require.NoError(t, err)

	control, jobs, err := q.CancelWorkflowRunTree(ctx, scope, root.ID, "stop", time.Now())
	require.NoError(t, err)
	assert.EqualValues(t, 1, control.Children)
	assert.Equal(t, []string{job.ID}, jobs)

	control, jobs, err = q.CancelWorkflowRunTree(ctx, scope, root.ID, "stop", time.Now())
	require.NoError(t, err)
	assert.False(t, control.Changed)
	assert.Empty(t, jobs)
}

// The first replay of a run is found by the caller that reaches the run, and by no other.
func TestREST580_TheFirstReplayOfARunIsFoundInItsScope(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	project := testutil.ID("project-first-replay")
	first, second := environmentPair(t, q, project)
	job, err := q.GetJob(ctx, jobInEnvironment(t, q, project, first))
	require.NoError(t, err)
	original := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, original))
	found := func(scope store.TenantScope) string {
		id, err := q.FirstReplayOf(ctx, scope, original.ID)
		require.NoError(t, err)
		return id
	}
	assert.Empty(t, found(scopedProject(project)))

	var replays []string
	for range 2 {
		replay := baseRun(job, domain.NewIDString())
		replay.ReplayOfRunID = original.ID
		require.NoError(t, q.CreateRun(ctx, replay))
		replays = append(replays, replay.ID)
	}
	assert.Equal(t, replays[0], found(scopedProject(project)))
	assert.Equal(t, replays[0], found(scopedProjectEnvironment(t, project, first)))
	assert.Empty(t, found(scopedProjectEnvironment(t, project, second)))
	assert.Empty(t, found(scopedProject(newID())))
}
