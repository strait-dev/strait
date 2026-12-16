//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// A running workflow run counts as running, not queued, in every count of the run quotas: its slot names its
// workflow, not a job. Counted as queued, a project with running workflow runs reached max_queued_runs with
// nothing queued, and the children of their invokes waited for a place that never came.
func TestRunningWorkflowRunCountsAsRunningNotQueued(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	project := newID()
	run := mustLifecycleRun(t, ctx, project, "")
	mustClaimLifecycleRun(t, ctx, &run)
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO run_slots (run_id, project_id, environment_id, definition_id, queue_name)
		SELECT id, project_id, environment_id, definition_id, queue_name FROM runs WHERE id = $1`, run.id)
	require.NoError(t, err)

	queued, err := q.CountProjectQueuedRuns(ctx, project)
	require.NoError(t, err)
	assert.Zero(t, queued, "a running workflow run is not queued")
	executing, err := q.CountProjectActiveRuns(ctx, project)
	require.NoError(t, err)
	assert.Equal(t, 1, executing, "a running workflow run is running")
	counts, err := q.CountRunsByProjects(ctx, store.NewSystemScope("test"), []string{project})
	require.NoError(t, err)
	assert.Equal(t, store.ProjectRunCounts{Queued: 0, Executing: 1}, counts[project])
}
