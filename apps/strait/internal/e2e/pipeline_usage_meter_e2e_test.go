//go:build integration

package e2e_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog/pipetrace"
)

// usageRunsOf is what the runs meter counted for a project, and the runs of each
// kind the project has.
func usageRunsOf(t *testing.T, projectID string) (metered, jobRuns, pipelineRuns int64) {
	t.Helper()
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(), `
		SELECT (SELECT COALESCE(sum(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'runs'),
		       (SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'job'),
		       (SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'pipeline')`,
		projectID).Scan(&metered, &jobRuns, &pipelineRuns))
	return metered, jobRuns, pipelineRuns
}

// The founder's decision of 2026-12-15: a pipeline run does not count on the
// usage meter, only the job runs of its steps do, each once, when it is created.
func TestPipelineRunUsageMeterE2E(t *testing.T) {
	t.Run("USE-001 a pipeline run counts nothing on the runs meter and each job run of its steps counts once", func(t *testing.T) {
		mustCleanWf(t)
		pipetrace.Watch(t, testEnv.DB.Pool)
		rig := newPipelineRig(t)
		projectID := testutil.ID("proj-use-001-" + newID())
		jobA := asString(t, wfCreateJob(t, rig.srv, projectID, "A", "use-001-a-"+newID()), "id")
		jobB := asString(t, wfCreateJob(t, rig.srv, projectID, "B", "use-001-b-"+newID()), "id")
		pipelineID := asString(t, wfCreatePipeline(t, rig.srv, projectID, "Metered", "use-001-"+newID(), []map[string]any{
			{"step_ref": "A", "job_id": jobA},
			{"step_ref": "B", "job_id": jobB},
			{"step_ref": "C", "job_id": jobA, "depends_on": []string{"A"}},
		}), "id")

		runID := asString(t, wfTriggerPipeline(t, rig.srv, pipelineID, projectID, nil, nil), "id")
		metered, jobRuns, pipelineRuns := usageRunsOf(t, projectID)
		assert.EqualValues(t, 1, pipelineRuns, "the trigger made one pipeline run")
		assert.EqualValues(t, 2, jobRuns, "the steps without a dependency started")
		assert.Equal(t, jobRuns, metered, "only the job runs are counted")

		// A step that starts later counts when its job run is created, and the end
		// of the pipeline run counts nothing.
		for _, ref := range []string{"A", "B", "C"} {
			rig.finishJobStep(t, runID, ref, domain.RunStateCompleted)
		}
		run, err := testStore.GetPipelineRun(context.Background(), runID)
		require.NoError(t, err)
		assert.Equal(t, domain.WfStatusCompleted, run.Status)
		metered, jobRuns, pipelineRuns = usageRunsOf(t, projectID)
		assert.EqualValues(t, 1, pipelineRuns)
		assert.EqualValues(t, 3, jobRuns)
		assert.Equal(t, jobRuns, metered, "only the job runs are counted")
	})
}
