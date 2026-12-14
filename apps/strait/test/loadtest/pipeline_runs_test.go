//go:build loadtest && integration

package loadtest

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/domain"
)

func TestPipelineRuns_Get(t *testing.T) {
	projectID := newProject(t)
	pipelineRunID := seedPipelineRun(t, projectID)

	tgt := newTargeter("GET", "/v1/pipeline-runs/"+pipelineRunID+"/", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "get-pipeline-run", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "get-pipeline-run", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "get-pipeline-run", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelineRuns_ListSteps(t *testing.T) {
	projectID := newProject(t)
	pipelineRunID := seedPipelineRun(t, projectID)

	tgt := newTargeter("GET", "/v1/pipeline-runs/"+pipelineRunID+"/steps", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-pipeline-run-steps", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-pipeline-run-steps", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-pipeline-run-steps", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelineRuns_GetLabels(t *testing.T) {
	projectID := newProject(t)
	pipelineRunID := seedPipelineRun(t, projectID)

	tgt := newTargeter("GET", "/v1/pipeline-runs/"+pipelineRunID+"/labels", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "get-pipeline-run-labels", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "get-pipeline-run-labels", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "get-pipeline-run-labels", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelineRuns_Cancel(t *testing.T) {
	projectID := newProject(t)
	pipelineRunIDs := make([]string, baselineRequests())
	for i := range pipelineRunIDs {
		pipelineRunIDs[i] = seedPipelineRun(t, projectID)
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		pos := i % int64(len(pipelineRunIDs))
		tgt.Method = "DELETE"
		tgt.URL = baseURL + "/v1/pipeline-runs/" + pipelineRunIDs[pos] + "/"
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "cancel-pipeline-run", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "cancel-pipeline-run", tgt)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "cancel-pipeline-run", tgt)
		assertNoServerErrors(t, m)
	})
}

func TestPipelineRuns_PauseResume(t *testing.T) {
	projectID := newProject(t)
	pipelineRunIDs := make([]string, 1000)
	for i := range 1000 {
		pipelineRunIDs[i] = seedPipelineRun(t, projectID)
	}

	ctx := context.Background()
	for _, pipelineRunID := range pipelineRunIDs {
		run, err := testStore.GetPipelineRun(ctx, pipelineRunID)
		require.NoError(t,

			err)

		if run.Status == domain.WfStatusPending {
			require.NoError(t,

				testStore.
					UpdatePipelineRunStatus(ctx, pipelineRunID,
						domain.
							WfStatusPending,

						domain.WfStatusRunning,

						nil))
		}
	}

	var pauseIdx atomic.Int64
	pauseTargeter := func(tgt *vegeta.Target) error {
		i := pauseIdx.Add(1) - 1
		pos := i % int64(len(pipelineRunIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v1/pipeline-runs/" + pipelineRunIDs[pos] + "/pause"
		tgt.Header = internalHeader()
		return nil
	}

	var resumeIdx atomic.Int64
	resumeTargeter := func(tgt *vegeta.Target) error {
		i := resumeIdx.Add(1) - 1
		pos := i % int64(len(pipelineRunIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v1/pipeline-runs/" + pipelineRunIDs[pos] + "/resume"
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		pauseMetrics := runBaseline(t, "pause-pipeline-run", pauseTargeter, withRate(50), withDuration(2*time.Second))
		assertSuccessRate(t, pauseMetrics, 0.95)
		assertNoServerErrors(t, pauseMetrics)

		resumeMetrics := runBaseline(t, "resume-pipeline-run", resumeTargeter, withRate(50), withDuration(2*time.Second))
		assertStatusCodes(t, resumeMetrics, "200", "400", "429", "503")
	})
	t.Run("stress", func(t *testing.T) {
		pauseMetrics := runStress(t, "pause-pipeline-run", pauseTargeter, withRate(200), withWorkers(20), withDuration(3*time.Second))
		assertAdmittedSuccessRate(t, pauseMetrics, 0.80)
		assertNoServerErrors(t, pauseMetrics)

		resumeMetrics := runStress(t, "resume-pipeline-run", resumeTargeter, withRate(200), withWorkers(20), withDuration(3*time.Second))
		assertStatusCodes(t, resumeMetrics, "200", "400", "429", "503")
	})
	t.Run("spike", func(t *testing.T) {
		pauseMetrics := runSpike(t, "pause-pipeline-run", pauseTargeter, withWorkers(20), withDuration(3*time.Second))
		assertAdmittedSuccessRate(t, pauseMetrics, 0.80)
		assertNoServerErrors(t, pauseMetrics)

		resumeMetrics := runSpike(t, "resume-pipeline-run", resumeTargeter, withWorkers(20), withDuration(3*time.Second))
		assertStatusCodes(t, resumeMetrics, "200", "400", "429", "503")
	})
}
