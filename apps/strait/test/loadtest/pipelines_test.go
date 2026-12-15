//go:build loadtest && integration

package loadtest

import (
	"fmt"
	"sync/atomic"
	"testing"

	vegeta "github.com/tsenart/vegeta/v12/lib"
)

func TestPipelines_CreatePipeline(t *testing.T) {
	projectID := newProject(t)

	tgt := newTargeter("POST", "/v1/pipelines/", func() []byte {
		slug := "wf-" + newID()
		return fmt.Appendf(nil,
			`{"project_id":"%s","name":"load-%s","slug":"%s","enabled":true}`,
			projectID, slug, slug,
		)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "create-pipeline", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "create-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "create-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_ListPipelines(t *testing.T) {
	projectID := newProject(t)
	for range 20 {
		seedPipeline(t, projectID)
	}

	tgt := newTargeter("GET", "/v1/pipelines/?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-pipelines", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-pipelines", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-pipelines", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_GetPipeline(t *testing.T) {
	projectID := newProject(t)
	wfID := seedPipeline(t, projectID)

	tgt := newTargeter("GET", "/v1/pipelines/"+wfID+"/", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "get-pipeline", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "get-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "get-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_UpdatePipeline(t *testing.T) {
	projectID := newProject(t)
	wfID := seedPipeline(t, projectID)

	var counter atomic.Int64
	tgt := newTargeter("PATCH", "/v1/pipelines/"+wfID+"/", func() []byte {
		n := counter.Add(1)
		return fmt.Appendf(nil, `{"name":"updated-wf-%d"}`, n)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "update-pipeline", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "update-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "update-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_DeletePipeline(t *testing.T) {
	projectID := newProject(t)

	wfIDs := make([]string, baselineRequests())
	for i := range wfIDs {
		wfIDs[i] = seedPipeline(t, projectID)
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		i %= int64(len(wfIDs))
		tgt.Method = "DELETE"
		tgt.URL = baseURL + "/v1/pipelines/" + wfIDs[i] + "/"
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "delete-pipeline", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "delete-pipeline", tgt)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_DryRun(t *testing.T) {
	projectID := newProject(t)
	wfID := seedPipeline(t, projectID)

	tgt := newTargeter("POST", "/v1/pipelines/"+wfID+"/dry-run", func() []byte {
		// No steps of its own: the dry run checks the stored ones.
		return []byte(`{"steps":[]}`)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "dry-run", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "dry-run", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "dry-run", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_Graph(t *testing.T) {
	projectID := newProject(t)
	wfID := seedPipeline(t, projectID)

	tgt := newTargeter("GET", "/v1/pipelines/"+wfID+"/graph", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "pipeline-graph", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "pipeline-graph", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "pipeline-graph", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_ClonePipeline(t *testing.T) {
	projectID := newProject(t)
	wfID := seedPipeline(t, projectID)

	tgt := newTargeter("POST", "/v1/pipelines/"+wfID+"/clone", func() []byte {
		slug := "clone-wf-" + newID()
		return fmt.Appendf(nil, `{"slug":"%s","name":"clone-%s"}`, slug, slug)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "clone-pipeline", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "clone-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "clone-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_ListVersions(t *testing.T) {
	projectID := newProject(t)
	wfID := seedPipeline(t, projectID)
	for i := range 5 {
		httpDo(t, "PATCH", "/v1/pipelines/"+wfID+"/", fmt.Sprintf(`{"name":"wf-v%d"}`, i+2), nil)
	}

	tgt := newTargeter("GET", "/v1/pipelines/"+wfID+"/versions", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-wf-versions", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-wf-versions", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-wf-versions", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_TriggerPipeline(t *testing.T) {
	projectID := newProject(t)
	wfID := seedPipeline(t, projectID)

	tgt := newTargeter("POST", "/v1/pipelines/"+wfID+"/trigger", func() []byte {
		return fmt.Appendf(nil, `{"payload":{"id":"%s"}}`, newID())
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "trigger-pipeline", tgt)
		assertSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "trigger-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "trigger-pipeline", tgt)
		assertAdmittedSuccessRate(t, m, 0.85)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_ListPipelineRuns(t *testing.T) {
	projectID := newProject(t)
	wfID := seedPipeline(t, projectID)
	for range 10 {
		httpDo(t, "POST", "/v1/pipelines/"+wfID+"/trigger",
			fmt.Sprintf(`{"payload":{"id":%q}}`, newID()), nil)
	}

	tgt := newTargeter("GET", "/v1/pipelines/"+wfID+"/runs", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-wf-runs", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-wf-runs", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-wf-runs", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestPipelines_ListPipelineRunsByProject(t *testing.T) {
	projectID := newProject(t)
	for range 3 {
		wfID := seedPipeline(t, projectID)
		for range 5 {
			httpDo(t, "POST", "/v1/pipelines/"+wfID+"/trigger",
				fmt.Sprintf(`{"payload":{"id":%q}}`, newID()), nil)
		}
	}

	tgt := newTargeter("GET", "/v1/pipeline-runs/?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-wf-runs-project", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-wf-runs-project", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-wf-runs-project", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}
