//go:build loadtest && integration

package loadtest

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/domain"
)

func TestRuns_ListRuns(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	seedManyRuns(t, jobID, 50)

	tgt := newTargeter("GET", "/v2/runs/?project_id="+projectID+"&limit=50", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-runs", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-runs", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-runs", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_ListRunsByStatus(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	seedManyRuns(t, jobID, 30)

	tgt := newTargeter("GET", "/v2/runs/?project_id="+projectID+"&status=queued", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-runs-status", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-runs-status", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-runs-status", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_ListRunsPaginated(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	seedManyRuns(t, jobID, 50)

	tgt := newTargeter("GET", "/v2/runs/?project_id="+projectID+"&limit=10", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-runs-paginated", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-runs-paginated", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-runs-paginated", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_GetRun(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID := seedRun(t, jobID)

	tgt := newTargeter("GET", "/v2/runs/"+runID+"/", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "get-run", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "get-run", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "get-run", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_CancelRun(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runIDs := seedManyRuns(t, jobID, 200)

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		i %= int64(len(runIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/runs/" + runIDs[i] + "/cancel"
		tgt.Header = internalHeader()
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "cancel-run", tgt)
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "cancel-run", tgt)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "cancel-run", tgt)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_ReplayRun(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	failedIDs := make([]string, 50)
	for i := range 50 {
		failedIDs[i] = seedRunTerminal(t, jobID, domain.RunStateFailed)
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := idx.Add(1) - 1
		i %= int64(len(failedIDs))
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/runs/" + failedIDs[i] + "/replay"
		tgt.Header = internalHeader()
		tgt.Body = []byte(`{"from":"start"}`)
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "replay-run", tgt, withRate(30))
		assertSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "replay-run", tgt, withWorkers(20))
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "replay-run", tgt)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_ListDLQ(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	ctx := context.Background()

	for range 20 {
		id := seedRun(t, jobID)
		_ = testStore.UpdateRunStatus(ctx, id, domain.RunStateQueued, domain.RunStateRunning, map[string]any{
			"started_at": time.Now().UTC(),
		})
		_ = testStore.UpdateRunStatus(ctx, id, domain.RunStateRunning, domain.RunStateDeadLetter, map[string]any{
			"failure_reason": domain.FailureReasonJobError,
			"finished_at":    time.Now().UTC(),
			"error":          "max attempts exceeded",
		})
	}

	tgt := newTargeter("GET", "/v2/dead-letters?project_id="+projectID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-dlq", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-dlq", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-dlq", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_BulkCancel(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runIDs := seedManyRuns(t, jobID, 100)

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := int(idx.Add(1)-1) * 5
		if i+5 > len(runIDs) {
			i %= len(runIDs) - 4
		}
		var ids strings.Builder
		for j := range 5 {
			if j > 0 {
				ids.WriteString(",")
			}
			_, _ = fmt.Fprintf(&ids, `"%s"`, runIDs[i+j])
		}
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/runs/bulk-cancel"
		tgt.Header = internalHeader()
		tgt.Body = fmt.Appendf(nil, `{"run_ids":[%s]}`, ids.String())
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "bulk-cancel", tgt, withRate(20))
		assertSuccessRate(t, m, 0.80)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "bulk-cancel", tgt, withWorkers(10))
		assertNoServerErrors(t, m)
	})
}

func TestRuns_ListRunEvents(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	for i := range 10 {
		httpDo(t, "POST", "/v2/sdk/runs/"+runID+"/events", fmt.Sprintf(
			`{"events":[{"type":"log","level":"info","message":"Step %d done","data":{"step":%d}}]}`, i, i,
		), http.Header{"Authorization": []string{"Bearer " + runToken}})
	}

	tgt := newTargeter("GET", "/v2/runs/"+runID+"/events", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-run-events", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-run-events", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-run-events", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_ListChildRuns(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID := seedRun(t, jobID)

	tgt := newTargeter("GET", "/v2/runs?parent_run_id="+runID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-children", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-children", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-children", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_ListCheckpoints(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	for i := range 5 {
		httpDo(t, "POST", "/v2/sdk/runs/"+runID+"/checkpoints", fmt.Sprintf(
			`{"state":{"step":%d,"progress":%.1f}}`, i, float64(i)*20.0,
		), http.Header{"Authorization": []string{"Bearer " + runToken}})
	}

	tgt := newTargeter("GET", "/v2/runs/"+runID+"/checkpoints", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-checkpoints", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-checkpoints", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-checkpoints", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_ListOutputs(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID, runToken := seedExecutingRun(t, jobID)

	for i := range 3 {
		httpDo(t, "POST", "/v2/sdk/runs/"+runID+"/outputs", fmt.Sprintf(
			`{"output_key":"result-%d","value":{"data":"output-%d"}}`, i, i,
		), http.Header{"Authorization": []string{"Bearer " + runToken}})
	}

	tgt := newTargeter("GET", "/v2/runs/"+runID+"/outputs", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-outputs", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-outputs", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-outputs", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_ListByMetadata(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)

	for range 10 {
		id, token := seedExecutingRun(t, jobID)
		httpDo(t, "POST", "/v2/sdk/runs/"+id+"/events",
			`{"events":[{"annotations":{"env":"prod","region":"us-east"}}]}`,
			http.Header{"Authorization": []string{"Bearer " + token}})
	}
	for range 5 {
		id, token := seedExecutingRun(t, jobID)
		httpDo(t, "POST", "/v2/sdk/runs/"+id+"/events",
			`{"events":[{"annotations":{"env":"staging"}}]}`,
			http.Header{"Authorization": []string{"Bearer " + token}})
	}

	tgt := newTargeter("GET", "/v2/runs/?project_id="+projectID+"&metadata_key=env&metadata_value=prod", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "list-by-metadata", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "list-by-metadata", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "list-by-metadata", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_DebugBundle(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID := seedRun(t, jobID)

	_, key := seedAPIKey(t, projectID, []string{"runs:read"})

	tgt := newBearerTargeter("GET", "/v2/runs/"+runID+"/debug-bundle", key, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "run-debug-bundle", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.70)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "run-debug-bundle", tgt)
		assertAdmittedSuccessRate(t, m, 0.60)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "run-debug-bundle", tgt)
		assertAdmittedSuccessRate(t, m, 0.50)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_SetDebugMode(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID := seedRun(t, jobID)

	tgt := newTargeter("PATCH", "/v2/runs/"+runID, func() []byte {
		return []byte(`{"debug_mode":true}`)
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "run-set-debug-mode", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "run-set-debug-mode", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "run-set-debug-mode", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_Lineage(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	runID := seedRun(t, jobID)

	tgt := newTargeter("GET", "/v2/runs/"+runID+"/lineage", nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "run-lineage", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "run-lineage", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "run-lineage", tgt)
		assertAdmittedSuccessRate(t, m, 0.90)
		assertNoServerErrors(t, m)
	})
}

func TestRuns_BulkDLQReplay(t *testing.T) {
	projectID := newProject(t)
	jobID := seedJob(t, projectID)
	ctx := context.Background()

	// The baseline replays five runs a request, twenty requests a second, and
	// each run once.
	deadLetterRunIDs := make([]string, 5*20*int(cfg.BaselineDuration/time.Second))
	for i := range deadLetterRunIDs {
		runID := seedRun(t, jobID)
		require.NoError(t,

			testStore.
				UpdateRunStatus(ctx,
					runID, domain.
						RunStateQueued,
					domain.
						RunStateRunning,
					map[string]any{"started_at": time.
						Now().UTC()}))
		require.NoError(t,

			testStore.
				UpdateRunStatus(ctx,
					runID, domain.
						RunStateRunning,
					domain.
						RunStateDeadLetter,

					map[string]any{"failure_reason": domain.FailureReasonJobError, "finished_at": time.Now().UTC(), "error": "dead letter for load test"}))

		deadLetterRunIDs[i] = runID
	}

	var idx atomic.Int64
	tgt := func(tgt *vegeta.Target) error {
		i := int(idx.Add(1)-1) * 5
		if i+5 > len(deadLetterRunIDs) {
			i %= len(deadLetterRunIDs) - 4
		}
		var runIDsJSON strings.Builder
		for j := range 5 {
			if j > 0 {
				runIDsJSON.WriteString(",")
			}
			_, _ = fmt.Fprintf(&runIDsJSON, `"%s"`, deadLetterRunIDs[i+j])
		}
		tgt.Method = "POST"
		tgt.URL = baseURL + "/v2/runs/bulk-replay"
		tgt.Header = internalHeader()
		tgt.Body = fmt.Appendf(nil, `{"run_ids":[%s],"from":"start"}`, runIDsJSON.String())
		return nil
	}

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "bulk-replay", tgt, withRate(20))
		assertSuccessRate(t, m, 0.70)
		assertNoServerErrors(t, m)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "bulk-replay", tgt, withWorkers(10))
		assertNoServerErrors(t, m)
	})
	t.Run("spike", func(t *testing.T) {
		m := runSpike(t, "bulk-replay", tgt)
		assertNoServerErrors(t, m)
	})
}
