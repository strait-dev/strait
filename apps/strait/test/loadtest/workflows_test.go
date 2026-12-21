//go:build loadtest && integration

package loadtest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/workflowclient"
)

// seedWorkflow registers a code-first workflow in the project and returns its id. The endpoint is never
// called: the route group's load is the API's, and the runs it triggers stay queued.
func seedWorkflow(t *testing.T, projectID string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"protocol": workflowclient.Version, "code_version": "v1", "url": "https://example.com/workflow-" + newID(),
		"signing_secret": "loadtest-workflow-signing-secret-0123456789",
		"workflows":      []map[string]any{{"slug": "load-012", "timeout_ms": 20_000}},
		"sdk":            map[string]any{"name": "loadtest", "version": "1"},
	})
	require.NoError(t, err)
	status, raw := send(t, http.MethodPost, "/v2/workflows/register", string(body), http.Header{"X-Project-Id": []string{projectID}})
	require.Less(t, status, http.StatusMultipleChoices, string(raw))
	var out struct {
		Workflows []struct {
			WorkflowID string `json:"workflow_id"`
		} `json:"workflows"`
	}
	require.NoError(t, json.Unmarshal(raw, &out), string(raw))
	require.Len(t, out.Workflows, 1, string(raw))
	return out.Workflows[0].WorkflowID
}

// TestWorkflows_GetWorkflow is the workflows group of LOAD-012: reads of one registered workflow.
func TestWorkflows_GetWorkflow(t *testing.T) {
	projectID := newProject(t)
	workflowID := seedWorkflow(t, projectID)
	tgt := newTargeter(http.MethodGet, "/v2/workflows/"+workflowID, nil)

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "get-workflow", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "get-workflow", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}

// TestWorkflows_TriggerWorkflow is the workflows group of LOAD-012: triggers of one registered workflow.
func TestWorkflows_TriggerWorkflow(t *testing.T) {
	projectID := newProject(t)
	workflowID := seedWorkflow(t, projectID)
	var n atomic.Int64
	tgt := newTargeter(http.MethodPost, "/v2/workflows/"+workflowID+"/trigger", func() []byte {
		return fmt.Appendf(nil, `{"payload":{"i":%d}}`, n.Add(1))
	})

	t.Run("baseline", func(t *testing.T) {
		m := runBaseline(t, "trigger-workflow", tgt)
		assertLatencySLA(t, m)
		assertSuccessRate(t, m, 0.99)
	})
	t.Run("stress", func(t *testing.T) {
		m := runStress(t, "trigger-workflow", tgt)
		assertAdmittedSuccessRate(t, m, 0.95)
		assertNoServerErrors(t, m)
	})
}
