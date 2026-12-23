//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

// TestRunsKind_REST565 asks runs for what their kind does not have.
func TestRunsKind_REST565(t *testing.T) {
	k := newKindRuns(t)
	pipelineRun := k.run(t, domain.RunKindPipeline)
	type request struct{ method, path, body string }
	onlyPipelines := []request{
		{http.MethodGet, "/graph", ""},
		{http.MethodPost, "/undo", ""},
		{http.MethodGet, "/undo-plan", ""},
		{http.MethodGet, "/step-decisions", ""},
		{http.MethodGet, "/debug-view", ""},
		{http.MethodGet, "/compare?with_run_id=" + pipelineRun, ""},
		{http.MethodPost, "/steps/first/skip", `{"reason":"r"}`},
		{http.MethodPost, "/steps/first/force-complete", `{"result":{}}`},
		{http.MethodPost, "/replay", `{"from":"unfinished"}`},
		{http.MethodPost, "/replay", `{"from":"step","step":"first"}`},
	}
	onlyJobs := []request{
		{http.MethodPost, "/reschedule", `{"scheduled_at":"2099-01-01T00:00:00Z"}`},
		{http.MethodPost, "/replay", `{"from":"start","version":1}`},
		{http.MethodPost, "/replay", `{"from":"start","from_checkpoint":1}`},
	}
	onlyWorkflows := []request{
		{http.MethodGet, "/journal", ""},
		{http.MethodGet, "/values/" + domain.NewIDString(), ""},
	}
	for _, tc := range []struct {
		kind     domain.RunKind
		requests []request
	}{
		{domain.RunKindJob, append(onlyPipelines[:len(onlyPipelines):len(onlyPipelines)], onlyWorkflows...)},
		{domain.RunKindWorkflow, append(onlyPipelines[:len(onlyPipelines):len(onlyPipelines)], onlyJobs...)},
		{domain.RunKindPipeline, append(onlyJobs[:len(onlyJobs):len(onlyJobs)], onlyWorkflows...)},
	} {
		live, ended := k.run(t, tc.kind), k.ended(t, tc.kind, domain.RunStateCompleted)
		for _, req := range tc.requests {
			t.Run(string(tc.kind)+" "+req.method+" "+req.path+" "+req.body, func(t *testing.T) {
				before := k.digest(t)
				id := live
				if req.path == "/replay" {
					id = ended // A live run is refused for its status.
				}

				assertRefused(t, k.internal(req.method, "/v2/runs/"+id+req.path, k.project, req.body), http.StatusUnprocessableEntity, ErrorCodeNotSupportedForKind)

				assert.Equal(t, before, k.digest(t), "a refused request changes nothing")
			})
		}
	}
}
