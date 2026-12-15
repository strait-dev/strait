package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/store"
)

var waitFilterCases = []struct {
	name    string
	filter  string
	payload string
	match   bool
}{
	{"an equal field", `{"eq":[["type","deploy"]]}`, `{"type":"deploy"}`, true},
	{"another value", `{"eq":[["type","deploy"]]}`, `{"type":"build"}`, false},
	{"an excluded value", `{"ne":[["env","test"]]}`, `{"env":"test"}`, false},
	{"a nested field that is there", `{"has":["order.id"]}`, `{"order":{"id":7}}`, true},
	{"a nested field that is missing", `{"has":["order.id"]}`, `{"order":{}}`, false},
	{"a payload that is not an object", `{"has":["order"]}`, `[1]`, false},
}

// startsRun dispatches payload to a subscription carrying filter and reports
// whether its job was started.
func startsRun(t *testing.T, filter, payload string) bool {
	t.Helper()
	es := newTrigEventStore("job-a")
	es.setSubs(trigJobSub("sub-a", "job-a", true, filter))
	rec := &trigRunRecorder{}
	srv := newTestServer(t, es.mock(), rec.queue(), nil)
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, authedRequest(http.MethodPost, "/v1/events/dispatch",
		`{"source":"my-source","project_id":"proj-1","payload":`+payload+`}`))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	return len(rec.jobIDs()) == 1
}

func TestEventWaitFilter_AnswersAsASubscriptionFilterDoes(t *testing.T) {
	t.Parallel()
	for _, tc := range waitFilterCases {
		t.Run("TRIG-076 "+tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.match, startsRun(t, tc.filter, tc.payload), "event subscription")
			fits, err := eventfilter.Eval(json.RawMessage(tc.filter), json.RawMessage(tc.payload))
			assert.Equal(t, tc.match, err == nil && fits, "event wait")
		})
	}
}

func TestEventWaitFilter_SDKWait(t *testing.T) {
	t.Parallel()
	wait := func(t *testing.T, body string) (*httptest.ResponseRecorder, *domain.EventTrigger) {
		t.Helper()
		var created *domain.EventTrigger
		srv := newSDKWaitEventTestServer(t, &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateRunning}, nil
			},
			UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				return nil
			},
			CreateEventTriggerFunc: func(_ context.Context, trigger *domain.EventTrigger) error {
				created = trigger
				return nil
			},
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sdk/v1/runs/run-1/wait-for-event", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+makeSDKRunToken(t, "run-1"))
		rr := httptest.NewRecorder()
		srv.ServeHTTP(rr, req)
		return rr, created
	}

	t.Run("TRIG-076 a run's wait carries the filter it was given", func(t *testing.T) {
		t.Parallel()

		rr, created := wait(t, `{"event_key":"order:1","filter_expr":{"eq":[["state","paid"]]}}`)

		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		require.NotNil(t, created)
		assert.JSONEq(t, `{"eq":[["state","paid"]]}`, string(created.FilterExpr))
	})

	t.Run("TRIG-076 a filter that cannot be read is refused when the wait is made", func(t *testing.T) {
		t.Parallel()

		rr, created := wait(t, `{"event_key":"order:1","filter_expr":{"matches":"paid"}}`)

		assert.Equal(t, http.StatusBadRequest, rr.Code, rr.Body.String())
		assert.Nil(t, created)
	})
}

func TestEventWaitFilter_PipelineStepDefinition(t *testing.T) {
	t.Parallel()
	wait := func(filter string) []pipelineStepRequest {
		return []pipelineStepRequest{{
			StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "order:1",
			EventFilterExpr: json.RawMessage(filter),
		}}
	}

	t.Run("TRIG-076 a wait_for_event step takes a filter", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, strictURLServer().validatePipelineSteps(t.Context(), wait(`{"has":["state"]}`)))
		steps := pipelineStepsFromRequests(wait(`{"has":["state"]}`))
		require.Len(t, steps, 1)
		assert.JSONEq(t, `{"has":["state"]}`, string(steps[0].EventFilterExpr))
	})

	t.Run("TRIG-076 a filter that cannot be read is refused with the definition", func(t *testing.T) {
		t.Parallel()
		require.ErrorContains(t, strictURLServer().validatePipelineSteps(t.Context(), wait(`{"matches":"paid"}`)), "invalid event_filter_expr")
	})

	t.Run("TRIG-076 a filter on a step that waits for no event is refused", func(t *testing.T) {
		t.Parallel()
		err := strictURLServer().validatePipelineSteps(t.Context(), []pipelineStepRequest{{
			StepRef: "run", JobID: "job-1", EventFilterExpr: json.RawMessage(`{"has":["state"]}`),
		}})
		require.ErrorContains(t, err, "only allowed on a wait_for_event step")
	})
}
