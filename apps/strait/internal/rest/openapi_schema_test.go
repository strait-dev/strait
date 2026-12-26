package rest

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestOpenAPISchema_IncludesAuditAdminEndpoints_REST146 is a drift guard asserting
// the audit admin endpoints added in the audit hardening work (DLQ inspection,
// per-project export cap, per-project audit retention) are registered with
// Huma and therefore included in the runtime-generated OpenAPI spec served at
// /reference/openapi.json.
//
// The spec is generated on server startup from Huma operation registrations
// (see operation.go). No committed OpenAPI file exists: Huma is the
// source of truth. If someone removes or renames these routes this test
// must fail.
func TestOpenAPISchema_IncludesAuditAdminEndpoints_REST146(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil)
	srv.ServeHTTP(w, r)
	require.Equal(t, http.
		StatusOK,
		w.Code)

	var spec struct {
		Paths map[string]map[string]any
	}
	spec.Paths = openAPIPathsOf(t, srv)

	// Each entry: (path, http method) the spec must expose.
	want := []struct {
		path   string
		method string
	}{
		{"/v2/instance/audit-dead-letters", "get"},
		{"/v2/instance/audit-dead-letters/{audit_dead_letter_id}/replay", "post"},
		{"/v2/instance/audit-dead-letters/{audit_dead_letter_id}", "delete"},
		{"/v2/instance/projects/{project_id}/audit-export-cap", "patch"},
		{"/v2/settings/general", "get"},
		{"/v2/settings/general", "patch"},
	}

	for _, w := range want {
		methods, ok := spec.Paths[w.path]
		if !ok {
			assert.Failf(t, "test failure",

				"openapi spec missing path %q", w.path)
			continue
		}
		if _, ok := methods[w.method]; !ok {
			assert.Failf(t, "test failure",

				"openapi spec path %q missing method %q", w.path, w.method)
		}
	}
}

func TestOpenAPISchema_DoesNotExposeRemovedLaunchSurfaces(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil)
	srv.ServeHTTP(w, r)
	require.Equal(t, http.
		StatusOK,
		w.Code)

	raw := w.Body.String()
	retiredCostFields := []string{
		strings.Join([]string{"total", "ai", "cost", "microusd"}, "_"),
		strings.Join([]string{"ai", "cost", "microusd"}, "_"),
	}
	for _, stale := range []string{
		"/v2/jobs/{job_id}/deployments",
		"/v2/runs/{run_id}/usage",
		"/v2/sdk/runs/{run_id}/usage",
		"/v2/runs/{run_id}/tool-calls",
		"/v2/sdk/runs/{run_id}/tool-call",
		"/v2/sdk/runs/{run_id}/iteration",
		"code-deployment",
		"list-run-usage",
		"sdk-usage",
		"SDKUsageRequest",
		"list-run-tool-calls",
		"sdk-tool-call",
		"sdk-iteration",
		"tool_calls",
		"input_tokens",
		"output_tokens",
		"prompt_tokens",
		"completion_tokens",
		"total_tokens",
		"max_tokens_per_run",
		"max_tool_calls_per_run",
		"max_iterations_per_run",
		"allowed_tools",
		"blocked_tools",
		"compute_credit_microusd",
		"compute_credit",
		"included_credit_microusd",
		"credit_used_percent",
		"credit_remaining_microusd",
		"projected_monthly_compute_usd",
		"compute_discount_pct",
		"compute_cost_microusd",
		"compute_microusd",
		"by_model",
		"BY" + "OK",
		"OpenAI",
		"Anthropic",
		"LLM",
		"model_usage",
		"model usage",
		"max_runs_per_day",
		"has_sso",
		"has_scim",
		"has_ip_allowlisting",
		"has_static_ips",
		"has_vpc_peering",
		"has_data_residency",
		"has_dedicated_compute",
		"has_reserved_capacity",
		"has_priority_queue",
		"has_session_management",
		"has_secret_rotation",
		"has_siem_export",
		"preferred_regions",
		"default_region",
		"allowed_regions",
		"RegionResponse",
		"stream-deployment-logs",
		"machine_id",
	} {
		require.NotContains(t, raw, stale)
	}
	for _, stale := range retiredCostFields {
		require.NotContains(t, raw, stale)
	}
}

func TestOpenAPISchema_DoesNotExposeLaunchInactiveRegionSurface(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil)
	srv.ServeHTTP(w, r)
	require.Equal(t, http.
		StatusOK,
		w.Code)

	var spec struct {
		Paths map[string]map[string]any `json:"paths"`
	}
	require.NoError(t,
		json.Unmarshal(w.Body.Bytes(), &spec))

	if _, ok := spec.Paths["/v2/regions"]; ok {
		require.Fail(t,

			"openapi spec exposes launch-inactive /v2/regions endpoint")
	}
}

func TestOpenAPISchema_TriggerJobIncludesTraceHeaders_REST143(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil)
	srv.ServeHTTP(w, r)
	require.Equal(t, http.
		StatusOK,
		w.Code)

	var spec struct {
		Paths map[string]map[string]struct {
			Parameters []struct {
				Name string `json:"name"`
				In   string `json:"in"`
			} `json:"parameters"`
		} `json:"paths"`
	}
	require.NoError(t,
		json.Unmarshal(w.Body.Bytes(), &spec))

	trigger, ok := spec.Paths["/v2/jobs/{job_id}/trigger"]["post"]
	require.True(t, ok)

	want := map[string]bool{
		"Traceparent":  false,
		"Tracestate":   false,
		"Sentry-Trace": false,
		"Baggage":      false,
	}
	for _, param := range trigger.Parameters {
		if param.In != "header" {
			continue
		}
		if _, ok := want[param.Name]; ok {
			want[param.Name] = true
		}
	}
	for _, found := range want {
		require.True(t, found)
	}
}

func TestOpenAPISchema_PlanGatedOperationsDeclareForbidden(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil)
	srv.ServeHTTP(w, r)
	require.Equal(t, http.
		StatusOK,
		w.Code)

	var spec struct {
		Paths map[string]map[string]struct {
			Responses map[string]json.RawMessage `json:"responses"`
		} `json:"paths"`
	}
	require.NoError(t,
		json.Unmarshal(w.Body.Bytes(), &spec))

	want := []struct {
		name   string
		path   string
		method string
	}{
		{name: "approval stats", path: "/v2/analytics/approvals", method: "get"},
		{name: "create canary deployment", path: "/v2/pipelines/{pipeline_id}/canary", method: "post"},
		{name: "get canary status", path: "/v2/pipelines/{pipeline_id}/canary", method: "get"},
		{name: "update canary deployment", path: "/v2/pipelines/{pipeline_id}/canary", method: "patch"},
		{name: "rollback canary deployment", path: "/v2/pipelines/{pipeline_id}/canary/rollback", method: "post"},
		{name: "get compensation plan", path: "/v2/runs/{run_id}/undo-plan", method: "get"},
		{name: "compensate pipeline run", path: "/v2/runs/{run_id}/undo", method: "post"},
		{name: "get pipeline policy", path: "/v2/settings/pipelines", method: "get"},
		{name: "upsert pipeline policy", path: "/v2/settings/pipelines", method: "patch"},
	}

	for _, tt := range want {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			methods, ok := spec.Paths[tt.path]
			require.True(t, ok)

			op, ok := methods[tt.method]
			require.True(t, ok)

			if _, ok := op.Responses["403"]; !ok {
				require.Failf(t, "test failure",

					"%s %s must declare 403 for its plan/RBAC gate", tt.method, tt.path)
			}
		})
	}
}

// TestOpenAPISchema_ErrorEnvelope_REST142 guards the error contract surfaced through
// /reference/openapi.json:
//   - the canonical APIError schema is present with the full code enum
//   - the canonical ErrorResponse envelope wraps APIError under "error"
//   - the legacy Huma RFC 9457 ErrorModel is no longer referenced
//   - representative error responses point at ErrorResponse rather than ErrorModel
//
// This is the regression guard that protects SDK codegen pipelines from
// silently regenerating against the wrong shape.
func TestOpenAPISchema_ErrorEnvelope_REST142(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil)
	srv.ServeHTTP(w, r)
	require.Equal(t, http.
		StatusOK,
		w.Code)

	raw := w.Body.Bytes()
	require.NotContains(t, string(raw), "ErrorModel")

	var spec struct {
		Components struct {
			Schemas map[string]json.RawMessage `json:"schemas"`
		} `json:"components"`
		Paths map[string]map[string]struct {
			Responses map[string]struct {
				Content map[string]struct {
					Schema struct {
						Ref string `json:"$ref"`
					} `json:"schema"`
				} `json:"content"`
			} `json:"responses"`
		} `json:"paths"`
	}
	require.NoError(t,
		json.Unmarshal(raw, &spec))

	apiErrorSchema, ok := spec.Components.Schemas["APIError"]
	require.True(t, ok)

	var apiError struct {
		Properties struct {
			Code struct {
				Enum []string `json:"enum"`
			} `json:"code"`
		} `json:"properties"`
	}
	require.NoError(t,
		json.Unmarshal(apiErrorSchema, &apiError))

	wantCodes := []string{
		"bad_request",
		"authentication_required",
		"forbidden",
		"not_found",
		"conflict",
		"validation_failed",
		"rate_limited",
		"enqueue_throttled",
		"internal_error",
		"service_unavailable",
	}
	got := map[string]bool{}
	for _, c := range apiError.Properties.Code.Enum {
		got[c] = true
	}
	for _, c := range wantCodes {
		assert.True(t, got[c])
	}

	if _, ok := spec.Components.Schemas["ErrorResponse"]; !ok {
		require.Fail(t,

			"openapi spec missing components.schemas.ErrorResponse")
	}

	// Spot-check at least one operation: error responses should reference
	// ErrorResponse, not the old ErrorModel.
	found := false
	for _, methods := range spec.Paths {
		for _, op := range methods {
			for status, resp := range op.Responses {
				if !strings.HasPrefix(status, "4") && !strings.HasPrefix(status, "5") {
					continue
				}
				for _, c := range resp.Content {
					if c.Schema.Ref == "" {
						continue
					}
					assert.True(t, strings.HasSuffix(c.Schema.Ref, "/ErrorResponse"))

					found = true
				}
			}
		}
	}
	require.True(t, found)
}

// The dashboard types its queue counts from the generated document, so the
// stats response has to name them there.
func TestOpenAPISchema_NamesTheQueueStats(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil))
	require.Equal(t, http.StatusOK, w.Code)

	var spec struct {
		Paths map[string]map[string]struct {
			Responses map[string]struct {
				Content map[string]struct {
					Schema struct {
						Ref string `json:"$ref"`
					} `json:"schema"`
				} `json:"content"`
			} `json:"responses"`
		} `json:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]any `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &spec))

	t.Run("REST-148 the stats response is a named schema", func(t *testing.T) {
		t.Parallel()

		ref := spec.Paths["/v2/stats"]["get"].Responses["200"].Content["application/json"].Schema.Ref
		require.NotEmpty(t, ref, "the stats response has no schema")
		schema := spec.Components.Schemas[strings.TrimPrefix(ref, "#/components/schemas/")]
		properties := make([]string, 0, len(schema.Properties))
		for name := range schema.Properties {
			if name != "$schema" {
				properties = append(properties, name)
			}
		}
		assert.ElementsMatch(t, []string{"queued", "running", "scheduled"}, properties)
	})
}

// TestOpenAPISchema_NamesTheValuesTheDashboardReads holds the enums in the document
// to the Go constants, so the types the dashboard generates from the document list
// every state and every reason, and a new constant fails here until the tag follows.
func TestOpenAPISchema_NamesTheValuesTheDashboardReads(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil))
	require.Equal(t, http.StatusOK, w.Code)

	var spec struct {
		Paths map[string]map[string]struct {
			Responses map[string]struct {
				Content map[string]struct {
					Schema struct {
						Ref string `json:"$ref"`
					} `json:"schema"`
				} `json:"content"`
			} `json:"responses"`
		} `json:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct {
					Enum []string `json:"enum"`
				} `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &spec))

	enumOf := func(schema, property string) []string {
		return spec.Components.Schemas[schema].Properties[property].Enum
	}

	t.Run("REST-148 a run's state is an enum of the eleven states", func(t *testing.T) {
		t.Parallel()

		assert.ElementsMatch(t, enumNames(domain.RunStates()...), enumOf("JobRun", "status"))
	})

	t.Run("REST-148 a run's failure reason is an enum of the reasons", func(t *testing.T) {
		t.Parallel()

		assert.ElementsMatch(t, enumNames(domain.FailureReasons()...), enumOf("JobRun", "failure_reason"))
	})

	t.Run("REST-148 a pipeline run's status is an enum", func(t *testing.T) {
		t.Parallel()

		assert.ElementsMatch(t, enumNames(
			domain.WfStatusRunning, domain.WfStatusPaused, domain.WfStatusCompleted,
			domain.WfStatusFailed, domain.WfStatusTimedOut, domain.WfStatusCanceled,
		), enumOf("PipelineRun", "status"))
	})

	t.Run("REST-148 a pipeline run's failure reason and undo state are enums", func(t *testing.T) {
		t.Parallel()

		assert.ElementsMatch(t, enumNames(domain.FailureReasonJobError, domain.FailureReasonSystemError), enumOf("PipelineRun", "failure_reason"))
		assert.ElementsMatch(t, enumNames(domain.UndoRunning, domain.UndoDone, domain.UndoFailed), enumOf("PipelineRun", "undo_status"))
	})

	t.Run("REST-148 a pipeline step's type is an enum", func(t *testing.T) {
		t.Parallel()

		assert.ElementsMatch(t, enumNames(
			domain.PipelineStepTypeJob, domain.PipelineStepTypeApproval, domain.PipelineStepTypeSubPipeline,
			domain.PipelineStepTypeWaitForEvent, domain.PipelineStepTypeSleep,
		), enumOf("PipelineStep", "step_type"))
	})

	t.Run("REST-148 a version policy is an enum", func(t *testing.T) {
		t.Parallel()

		want := enumNames(domain.VersionPolicyPin, domain.VersionPolicyLatest, domain.VersionPolicyMinor)
		assert.ElementsMatch(t, want, enumOf("Job", "version_policy"))
		assert.ElementsMatch(t, want, enumOf("PipelineResponse", "version_policy"))
	})

	t.Run("REST-148 the performance analytics response is a named schema", func(t *testing.T) {
		t.Parallel()

		ref := spec.Paths["/v2/analytics/performance"]["get"].Responses["200"].Content["application/json"].Schema.Ref
		require.NotEmpty(t, ref, "the performance analytics response has no schema")
		schema := spec.Components.Schemas[strings.TrimPrefix(ref, "#/components/schemas/")]
		for _, property := range []string{"slowest_jobs", "throughput", "health_summary"} {
			_, ok := schema.Properties[property]
			assert.True(t, ok, "missing %s", property)
		}
	})
}

// enumNames is the wire names of a list of string constants of one type.
func enumNames[T ~string](values ...T) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		out = append(out, string(v))
	}
	return out
}

func TestOpenAPISchema_PathsThatTakeAnIDDeclareBadRequest(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/reference/openapi.json", nil))
	require.Equal(t, http.StatusOK, w.Code)
	var spec struct {
		Paths map[string]map[string]struct {
			Responses map[string]any `json:"responses"`
		} `json:"paths"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &spec))

	t.Run("REST-465 every route whose path holds a UUID declares the 400 of a malformed one", func(t *testing.T) {
		t.Parallel()
		checked := 0
		for path, operations := range spec.Paths {
			if strings.HasPrefix(path, "/v2/sdk/") || !slices.ContainsFunc(pathParam.FindAllStringSubmatch(path, -1), func(param []string) bool {
				return !isTextPathParam(param[1])
			}) {
				continue
			}
			for method, operation := range operations {
				checked++
				assert.Contains(t, operation.Responses, "400", "%s %s", method, path)
			}
		}
		assert.Positive(t, checked)
	})
}

// openAPIPathsOf is every path of the server, of the two documents that share them between them.
func openAPIPathsOf(t *testing.T, srv *Server) map[string]map[string]any {
	t.Helper()
	paths := map[string]map[string]any{}
	for path, item := range mustBe[map[string]any](t, wholeOpenAPI(t, srv)["paths"]) {
		paths[path] = mustBe[map[string]any](t, item)
	}
	require.NotEmpty(t, paths)
	return paths
}
