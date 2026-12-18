//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hiddenMarker is in every value a hidden run holds, so an answer that carries any of them shows it.
const hiddenMarker = "HIDDEN-RUN-VALUE"

// hiddenEventKey is the key a hidden run waited on.
const hiddenEventKey = "hidden-run-wait"

// hiddenRunRoutes are the routes that act on a hidden run. Each needs a permission of its own.
var hiddenRunRoutes = []string{
	"POST /v1/admin/dlq/{run_id}/purge",
	"POST /v1/admin/dlq/{run_id}/unmask",
}

// hiddenRunLists are the reads that show a hidden run, to a caller with dlq:replay.
var hiddenRunLists = []string{"/v1/admin/dlq", "/v1/runs/dlq"}

// hiddenRunNamed are the reads of other rows that carry the id of a hidden run, as they do of a run
// that retention deleted, and no value of it.
var hiddenRunNamed = map[string]string{
	"/v1/pipeline-runs/{pipelineRunID}/debug": "the step that ran it, without its output and error",
	"/v1/pipeline-runs/{pipelineRunID}/steps": "the step that ran it, without its output and error",
	"/v1/webhook-deliveries":                  "what was sent to an endpoint, without its payload",
	"/v1/webhooks/deliveries":                 "what was sent to an endpoint, without its payload",
	"/v1/workers/{workerID}/tasks":            "what a worker was given, without the result",
}

var requestIDField = regexp.MustCompile(`"request_id":"[^"]*"`)

type hiddenRuns struct {
	*tenancySweep
	job, workflow, missing string
	callers                map[string]http.Header
}

// newHiddenRuns gives the caller's project a hidden dead letter of a job and one of a workflow, each
// with a row in every table that holds something of a run, and puts the first in the cache of final
// runs as it was before it was hidden.
func newHiddenRuns(t *testing.T) *hiddenRuns {
	t.Helper()
	ctx := context.Background()
	h := &hiddenRuns{tenancySweep: newTenancySweep(t), job: uuid.NewString(), workflow: uuid.NewString(), missing: uuid.NewString()}

	exec := func(query string, args ...any) {
		t.Helper()
		_, err := h.api.db.Pool.Exec(ctx, query, args...)
		require.NoError(t, err, query)
	}
	const value = `jsonb_build_object('v', '` + hiddenMarker + `')`
	const columns = `project_id, environment_id, state, failure_reason, payload, result, error, metadata, tags,
		finished_at, parent_run_id, continued_from_run_id, idempotency_key, created_at`
	values := `'` + h.mine + `', '` + h.own["env"] + `', 'dead_letter', 'job_error', ` + value + `, ` + value + `, '` + hiddenMarker + `', ` + value + `, ` + value + `,
		now(), '` + h.own["run"] + `', '` + h.own["run"] + `', '` + hiddenMarker + `', now() - interval '1 minute'`
	exec(`INSERT INTO runs (id, kind, definition_id, `+columns+`) VALUES ($1, 'job', $2, `+values+`)`, h.job, h.own["job"])
	exec(`INSERT INTO runs (id, kind, definition_id, version_id, queue_name, `+columns+`)
		SELECT $1, 'workflow', workflow_id, id, queue_name, `+strings.Replace(values, "'"+hiddenMarker+"', now() -", "NULL, now() -", 1)+`
		FROM workflow_versions WHERE project_id = $2`, h.workflow, h.mine)
	for _, run := range []string{h.job, h.workflow} {
		exec(`INSERT INTO run_events (run_id, type, level, message, data) VALUES ($1, 'log', 'info', '`+hiddenMarker+`', `+value+`)`, run)
		exec(`INSERT INTO run_checkpoints (run_id, sequence, state) VALUES ($1, 1, `+value+`)`, run)
		exec(`INSERT INTO run_outputs (run_id, output_key, value) VALUES ($1, '`+hiddenMarker+`', `+value+`)`, run)
		exec(`INSERT INTO run_state (run_id, state_key, value) VALUES ($1, '`+hiddenMarker+`', `+value+`)`, run)
		exec(`INSERT INTO run_resource_snapshots (run_id, memory_mb) VALUES ($1, 1)`, run)
		exec(`INSERT INTO run_attempts (run_id, project_id, environment_id, attempt_number, claim_generation, outcome, error, finished_at)
			VALUES ($1, $2, $3, 1, 1, 'failed', '`+hiddenMarker+`', now())`, run, h.mine, h.own["env"])
		exec(`INSERT INTO webhook_deliveries (webhook_url, project_id, environment_id, run_id, payload, last_error, last_response_body)
			VALUES ('https://example.com', $2, $3, $1, `+value+`, 'refused', 'refused')`, run, h.mine, h.own["env"])
		exec(`INSERT INTO worker_tasks (worker_id, run_id, project_id, environment_id, status) VALUES ($4, $1, $2, $3, 'completed')`,
			run, h.mine, h.own["env"], h.own["worker"])
	}
	exec(`INSERT INTO run_waits (id, event_key, project_id, environment_id, source_type, job_run_id, status, request_payload, response_payload, error, expires_at)
		VALUES ('evt:hidden', '`+hiddenEventKey+`', $1, $2, 'job_run', $3, 'received', `+value+`, `+value+`, '`+hiddenMarker+`', now())`,
		h.mine, h.own["env"], h.job)
	exec(`INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state, result)
		VALUES ($1, uuidv7(), $2, 1, 1, '', '`+hiddenMarker+`', 'run', 'completed', '{"v":"`+hiddenMarker+`"}')`, h.workflow, h.mine)

	for ref, run := range map[string]string{"hidden-job": h.job, "hidden-workflow": h.workflow} {
		exec(`INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref, job_run_id, status, output, error)
			VALUES (gen_random_uuid(), $1, gen_random_uuid(), $3, $2, 'failed', `+value+`, '`+hiddenMarker+`')`, h.own["pipelineRun"], run, ref)
	}

	rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	h.api.srv.runStatusReadModel = newStatusReadModels(rdb, time.Hour).run
	before := h.read(h.apiKey(t, `["*"]`, ""), http.MethodGet, "/v1/runs/"+h.job, "")
	require.Equal(t, http.StatusOK, before.Code, before.Body.String())
	require.Contains(t, before.Body.String(), hiddenMarker, "the marker is in what the run shows")

	exec(`UPDATE runs SET visible_until = now() WHERE id = ANY($1::uuid[])`, []string{h.job, h.workflow})

	internal := http.Header{}
	internal.Set("X-Internal-Secret", "test-secret-value")
	internalHere := internal.Clone()
	internalHere.Set("X-Project-Id", h.mine)
	h.callers = map[string]http.Header{
		"key":                  h.apiKey(t, `["*"]`, ""),
		"key without replay":   h.apiKey(t, `["runs:read","jobs:read","pipelines:read","workflows:read","dlq:read","runs:write"]`, ""),
		"environment key":      h.apiKey(t, `["runs:read","jobs:read","runs:write","dlq:read","dlq:replay"]`, h.own["env"]),
		"internal":             internalHere,
		"internal, no project": internal,
	}
	return h
}

func (h *hiddenRuns) apiKey(t *testing.T, scopes, environmentID string) http.Header {
	t.Helper()
	environment := ""
	if environmentID != "" {
		environment = `"environment_id":"` + environmentID + `",`
	}
	rec := h.api.internal(http.MethodPost, "/v1/api-keys", h.mine,
		`{"project_id":"`+h.mine+`",`+environment+`"name":"hidden","scopes":`+scopes+`,"expires_in_days":1}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var created CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
	header := http.Header{}
	header.Set("Authorization", "Bearer "+created.Key)
	return header
}

func (h *hiddenRuns) read(caller http.Header, method, path, body string) *httptest.ResponseRecorder {
	timeout := 5 * time.Second
	if strings.Contains(path, "/stream") {
		timeout = 300 * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	req.Header = caller.Clone()
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.api.srv.ServeHTTP(rec, req)
	return rec
}

// answer is what a caller can tell one answer from another by.
func (h *hiddenRuns) answer(rec *httptest.ResponseRecorder, runID string) string {
	header := rec.Header().Clone()
	for _, name := range []string{"Date", "X-Request-Id", "X-Ratelimit-Remaining", "X-Ratelimit-Reset", "Ratelimit-Remaining", "Ratelimit-Reset"} {
		header.Del(name)
	}
	var out strings.Builder
	_ = header.Write(&out)
	body := requestIDField.ReplaceAllString(rec.Body.String(), "")
	return http.StatusText(rec.Code) + "\n" + strings.ReplaceAll(out.String()+body, runID, "<run>")
}

type hiddenRoute struct{ method, pattern string }

func (r hiddenRoute) String() string { return r.method + " " + r.pattern }

// routes walks the routes a tenant may call.
func (h *hiddenRuns) routes(t *testing.T) []hiddenRoute {
	t.Helper()
	var routes []hiddenRoute
	require.NoError(t, chi.Walk(h.api.srv.router, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		pattern = strings.TrimSuffix(strings.ReplaceAll(pattern, "/*", ""), "/")
		if strings.HasPrefix(pattern, "/v1/") && !slices.Contains(routes, hiddenRoute{method, pattern}) {
			routes = append(routes, hiddenRoute{method, pattern})
		}
		return nil
	}))
	return routes
}

// runParam is the path parameter of the route that names a run which can be hidden, or empty.
func (r hiddenRoute) runParam() string {
	if strings.HasPrefix(r.pattern, "/v1/pipeline-runs/") {
		return ""
	}
	for _, param := range []string{"{runID}", "{run_id}"} {
		if strings.Contains(r.pattern, param) {
			return param
		}
	}
	return ""
}

// TestHiddenRunIsNotFound walks every route of the API with a dead letter that was hidden. A route
// added later is in the walk, so it fails here until it answers a hidden run as a missing one.
func TestHiddenRunIsNotFound(t *testing.T) {
	h := newHiddenRuns(t)
	routes := h.routes(t)

	t.Run("DBG-031 a route that names the run answers as for a run that does not exist", func(t *testing.T) {
		walked := 0
		for _, route := range routes {
			param := route.runParam()
			if param == "" || slices.Contains(hiddenRunRoutes, route.String()) {
				continue
			}
			hidden := h.job
			if strings.HasPrefix(route.pattern, "/v1/workflow-runs/") || strings.HasPrefix(route.pattern, "/v1/workflows/runs/") {
				hidden = h.workflow
			}
			walked++
			body, query := h.body(route.method, route.pattern), h.query(route.pattern)
			for name, caller := range h.callers {
				got := h.read(caller, route.method, strings.Replace(route.pattern, param, hidden, 1)+query, body)
				missing := h.read(caller, route.method, strings.Replace(route.pattern, param, h.missing, 1)+query, body)
				assert.Equal(t, h.answer(missing, h.missing), h.answer(got, hidden), "%s as %s", route, name)
				if name == "key" {
					assert.Equal(t, http.StatusNotFound, got.Code, "%s as %s reaches the run: %s", route, name, got.Body)
				}
			}
		}
		assert.Greater(t, walked, 25, "the walk finds the routes of a run")
	})

	t.Run("DBG-031 no read shows anything of the run", func(t *testing.T) {
		window := "?from=" + time.Now().UTC().Add(-time.Hour).Format(time.RFC3339) + "&to=" + time.Now().UTC().Add(time.Hour).Format(time.RFC3339)
		for _, route := range routes {
			if route.method != http.MethodGet || route.runParam() != "" {
				continue
			}
			path := tenancyParam.ReplaceAllStringFunc(route.pattern, func(token string) string {
				param := strings.Trim(token, "{}")
				if param == "eventKey" {
					return hiddenEventKey
				}
				return h.tenancyRoute(route.pattern, param, h.own, h.mine, h.myOrg)
			})
			query := h.query(route.pattern)
			if strings.HasPrefix(route.pattern, "/v1/export/") {
				query = window
			}
			for name, caller := range h.callers {
				if slices.Contains(hiddenRunLists, route.pattern) && name != "key without replay" {
					continue
				}
				got := h.read(caller, route.method, path+query, "").Body.String()
				if hiddenRunNamed[route.pattern] == "" {
					assert.NotContains(t, got, h.job, "%s as %s names the hidden run", route, name)
					assert.NotContains(t, got, h.workflow, "%s as %s names the hidden workflow run", route, name)
				}
				assert.NotContains(t, got, hiddenMarker, "%s as %s shows a value of the hidden run", route, name)
			}
		}
	})

	t.Run("DBG-031 a pipeline run shows the step of a hidden run without its output and error", func(t *testing.T) {
		for name, caller := range h.callers {
			for _, path := range []string{"/v1/pipeline-runs/" + h.own["pipelineRun"] + "/steps", "/v1/pipeline-runs/" + h.own["pipelineRun"] + "/debug"} {
				got := h.read(caller, http.MethodGet, path, "")
				if got.Code != http.StatusOK {
					assert.NotEqual(t, "key", name, "%s: %s", path, got.Body)
					continue
				}
				assert.NotContains(t, got.Body.String(), hiddenMarker, "%s as %s", path, name)
				if name == "key" {
					assert.Contains(t, got.Body.String(), "hidden-job", path)
				}
			}
		}
	})

	t.Run("DBG-031 a bulk call answers the run as a missing one", func(t *testing.T) {
		for _, path := range []string{"/v1/runs/bulk-cancel", "/v1/runs/bulk-dlq-replay", "/v1/runs/bulk-replay"} {
			send := func(id string) string {
				return h.answer(h.read(h.callers["key"], http.MethodPost, path, `{"run_ids":["`+id+`"]}`), id)
			}
			assert.Equal(t, send(h.missing), send(h.job), path)
		}
		replays := func() int {
			return h.api.count(t, `SELECT count(*) FROM runs WHERE replay_of_run_id = ANY($1::uuid[])`, []string{h.job, h.workflow})
		}
		rec := h.read(h.callers["key"], http.MethodPost, "/v1/runs/bulk-dlq-replay", `{"project_id":"`+h.mine+`"}`)
		assert.Equal(t, http.StatusConflict, rec.Code, "the project has no dead letter to replay: %s", rec.Body)
		assert.Zero(t, replays())
	})

	t.Run("DBG-031 the dead letter lists show the run to a caller with dlq:replay only", func(t *testing.T) {
		for _, path := range []string{"/v1/runs/dlq", "/v1/admin/dlq", "/v1/admin/dlq?masked=true"} {
			got := h.read(h.callers["key"], http.MethodGet, path, "")
			require.Equal(t, http.StatusOK, got.Code, got.Body.String())
			assert.Contains(t, got.Body.String(), h.job, path)
		}
		assert.Equal(t, http.StatusForbidden, h.read(h.callers["key without replay"], http.MethodGet, "/v1/admin/dlq?masked=true", "").Code)
		assert.Equal(t, http.StatusOK, h.read(h.callers["key without replay"], http.MethodGet, "/v1/admin/dlq", "").Code)
	})

	t.Run("DBG-031 an unmask needs dlq:replay and brings the run back", func(t *testing.T) {
		refused := h.read(h.callers["key without replay"], http.MethodPost, "/v1/admin/dlq/"+h.job+"/unmask", `{}`)
		assert.Equal(t, http.StatusForbidden, refused.Code)
		unmasked := h.read(h.callers["key"], http.MethodPost, "/v1/admin/dlq/"+h.job+"/unmask", `{}`)
		require.Equal(t, http.StatusOK, unmasked.Code, unmasked.Body.String())
		got := h.read(h.callers["key"], http.MethodGet, "/v1/runs/"+h.job, "")
		require.Equal(t, http.StatusOK, got.Code, got.Body.String())
		assert.Contains(t, got.Body.String(), hiddenMarker)
	})

	t.Run("DBG-031 a purge deletes a hidden run", func(t *testing.T) {
		_, err := h.api.db.Pool.Exec(context.Background(), `UPDATE runs SET visible_until = now() WHERE id = $1`, h.job)
		require.NoError(t, err)
		rec := h.read(h.callers["key"], http.MethodPost, "/v1/admin/dlq/"+h.job+"/purge", `{}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Zero(t, h.api.count(t, `SELECT count(*) FROM runs WHERE id = $1`, h.job))
	})
}
