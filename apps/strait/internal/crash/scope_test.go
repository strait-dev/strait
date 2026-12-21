//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// The server, signed in as the application role, reaches tenant rows only by
// naming a project or by asking for the platform scope. Every tenant table holds
// a row of a second project, so a statement with no scope meets one and trips.
// With one pool for every path, all platform work has to ask. With a pool per
// path, the dispatch, timer and background pools carry the scope from the connection.
func TestServerStatementsAllHaveAScope(t *testing.T) {
	for _, pools := range []struct{ name, maxConns string }{
		// One short of the size that splits the pool. Only the lock sessions have one apart.
		{name: "one pool for every path", maxConns: "15"},
		{name: "a pool per path", maxConns: "20"},
	} {
		t.Run("DB-025 with "+pools.name, func(t *testing.T) { sweepServerStatements(t, pools.maxConns) })
	}
}

func sweepServerStatements(t *testing.T, maxConns string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	s := Start(t, Config{
		Processes: []ProcessSpec{
			{Name: "api", Mode: ModeAPI},
			{Name: "engine", Mode: ModeEngine},
		},
		Env: map[string]string{
			"DB_MAX_CONNS": maxConns,
			// Every loop with a configurable period runs during the test.
			"QUEUE_PGQUE_MAINTENANCE_INTERVAL": "1s",
			"BACKPRESSURE_SAMPLER_INTERVAL":    "1s",
			"DB_WATCHDOG_INTERVAL":             "1s",
			"LOG_DRAIN_WORKER_INTERVAL":        "1s",
			"WORKER_DISCONNECT_SWEEP_INTERVAL": "1s",
		},
		Endpoint: EndpointConfig{Dedupe: true},
	})
	require.NoError(t, s.ensureProject(ctx))

	other := uuid.Must(uuid.NewV7()).String()
	require.NoError(t, testutil.SeedTenantRows(ctx, s.DB, other))
	// Nothing the seeds leave behind may call out of the test.
	for _, stmt := range []string{
		"UPDATE jobs SET endpoint_url = $1 WHERE project_id = $2",
		"UPDATE webhook_deliveries SET webhook_url = $1 WHERE project_id = $2",
		"UPDATE webhook_subscriptions SET webhook_url = $1 WHERE project_id = $2",
		"UPDATE log_drains SET endpoint_url = $1 WHERE project_id = $2",
	} {
		_, err := s.DB.Exec(ctx, stmt, s.Endpoint.URL(), other)
		require.NoError(t, err, stmt)
	}

	// A job whose endpoint keeps the call open hands the test a live run token.
	tokens := make(chan string, 1)
	release := make(chan struct{})
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case tokens <- strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "):
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(holder.Close)

	heldJob, err := s.CreateJobWith(ctx, JobSpec{Name: "held"}, JobOptions{EndpointURL: holder.URL})
	require.NoError(t, err)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "scoped"})
	require.NoError(t, err)
	runID, err := s.TriggerRun(ctx, jobID, "scope-1")
	require.NoError(t, err)
	pipeline, err := s.CreatePipeline(ctx, PipelineSpec{Name: "scoped-pipeline", Approval: true})
	require.NoError(t, err)
	approver := s.StartApprover(ctx, 200*time.Millisecond)
	t.Cleanup(func() { approver.Stop() })
	pipelineRunID, err := s.TriggerPipeline(ctx, pipeline.ID, "scope-pipeline-1")
	require.NoError(t, err)

	t.Run("DB-025 runs and pipelines finish", func(t *testing.T) {
		rep, err := s.WaitFinished(ctx, map[string]string{"scope-1": runID}, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, rep.Problems(), rep.String())
		_, err = s.WaitPipeline(ctx, pipelineRunID, func(p PipelineRunState) bool { return p.Status.IsTerminal() })
		require.NoError(t, err)
	})

	ids := map[string]string{
		"job_id": jobID, "run_id": runID, "pipeline_id": pipeline.ID,
		"project_id": s.ProjectID(), "organization_id": "org-" + s.ProjectID(),
	}
	ofPipelineRun := maps.Clone(ids)
	ofPipelineRun["run_id"] = pipelineRunID
	const document, instanceDocument = "/reference/openapi.json", "/reference/instance-openapi.json"
	runTokenRoute := func(path string) bool { return strings.HasPrefix(path, "/v2/sdk/") }

	t.Run("DB-025 the run token routes", func(t *testing.T) {
		heldRun, err := s.TriggerRun(ctx, heldJob, "scope-held")
		require.NoError(t, err)
		var token string
		select {
		case token = <-tokens:
		case <-time.After(30 * time.Second):
			t.Fatal("the held job was not dispatched")
		}
		defer close(release)
		heldIDs := maps.Clone(ids)
		heldIDs["run_id"] = heldRun
		// What ends the run comes last: after it every other call is refused.
		ends := func(path string) bool {
			return strings.HasSuffix(path, "/complete") || strings.HasSuffix(path, "/fail") || strings.HasSuffix(path, "/continue")
		}
		header := http.Header{"Authorization": {"Bearer " + token}}
		used := s.sweepOperations(ctx, t, document, heldIDs, func(path string) bool { return runTokenRoute(path) && !ends(path) }, header)
		assert.Contains(t, used, "run_id")
		used = s.sweepOperations(ctx, t, document, heldIDs, func(path string) bool { return runTokenRoute(path) && ends(path) }, header)
		assert.Contains(t, used, "run_id")
	})

	t.Run("DB-025 every operation for each kind of caller", func(t *testing.T) {
		key, err := s.CreateAPIKey(ctx, "scope-sweep", []string{"*"})
		require.NoError(t, err)
		api := func(path string) bool { return !runTokenRoute(path) }
		ofARun := func(path string) bool { return api(path) && strings.Contains(path, "{run_id}") }
		for _, caller := range []struct {
			name   string
			header http.Header
		}{
			{name: "api key", header: http.Header{"Authorization": {"Bearer " + key}}},
			{name: "internal secret and project", header: http.Header{
				"X-Internal-Secret": {s.InternalSecret()}, "X-Project-Id": {s.ProjectID()}, "X-Actor-Id": {PipelineApprover},
			}},
			{name: "internal secret alone", header: http.Header{"X-Internal-Secret": {s.InternalSecret()}}},
		} {
			t.Run(caller.name, func(t *testing.T) {
				// An id that no path takes is a parameter that got another name.
				used := s.sweepOperations(ctx, t, document, ids, api, caller.header)
				assert.ElementsMatch(t, slices.Collect(maps.Keys(ids)), used)
				s.sweepOperations(ctx, t, document, ofPipelineRun, ofARun, caller.header)
			})
		}
		t.Run("the operator of the instance", func(t *testing.T) {
			used := s.sweepOperations(ctx, t, instanceDocument, ids, api, http.Header{"X-Internal-Secret": {s.InternalSecret()}})
			assert.ElementsMatch(t, []string{"project_id", "organization_id"}, used)
		})
	})

	// Long enough for the periodic loops to pass over the seeded rows.
	require.NoError(t, sleepCtx(ctx, 8*time.Second))

	n, err := testutil.UnscopedAccessCount(ctx, s.DB)
	require.NoError(t, err)
	assert.Zero(t, n, "statements that reached a tenant table with no scope")
	assert.Empty(t, s.RefusedStatements(), "statements row level security refused")
}

var pathParam = regexp.MustCompile(`\{([A-Za-z_]+)\}`)

// sweepOperations calls every operation of the API description served at document that match
// accepts, reads before writes before deletes, and returns which of ids the paths took.
// The answers do not matter here, only the statements they cause.
func (s *Stack) sweepOperations(ctx context.Context, t *testing.T, document string, ids map[string]string, match func(string) bool, header http.Header) []string {
	t.Helper()
	p := s.apiProcess()
	require.NotNil(t, p)

	spec := struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}{}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.BaseURL()+document, http.NoBody)
	require.NoError(t, err)
	req.Header.Set("X-Internal-Secret", s.InternalSecret())
	resp, err := s.HTTPClient().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&spec))

	used := map[string]bool{}
	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		for _, path := range slices.Sorted(maps.Keys(spec.Paths)) {
			if _, ok := spec.Paths[path][strings.ToLower(method)]; !ok || !match(path) {
				continue
			}
			// Deleting what the sweep reads would leave later callers nothing.
			if method == http.MethodDelete && strings.Count(path, "{") < 2 {
				continue
			}
			target := pathParam.ReplaceAllStringFunc(path, func(param string) string {
				name := param[1 : len(param)-1]
				if id, ok := ids[name]; ok {
					used[name] = true
					return id
				}
				return uuid.Must(uuid.NewV7()).String()
			})
			callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			var body io.Reader
			if method != http.MethodGet && method != http.MethodDelete {
				body = strings.NewReader("{}")
			}
			req, err := http.NewRequestWithContext(callCtx, method, p.BaseURL()+target, body)
			require.NoError(t, err)
			req.Header = header.Clone()
			if body != nil {
				req.Header.Set("Content-Type", "application/json")
			}
			// A stream answers until the deadline, which is not a failure.
			if resp, err := s.HTTPClient().Do(req); err == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
				_ = resp.Body.Close()
				if resp.StatusCode >= http.StatusInternalServerError {
					t.Logf("%s %s: status %d", method, path, resp.StatusCode)
				}
			}
			cancel()
		}
	}
	return slices.Collect(maps.Keys(used))
}
