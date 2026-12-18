//go:build integration

package api

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
	"strait/internal/workflows"
)

var updateTenancySweep = flag.Bool("update-tenancy-sweep", false, "rewrite testdata/tenancy_sweep.golden")

const tenancyGolden = "testdata/tenancy_sweep.golden"

var tenancyParam = regexp.MustCompile(`\{(\w+)\}`)

// tenancySweep is two projects: the caller's, and another whose object ids the
// caller sends.
type tenancySweep struct {
	api          appRoleAPI
	mine, theirs string
	theirOrg     string
	myOrg        string
	key          string
	ids          map[string]string
	own          map[string]string
	ownRunToken  string
}

func newTenancySweep(t *testing.T) *tenancySweep {
	t.Helper()
	ctx := context.Background()
	api := newAppRoleAPI(t)
	queries, ok := api.srv.store.(*store.Queries)
	require.True(t, ok)
	api.srv.budgetService = usage.NewBudgets(usage.NewPGBudgetStore(queries), slog.Default())
	runs := countedRuns{q: queries, woken: &atomic.Int64{}}
	service, err := approvals.New(approvals.Config{
		Permission: domain.ScopePipelinesWrite, Reads: queries, Runs: runs, Channels: []approvals.Channel{approvals.Dashboard{}},
		CallerRecordsRefusals: true,
	})
	require.NoError(t, err)
	api.srv.approvals = service
	// The workflow routes reach the store instead of their 503. A run is never created: every id names another
	// project's object, which is not found first.
	api.srv.workflows, err = workflows.New(workflows.Config{Store: queries, CheckURL: httputil.AllowPrivate(true).Validate})
	require.NoError(t, err)
	api.srv.workflowReplays, err = workflows.NewReplays(queries,
		store.WorkflowReplayRunCreator(func(context.Context, store.DBTX, *domain.WorkflowRun) error { return nil }))
	require.NoError(t, err)
	api.srv.SetWorkflowStepRoutes(workflows.NewStepRoutes(workflows.NewSaver(queries), testSigningKey))
	s := &tenancySweep{
		api: api, mine: testutil.ID("sweep-mine"), theirs: testutil.ID("sweep-theirs"),
		myOrg: testutil.ID("sweep-my-org"), theirOrg: testutil.ID("sweep-their-org"),
	}
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: s.mine, OrgID: s.myOrg, Name: "mine"}))
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: s.theirs, OrgID: s.theirOrg, Name: "theirs"}))
	require.NoError(t, testutil.SeedTenantRows(ctx, api.db.Pool, s.theirs))
	// The caller's own rows, without its record: the requests below append to it.
	for _, seed := range testutil.TenantSeeds {
		if !strings.HasPrefix(seed.Table, "record_") {
			_, err := api.db.Pool.Exec(ctx, seed.SQL(s.mine))
			require.NoError(t, err, seed.Table)
		}
	}

	// Both projects seed the same member name; the caller's own gets another, so
	// removing the other project's member cannot remove the caller's.
	_, err = api.db.Pool.Exec(ctx, `UPDATE project_member_roles SET user_id = 'mine' WHERE project_id = $1`, s.mine)
	require.NoError(t, err)
	// What the seeds leave out of the rows the routes read: a pipeline run and a workflow run, which are in
	// the table of the job run, and the version id that names a version.
	for _, query := range []string{
		`INSERT INTO runs (id, kind, definition_id, job_version, project_id, state, max_parallel_steps)
		 SELECT uuidv7(), 'pipeline', id, 1, project_id, 'running', 1 FROM pipelines`,
		`INSERT INTO runs (id, kind, definition_id, version_id, project_id, state, failure_reason, dispatch_mode, queue_name)
		 SELECT uuidv7(), 'workflow', workflow_id, id, project_id, 'failed', 'job_error', dispatch_mode, queue_name FROM workflow_versions`,
		`UPDATE job_versions SET version_id = gen_random_uuid()`,
	} {
		_, err := api.db.Pool.Exec(ctx, query)
		require.NoError(t, err, query)
	}

	s.ids, s.own = s.rowsOf(t, s.theirs), s.rowsOf(t, s.mine)

	rec := api.internal(http.MethodPost, "/v1/api-keys", s.mine,
		`{"project_id":"`+s.mine+`","name":"sweep","scopes":["*"],"expires_in_days":1}`)
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	var created CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
	s.key = created.Key
	s.ownRunToken = generateRunToken(t, s.own["run"])
	return s
}

// rowsOf reads the id of the one seeded row of each kind of object in projectID,
// after adding the kinds the seeds leave out.
func (s *tenancySweep) rowsOf(t *testing.T, projectID string) map[string]string {
	t.Helper()
	ctx := context.Background()
	one := func(query string) string {
		var id string
		require.NoError(t, s.api.db.Pool.QueryRow(ctx, query, projectID).Scan(&id), query)
		return id
	}
	ids := map[string]string{}
	for name, table := range map[string]string{
		"secret": "secrets", "budget": "cost_budgets", "job": "jobs", "group": "job_groups",
		"env": "environments", "batch": "batch_operations", "worker": "workers", "delivery": "webhook_deliveries",
		"subscription": "webhook_subscriptions", "channel": "notification_channels", "drain": "log_drains",
		"role": "project_roles", "mapping": "oidc_claim_mappings", "resourcePolicy": "resource_policies",
		"tagPolicy": "tag_policies", "jobVersion": "job_versions", "pipeline": "pipelines",
		"pipelineVersion": "pipeline_versions", "deployment": "deployment_versions",
		"source": "event_sources", "deadLetter": "pipeline_dead_letters", "auditDeadLetter": "audit_events_deadletter",
		"auditEvent": "record_entries", "value": "big_values",
		"approval": "approvals", "approvalRoute": "approval_routes", "simulation": "pipeline_simulations",
		"workflow": "workflows", "supportGrant": "support_grants",
	} {
		column := "id"
		if table == "job_versions" || table == "pipeline_versions" {
			column = "version_id"
		}
		ids[name] = one(`SELECT coalesce((SELECT ` + column + `::text FROM ` + table + ` WHERE project_id = $1 LIMIT 1), '')`)
	}
	ids["run"] = one(`SELECT id::text FROM runs WHERE project_id = $1 AND kind = 'job'`)
	ids["pipelineRun"] = one(`SELECT id::text FROM runs WHERE project_id = $1 AND kind = 'pipeline' LIMIT 1`)
	ids["workflowRun"] = one(`SELECT id::text FROM runs WHERE project_id = $1 AND kind = 'workflow'`)
	ids["apiKey"] = one(`SELECT id::text FROM api_keys WHERE project_id = $1 ORDER BY created_at LIMIT 1`)
	ids["eventKey"] = one(`SELECT event_key FROM run_waits WHERE project_id = $1`)
	ids["sub"] = one(`SELECT s.id::text FROM event_subscriptions s JOIN event_sources e ON e.id = s.source_id WHERE e.project_id = $1`)
	ids["member"] = "u"
	ids["stepRef"] = "a"
	ids["stateKey"] = "k"

	dependsOn := testutil.MustCreateJob(t, ctx, s.api.admin, &testutil.JobOpts{ProjectID: &projectID})
	dependency := &domain.JobDependency{JobID: ids["job"], DependsOnJobID: dependsOn.ID, Condition: "completed"}
	require.NoError(t, s.api.admin.CreateJobDependency(ctx, dependency))
	ids["dependency"] = dependency.ID
	return ids
}

// tenancyRoute is the kind of object each path parameter of a route names.
func (s *tenancySweep) tenancyRoute(pattern, param string, ids map[string]string, projectID, orgID string) string {
	switch param {
	case "projectID":
		return projectID
	case "orgID":
		return orgID
	case "id":
		switch {
		case strings.HasPrefix(pattern, "/v1/webhooks/deliveries/"):
			return ids["delivery"]
		case strings.HasPrefix(pattern, "/v1/webhooks/subscriptions/"):
			return ids["subscription"]
		case strings.HasPrefix(pattern, "/v1/audit-events/"):
			return ids["auditEvent"]
		case strings.HasPrefix(pattern, "/v1/audit/deadletter/"):
			return ids["auditDeadLetter"]
		case strings.HasPrefix(pattern, "/v1/projects/"):
			return projectID
		}
	case "versionID", "fromVersionID", "toVersionID":
		if strings.HasPrefix(pattern, "/v1/jobs/") {
			return ids["jobVersion"]
		}
		return ids["pipelineVersion"]
	case "policyID":
		if strings.HasPrefix(pattern, "/v1/tag-policies/") {
			return ids["tagPolicy"]
		}
		return ids["resourcePolicy"]
	case "runID", "run_id", "otherRunID":
		switch {
		case strings.HasPrefix(pattern, "/v1/pipeline-runs/"):
			return ids["pipelineRun"]
		case strings.HasPrefix(pattern, "/v1/workflow-runs/"), strings.HasPrefix(pattern, "/v1/workflows/runs/"),
			pattern == "/sdk/v1/runs/{runID}/steps":
			// A route of workflow runs only: a job run would be refused for its kind, not its project.
			return ids["workflowRun"]
		}
		return ids["run"]
	}
	names := map[string]string{
		"secretID": "secret", "budgetID": "budget", "jobID": "job", "groupID": "group", "envID": "env",
		"batchID": "batch", "workerID": "worker", "deliveryID": "delivery", "channelID": "channel",
		"drainID": "drain", "keyID": "apiKey", "roleID": "role", "mappingID": "mapping", "userID": "member",
		"pipelineID": "pipeline", "deploymentID": "deployment", "sourceID": "source", "subID": "sub",
		"depID": "dependency", "eventKey": "eventKey", "prefix": "eventKey", "deadLetterID": "deadLetter",
		"pipelineRunID": "pipelineRun", "stepRef": "stepRef", "key": "stateKey", "valueID": "value",
		"approvalID": "approval", "routeID": "approvalRoute", "simulationID": "simulation",
		"workflowID": "workflow", "grantID": "supportGrant",
	}
	if name, ok := names[param]; ok {
		return ids[name]
	}
	return ""
}

// body is a request body that passes the route's own validation, so the answer
// comes from the ownership check and not from the shape of the request.
func (s *tenancySweep) body(method, pattern string) string {
	if method == http.MethodGet || method == http.MethodDelete {
		return ""
	}
	project := `"project_id":"` + s.mine + `"`
	bodies := map[string]string{
		"PATCH /v1/secrets/{secretID}":                                          `{"value":"v2"}`,
		"PUT /v1/projects/{projectID}/settings":                                 `{"default_run_ttl_secs":60}`,
		"PUT /v1/webhooks/url-review":                                           `{"enabled":false}`,
		"POST /v1/webhooks/url-review/approvals":                                `{"id":"00"}`,
		"PUT /v1/deliveries/pause":                                              `{"reason":"r"}`,
		"PUT /v1/projects/{projectID}/suspension":                               `{"reason":"r"}`,
		"PUT /v1/projects/{id}/audit/retention":                                 `{"retention_days":30}`,
		"PUT /v1/projects/{id}/quotas/audit-export-cap":                         `{"audit_export_cap":10}`,
		"PATCH /v1/jobs/{jobID}":                                                `{"name":"taken"}`,
		"POST /v1/jobs/{jobID}/trigger":                                         `{"payload":{}}`,
		"POST /v1/jobs/{jobID}/trigger/bulk":                                    `{"items":[{"payload":{}}]}`,
		"POST /v1/jobs/{jobID}/dependencies":                                    `{"depends_on_job_id":"` + s.own["job"] + `"}`,
		"POST /v1/jobs/{jobID}/clone":                                           `{"name":"taken","slug":"taken"}`,
		"POST /v1/jobs/{jobID}/endpoint":                                        `{"endpoint_url":"https://example.com/other"}`,
		"POST /v1/jobs/{jobID}/canary":                                          `{"source_version":1,"target_version":2,"traffic_pct":10}`,
		"PATCH /v1/jobs/{jobID}/canary":                                         `{"percentage":20}`,
		"POST /v1/pipelines/{pipelineID}/dry-run":                               `{"steps":[{"step_ref":"one","job_id":"` + s.own["job"] + `"}]}`,
		"PATCH /v1/job-groups/{groupID}":                                        `{"name":"taken"}`,
		"PATCH /v1/environments/{envID}":                                        `{"name":"taken"}`,
		"PATCH /v1/notification-channels/{channelID}":                           `{"name":"taken"}`,
		"PATCH /v1/log-drains/{drainID}":                                        `{"name":"taken"}`,
		"POST /v1/api-keys/{keyID}/rotate":                                      `{"grace_period_minutes":1}`,
		"PATCH /v1/roles/{roleID}":                                              `{"name":"taken","permissions":["jobs:read"]}`,
		"PUT /v1/pipeline-policies/{projectID}":                                 `{"max_fan_out":1,"max_depth":1}`,
		"PATCH /v1/pipelines/{pipelineID}":                                      `{"name":"taken"}`,
		"POST /v1/pipelines/{pipelineID}/clone":                                 `{"name":"taken","slug":"taken"}`,
		"PATCH /v1/pipelines/{pipelineID}/canary":                               `{"percentage":10}`,
		"POST /v1/deployments/{deploymentID}/finalize":                          `{` + project + `,"environment":"e"}`,
		"POST /v1/deployments/{deploymentID}/promote":                           `{` + project + `,"environment":"e"}`,
		"POST /v1/deployments/{deploymentID}/rollback":                          `{` + project + `,"environment":"e"}`,
		"PATCH /v1/event-sources/{sourceID}":                                    `{"name":"taken"}`,
		"POST /v1/event-sources/{sourceID}/subscribe":                           `{"target_type":"job","target_id":"` + s.own["job"] + `"}`,
		"POST /v1/events/{eventKey}/send":                                       `{"payload":{}}`,
		"POST /v1/events/prefix/{prefix}/send":                                  `{"payload":{}}`,
		"POST /v1/runs/{runID}/reschedule":                                      `{"scheduled_at":"2099-01-01T00:00:00Z"}`,
		"POST /v1/runs/{runID}/debug":                                           `{"debug_mode":true}`,
		"PUT /v1/organizations/{orgID}/members/{userID}":                        `{"role":"member"}`,
		"POST /v1/pipeline-runs/{pipelineRunID}/steps/{stepRef}/approve":        `{"approver":"u"}`,
		"POST /v1/pipeline-runs/{pipelineRunID}/steps/{stepRef}/skip":           `{"reason":"r"}`,
		"POST /v1/pipeline-runs/{pipelineRunID}/steps/{stepRef}/force-complete": `{"output":{}}`,
		"POST /v1/approvals/{approvalID}/decide":                                `{"verdict":"approve","reason_code":"ok"}`,
		"PUT /v1/approval-routes/{routeID}":                                     `{"name":"taken","risk_tier":"write","approvers":["u"],"timeout_secs":60}`,
		"POST /v1/admin/dlq/{run_id}/replay":                                    `{"reason":"r"}`,
		"POST /v1/admin/dlq/{run_id}/unmask":                                    `{"reason":"r"}`,
		"POST /v1/admin/dlq/{run_id}/purge":                                     `{"reason":"r"}`,
	}
	if body, ok := bodies[method+" "+pattern]; ok {
		return body
	}
	return `{}`
}

// query is the query string a route needs before it looks at the object.
func (s *tenancySweep) query(pattern string) string {
	switch {
	case strings.HasPrefix(pattern, "/v1/analytics/"):
		now := time.Now().UTC()
		return "?from=" + now.Add(-24*time.Hour).Format(time.RFC3339) + "&to=" + now.Add(time.Hour).Format(time.RFC3339)
	case strings.HasPrefix(pattern, "/v1/cost-budgets/"), strings.HasPrefix(pattern, "/v1/cost-holds/"):
		return "?project_id=" + s.mine
	}
	return ""
}

type tenancyAnswer struct {
	status  int
	message string
}

func (a tenancyAnswer) String() string { return fmt.Sprintf("%d %s", a.status, a.message) }

func (s *tenancySweep) send(caller, method, path, body string) tenancyAnswer {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	switch caller {
	case "key":
		req.Header.Set("Authorization", "Bearer "+s.key)
	case "internal":
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", s.mine)
	case "owner":
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", s.theirs)
	case "run token":
		req.Header.Set("Authorization", "Bearer "+s.ownRunToken)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	s.api.srv.ServeHTTP(rec, req)

	var envelope struct {
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err == nil && envelope.Error != nil {
		return tenancyAnswer{rec.Code, envelope.Error.Message}
	}
	return tenancyAnswer{rec.Code, strings.TrimSpace(rec.Body.String())}
}

// platformRoute reports a route the internal secret alone may call. It acts for
// the platform, across projects, so it is swept with the tenant's key only.
func platformRoute(pattern string) bool {
	return strings.HasSuffix(pattern, "/suspension") ||
		strings.HasPrefix(pattern, "/v1/audit/") ||
		strings.HasPrefix(pattern, "/v1/projects/{id}/") ||
		strings.HasPrefix(pattern, "/v1/organizations/{orgID}/members")
}

// snapshot digests the other project's rows, so a refused write that wrote
// anyway shows up.
func (s *tenancySweep) snapshot(t *testing.T) map[string]string {
	t.Helper()
	digests := map[string]string{}
	for _, seed := range testutil.TenantSeeds {
		where, args := ` WHERE t.project_id::text = $1`, []any{s.theirs}
		switch seed.Table {
		case "event_subscriptions", "job_slo_evaluations":
			where, args = "", nil
		case "event_outbox", "usage_daily", "usage_leases":
			continue
		}
		var digest string
		require.NoError(t, s.api.db.Pool.QueryRow(context.Background(),
			`SELECT count(*)::text || ':' || coalesce(md5(string_agg(t::text, ',' ORDER BY t::text)), '') FROM `+seed.Table+` t`+where, args...,
		).Scan(&digest), seed.Table)
		digests[seed.Table] = digest
	}
	return digests
}

type tenancyCase struct{ method, pattern, path, label string }

func (s *tenancySweep) cases(t *testing.T) []tenancyCase {
	t.Helper()
	var cases []tenancyCase
	require.NoError(t, chi.Walk(s.api.srv.router, func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		pattern = strings.TrimSuffix(strings.ReplaceAll(pattern, "/*", ""), "/")
		if !tenancyParam.MatchString(pattern) || strings.HasPrefix(pattern, "/debug") {
			return nil
		}
		fill := func(own int) string {
			position := 0
			return tenancyParam.ReplaceAllStringFunc(pattern, func(token string) string {
				param := strings.Trim(token, "{}")
				ids, projectID, orgID := s.ids, s.theirs, s.theirOrg
				if position < own {
					ids, projectID, orgID = s.own, s.mine, s.myOrg
				}
				position++
				value := s.tenancyRoute(pattern, param, ids, projectID, orgID)
				require.NotEmpty(t, value, "%s %s: no object for %q; add it to the sweep", method, pattern, param)
				return value
			})
		}
		query := s.query(pattern)
		cases = append(cases, tenancyCase{method, pattern, fill(0) + query, method + " " + pattern})
		// A route below an object of the caller's own, naming another project's child.
		params := tenancyParam.FindAllString(pattern, -1)
		if len(params) > 1 && params[len(params)-1] != "{stepRef}" && !strings.HasPrefix(pattern, "/sdk/") {
			cases = append(cases, tenancyCase{method, pattern, fill(len(params)-1) + query, method + " " + pattern + " (own parent)"})
		}
		return nil
	}))
	slices.SortFunc(cases, func(a, b tenancyCase) int { return strings.Compare(a.label, b.label) })
	return slices.CompactFunc(cases, func(a, b tenancyCase) bool { return a.label == b.label })
}

// TestAnotherProjectsObjectIsRefused_DBG007 sends every route that takes an object id
// the id of another project's object, as an API key of the caller's project with
// every scope, as the internal secret naming that project, and as a run token of
// another run. Each answer is pinned, with its message, in the golden file. A
// success is listed there only where it carries none of the other project's
// rows, and no row of that project changes. A route added later fails until it
// is in the golden file.
func TestAnotherProjectsObjectIsRefused_DBG007(t *testing.T) {
	s := newTenancySweep(t)
	before := s.snapshot(t)

	var lines []string
	for _, c := range s.cases(t) {
		body := s.body(c.method, c.pattern)
		callers := []string{"key", "internal"}
		switch {
		case strings.HasPrefix(c.pattern, "/sdk/"):
			callers = []string{"run token"}
		case platformRoute(c.pattern):
			callers = []string{"key"}
		}
		for _, caller := range callers {
			answer := s.send(caller, c.method, c.path, body)
			assert.NotEqual(t, http.StatusInternalServerError, answer.status, "%s as %s: %s", c.label, caller, answer.message)
			lines = append(lines, fmt.Sprintf("%s | %s | %s", c.label, caller, answer))
		}
	}
	got := strings.Join(lines, "\n") + "\n"
	for name, id := range s.ids {
		if name != "member" && name != "stepRef" && name != "stateKey" && id != "" {
			got = strings.ReplaceAll(got, id, "<their "+name+">")
		}
	}
	for name, id := range s.own {
		if name != "member" && name != "stepRef" && name != "stateKey" && id != "" {
			got = strings.ReplaceAll(got, id, "<own "+name+">")
		}
	}
	got = regexp.MustCompile(`"event_id":"[0-9a-f-]+","event_key":"[^"]+"`).ReplaceAllString(got, `<a new event of the caller>`)
	got = strings.ReplaceAll(strings.ReplaceAll(got, s.theirs, "<their project>"), s.mine, "<own project>")

	t.Run("ACC-184 another project's id is refused as it was", func(t *testing.T) {
		if *updateTenancySweep {
			require.NoError(t, os.WriteFile(tenancyGolden, []byte(got), 0o600))
		}
		want, err := os.ReadFile(tenancyGolden)
		require.NoError(t, err)
		assert.Equal(t, strings.Split(string(want), "\n"), strings.Split(got, "\n"))
	})
	t.Run("ACC-185 no row of the other project changes", func(t *testing.T) {
		assert.Equal(t, before, s.snapshot(t))
	})
	t.Run("ACC-186 the ids swept name rows their own project reads", func(t *testing.T) {
		for _, c := range s.cases(t) {
			if c.method != http.MethodGet || !strings.HasPrefix(c.pattern, "/v1/") || strings.HasSuffix(c.label, ")") ||
				strings.Contains(c.pattern, "stream") || strings.HasPrefix(c.pattern, "/v1/organizations/") || platformRoute(c.pattern) {
				continue
			}
			// These read something the row may not have.
			if strings.HasSuffix(c.pattern, "/compensation-plan") || c.pattern == "/v1/pipelines/{pipelineID}/canary" ||
				c.pattern == "/v1/pipelines/{pipelineID}/draft" ||
				c.pattern == "/v1/runs/{runID}/payload" || c.pattern == "/v1/runs/{runID}/result" {
				continue
			}
			// The management secret opens no debug bundle (DBG-036).
			if c.pattern == "/v1/runs/{runID}/debug-bundle" {
				continue
			}
			answer := s.send("owner", c.method, c.path, "")
			assert.NotEqual(t, http.StatusNotFound, answer.status, "%s: %s", c.label, answer.message)
		}
	})
}
