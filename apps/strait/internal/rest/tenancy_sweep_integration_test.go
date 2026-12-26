//go:build integration

package rest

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
	"strait/internal/publicid/publicidtest"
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
		Permission: domain.PermissionApprovalsDecide, Reads: queries, Runs: runs, Channels: []approvals.Channel{approvals.Dashboard{}},
		CallerRecordsRefusals: true,
	})
	require.NoError(t, err)
	api.srv.approvals = service
	// The workflow routes reach the store instead of their 503. A run is never created: every id names another
	// project's object, which is not found first.
	api.srv.workflows, err = workflows.New(workflows.Config{Store: queries, CheckURL: httputil.AllowPrivate(true).Validate})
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
		`UPDATE job_versions SET version_id = uuidv7()`,
		// A wait has a UUID; the seed of every table gives it a readable one.
		`UPDATE run_waits SET id = uuidv7()`,
	} {
		_, err := api.db.Pool.Exec(ctx, query)
		require.NoError(t, err, query)
	}

	s.ids, s.own = s.rowsOf(t, s.theirs), s.rowsOf(t, s.mine)

	rec := api.internal(http.MethodPost, "/v2/api-keys", s.mine,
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
		"schedule": "schedules", "event": "events", "workflowVersion": "workflow_versions",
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
	ids["wait"] = one(`SELECT id::text FROM run_waits WHERE project_id = $1`)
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

// tenancyRoute is the id of the object a path parameter of a route names. A parameter is named after the kind of
// its object, so the name alone tells which. A run is a job run where a route takes every kind.
func (s *tenancySweep) tenancyRoute(pattern, param string, ids map[string]string, projectID, orgID string) string {
	switch param {
	case "project_id":
		return projectID
	case "organization_id":
		return orgID
	case "url_review_id":
		return testutil.ID("url-review") // No delivery waits for a review.
	case "run_id":
		if pattern == "/v2/sdk/runs/{run_id}/steps" {
			// A route of workflow runs only: a job run would be refused for its kind, not its project.
			return ids["workflowRun"]
		}
		return ids["run"]
	}
	return ids[map[string]string{
		"api_key_id": "apiKey", "approval_id": "approval", "approval_route_id": "approvalRoute",
		"audit_dead_letter_id": "auditDeadLetter", "audit_event_id": "auditEvent", "bulk_trigger_id": "batch",
		"cost_budget_id": "budget", "deployment_id": "deployment", "environment_id": "env", "event_source_id": "source",
		"event_trigger_id": "sub", "job_dependency_id": "dependency", "job_group_id": "group", "job_id": "job",
		"job_version_id": "jobVersion", "log_drain_id": "drain", "memory_key": "stateKey", "state_key": "stateKey",
		"notification_channel_id": "channel", "oidc_mapping_id": "mapping",
		"pipeline_dead_letter_id": "deadLetter", "pipeline_id": "pipeline",
		"pipeline_simulation_id": "simulation", "pipeline_version_id": "pipelineVersion",
		"resource_policy_id": "resourcePolicy", "role_id": "role", "secret_id": "secret", "step_ref": "stepRef",
		"support_grant_id": "supportGrant", "tag_policy_id": "tagPolicy", "user_id": "member", "value_id": "value",
		"wait_id": "wait", "webhook_delivery_id": "delivery", "webhook_subscription_id": "subscription",
		"worker_id": "worker", "workflow_id": "workflow", "schedule_id": "schedule",
		"event_id": "event", "workflow_version_id": "workflowVersion",
	}[param]]
}

// body is a request body that passes the route's own validation, so the answer
// comes from the ownership check and not from the shape of the request.
func (s *tenancySweep) body(method, pattern string) string {
	if method == http.MethodGet || method == http.MethodDelete {
		return ""
	}
	project := `"project_id":"` + s.mine + `"`
	bodies := map[string]string{
		"POST /v2/schedules":                                                 `{"target":{"kind":"job","id":"` + s.own["job"] + `"},"name":"n","cron":"@hourly"}`,
		"PATCH /v2/schedules/{schedule_id}":                                  `{"name":"taken"}`,
		"PATCH /v2/workflows/{workflow_id}":                                  `{"enabled":false}`,
		"PATCH /v2/event-triggers/{event_trigger_id}":                        `{"enabled":false}`,
		"PATCH /v2/webhook-subscriptions/{webhook_subscription_id}":          `{"enabled":false}`,
		"PATCH /v2/secrets/{secret_id}":                                      `{"value":"v2"}`,
		"PATCH /v2/settings/general":                                         `{"max_lineage_depth":5}`,
		"PATCH /v2/settings/url-review":                                      `{"enabled":false}`,
		"POST /v2/instance/deliveries/pause":                                 `{"reason":"r"}`,
		"PATCH /v2/instance/projects/{project_id}/audit-export-cap":          `{"row_cap":10}`,
		"PATCH /v2/jobs/{job_id}":                                            `{"name":"taken"}`,
		"POST /v2/jobs/{job_id}/trigger":                                     `{"payload":{}}`,
		"POST /v2/jobs/{job_id}/bulk-trigger":                                `{"items":[{"payload":{}}]}`,
		"POST /v2/jobs/{job_id}/dependencies":                                `{"depends_on_job_id":"` + s.own["job"] + `"}`,
		"POST /v2/jobs/{job_id}/clone":                                       `{"name":"taken","slug":"taken"}`,
		"PATCH /v2/jobs/{job_id}/endpoint":                                   `{"endpoint_url":"https://example.com/other"}`,
		"POST /v2/jobs/{job_id}/canary":                                      `{"source_version":1,"target_version":2,"traffic_pct":10}`,
		"PATCH /v2/jobs/{job_id}/canary":                                     `{"traffic_pct":20}`,
		"POST /v2/pipelines/{pipeline_id}/dry-run":                           `{"steps":[{"step_ref":"one","job_id":"` + s.own["job"] + `"}]}`,
		"PATCH /v2/job-groups/{job_group_id}":                                `{"name":"taken"}`,
		"PATCH /v2/environments/{environment_id}":                            `{"name":"taken"}`,
		"PATCH /v2/notification-channels/{notification_channel_id}":          `{"name":"taken"}`,
		"PATCH /v2/log-drains/{log_drain_id}":                                `{"name":"taken"}`,
		"POST /v2/api-keys/{api_key_id}/rotate":                              `{"grace_period_secs":60}`,
		"PATCH /v2/roles/{role_id}":                                          `{"name":"taken","permissions":["jobs:read"]}`,
		"PATCH /v2/settings/pipelines":                                       `{"max_fan_out":1,"max_depth":1}`,
		"PATCH /v2/pipelines/{pipeline_id}":                                  `{"name":"taken"}`,
		"POST /v2/pipelines/{pipeline_id}/canary":                            `{"source_version":1,"target_version":2,"traffic_pct":10}`,
		"PUT /v2/members/{user_id}":                                          `{"role_id":"` + s.ids["role"] + `"}`,
		"POST /v2/pipelines/{pipeline_id}/clone":                             `{"name":"taken","slug":"taken"}`,
		"PATCH /v2/pipelines/{pipeline_id}/canary":                           `{"traffic_pct":10}`,
		"POST /v2/deployments/{deployment_id}/finalize":                      `{` + project + `,"environment":"e"}`,
		"POST /v2/deployments/{deployment_id}/promote":                       `{` + project + `,"environment":"e"}`,
		"POST /v2/deployments/{deployment_id}/rollback":                      `{` + project + `,"environment":"e"}`,
		"PATCH /v2/event-sources/{event_source_id}":                          `{"name":"taken"}`,
		"POST /v2/event-triggers":                                            `{"target":{"kind":"job","id":"` + s.own["job"] + `"}}`,
		"POST /v2/events":                                                    `{"payload":{}}`,
		"POST /v2/runs/{run_id}/reschedule":                                  `{"scheduled_at":"2099-01-01T00:00:00Z"}`,
		"PATCH /v2/runs/{run_id}":                                            `{"debug_mode":true}`,
		"POST /v2/runs/{run_id}/replay":                                      `{"from":"start"}`,
		"PUT /v2/instance/organizations/{organization_id}/members/{user_id}": memberBody("member"),
		"POST /v2/runs/{run_id}/steps/{step_ref}/skip":                       `{"reason":"r"}`,
		"POST /v2/runs/{run_id}/steps/{step_ref}/force-complete":             `{"result":{}}`,
		"POST /v2/approvals/{approval_id}/decide":                            `{"verdict":"approve","reason_code":"ok"}`,
		"PATCH /v2/approval-routes/{approval_route_id}":                      `{"name":"taken","risk_tier":"write","approvers":["u"],"timeout_secs":60}`,
	}
	if body, ok := bodies[method+" "+pattern]; ok {
		return body
	}
	return `{}`
}

// query is the query string a route needs before it looks at the object.
func (s *tenancySweep) query(pattern string) string {
	switch {
	case strings.HasPrefix(pattern, "/v2/analytics/"), strings.HasSuffix(pattern, "/export"):
		now := time.Now().UTC()
		return "?from=" + now.Add(-24*time.Hour).Format(time.RFC3339) + "&to=" + now.Add(time.Hour).Format(time.RFC3339) +
			"&job_id=" + s.ids["job"] + "&job_ids=" + s.ids["job"] + "&pipeline_id=" + s.ids["pipeline"]
	case pattern == "/v2/resource-policies":
		return "?resource_type=job&resource_id=" + s.ids["job"]
	case strings.HasPrefix(pattern, "/v2/cost-budgets/"), strings.HasPrefix(pattern, "/v2/cost-holds/"):
		return "?project_id=" + s.mine
	case pattern == "/v2/runs/{run_id}/compare":
		return "?with_run_id=" + s.ids["pipelineRun"]
	case pattern == "/v2/pipelines/{pipeline_id}/diff":
		return "?from_version_id=" + s.ids["pipelineVersion"] + "&to_version_id=" + s.ids["pipelineVersion"]
	}
	return ""
}

type tenancyAnswer struct {
	status  int
	message string
}

func (a tenancyAnswer) String() string { return fmt.Sprintf("%d %s", a.status, a.message) }

func (s *tenancySweep) send(caller, method, path, body string) tenancyAnswer {
	rec := s.request(caller, method, path, body)

	var envelope struct {
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err == nil && envelope.Error != nil {
		return tenancyAnswer{rec.Code, envelope.Error.Message}
	}
	return tenancyAnswer{rec.Code, strings.TrimSpace(string(publicidtest.Stored(rec.Body.Bytes())))}
}

func (s *tenancySweep) request(caller, method, path, body string) *httptest.ResponseRecorder {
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
	s.api.srv.ServeHTTP(rec, publicidtest.Request(req))
	return rec
}

// platformRoute reports a route the internal secret alone may call. It acts for
// the platform, across projects, so it is swept with the tenant's key only.
func platformRoute(pattern string) bool { return strings.HasPrefix(pattern, "/v2/instance/") }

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
		path := fill(0)
		cases = append(cases, tenancyCase{method, pattern, path + query, method + " " + pattern})
		if strings.HasPrefix(pattern, "/v2/runs/{run_id}") || strings.HasPrefix(pattern, "/v2/dead-letters/{run_id}") {
			// A route of runs takes every kind, and each kind is read by queries of its own.
			for kind, name := range map[string]string{"pipelineRun": "pipeline run", "workflowRun": "workflow run"} {
				ofKind := strings.Replace(path, s.ids["run"], s.ids[kind], 1)
				cases = append(cases, tenancyCase{method, pattern, ofKind + query, method + " " + pattern + " (" + name + ")"})
			}
		}
		// A route below an object of the caller's own, naming another project's child.
		params := tenancyParam.FindAllString(pattern, -1)
		if len(params) > 1 && params[len(params)-1] != "{step_ref}" && !strings.HasPrefix(pattern, "/v2/sdk/") {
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
		case strings.HasPrefix(c.pattern, "/v2/sdk/"):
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
			if c.method != http.MethodGet || strings.HasPrefix(c.pattern, "/v2/sdk/") || strings.HasSuffix(c.label, ")") ||
				strings.Contains(c.pattern, "stream") || strings.HasPrefix(c.pattern, "/v2/organizations/") || platformRoute(c.pattern) {
				continue
			}
			// These read something the row may not have.
			if strings.HasSuffix(c.pattern, "/compensation-plan") || c.pattern == "/v2/pipelines/{pipeline_id}/canary" ||
				c.pattern == "/v2/pipelines/{pipeline_id}/draft" ||
				c.pattern == "/v2/runs/{run_id}/payload" || c.pattern == "/v2/runs/{run_id}/result" {
				continue
			}
			// The management secret opens no debug bundle (DBG-036).
			if c.pattern == "/v2/runs/{run_id}/debug-bundle" {
				continue
			}
			answer := s.send("owner", c.method, c.path, "")
			assert.NotEqual(t, http.StatusNotFound, answer.status, "%s: %s", c.label, answer.message)
		}
	})
}
