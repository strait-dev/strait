//go:build integration

package rest

import (
	"encoding/json"
	"encoding/json/jsontext"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflowclient"
	"strait/internal/workflows"
)

const (
	syncSecret      = "whsec_sync_test_0123456789abcdef0123456789"
	syncOtherSecret = "whsec_sync_other_0123456789abcdef012345678"
)

// syncFixture is the API with the workflows service and an endpoint served by the reference serve(), whose answer a
// test can change between syncs.
type syncFixture struct {
	*areaRoutes
	endpoint *httptest.Server
	handler  atomic.Pointer[http.Handler]
	describe atomic.Int32
	// key may sync and write secrets; deployer may only sync.
	key, deployer string
}

func newSyncFixture(t *testing.T) *syncFixture {
	t.Helper()
	f := &syncFixture{areaRoutes: newAreaRoutes(t)}
	f.srv.encryptor = roundTripEncryptor{}
	// The endpoint listens on 127.0.0.1, which a deployment reaches only with ALLOW_PRIVATE_ENDPOINTS.
	f.srv.config.AllowPrivateEndpoints = true
	queries, ok := f.srv.store.(*store.Queries)
	require.True(t, ok)
	var err error
	f.srv.workflows, err = workflows.New(workflows.Config{
		Store: queries, CheckURL: httputil.AllowPrivate(true).Validate, AllowPrivateEndpoints: true,
	})
	require.NoError(t, err)
	f.endpoint = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(workflowclient.HeaderCall) != "" {
			f.describe.Add(1)
		}
		(*f.handler.Load()).ServeHTTP(w, r)
	}))
	t.Cleanup(f.endpoint.Close)
	f.key = f.areaRoutes.key(t, f.project, "", domain.PermissionDeploymentsWrite, domain.PermissionSecretsWrite)
	f.deployer = f.areaRoutes.key(t, f.project, "", domain.PermissionDeploymentsWrite)
	return f
}

// serves makes the endpoint the reference serve() of one code version, with this secret and this description.
func (f *syncFixture) serves(secret, codeVersion string, describe *workflowclient.Description) {
	workflowsOf := map[string]workflowclient.Workflow{}
	for _, w := range describe.Workflows {
		workflowsOf[w.Slug] = func(*workflowclient.Context, jsontext.Value) (any, error) { return "done", nil }
	}
	var h http.Handler = workflowclient.NewHandler(workflowclient.Options{
		Secrets: []string{secret}, API: "http://127.0.0.1:1", CodeVersion: codeVersion,
		Workflows: workflowsOf, Describe: describe,
	})
	f.handler.Store(&h)
}

func (f *syncFixture) servesHandler(h http.Handler) { f.handler.Store(&h) }

// sync sends POST /v2/endpoints/sync with key, and an idempotency key when one is given.
func (f *syncFixture) sync(key string, body map[string]any, idempotencyKey string) *httptest.ResponseRecorder {
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	header := http.Header{"Authorization": {"Bearer " + key}}
	if idempotencyKey != "" {
		header.Set("Idempotency-Key", idempotencyKey)
	}
	return f.call(http.MethodPost, syncPath, string(raw), header)
}

func (f *syncFixture) body(secret string) map[string]any {
	body := map[string]any{"url": f.endpoint.URL, "environment": "staging"}
	if secret != "" {
		body["signing_secret"] = secret
	}
	return body
}

// currentCode is the code version new runs of the workflow of the environment start on.
func (f *syncFixture) currentCode(t *testing.T, slug string) string {
	t.Helper()
	var code string
	require.NoError(t, f.db.Pool.QueryRow(t.Context(), `SELECT v.code_version FROM workflows w
		JOIN workflow_versions v ON v.id = w.current_version_id
		WHERE w.project_id = $1 AND w.environment_id = $2 AND w.slug = $3`, f.project, f.env, slug).Scan(&code))
	return code
}

func (f *syncFixture) workflowsOfEnv(t *testing.T) int {
	t.Helper()
	return f.count(t, `SELECT count(*) FROM workflows WHERE project_id = $1 AND environment_id = $2`, f.project, f.env)
}

// syncRefusal is the error of a refused sync.
func syncRefused(t *testing.T, rec *httptest.ResponseRecorder, status int) APIError {
	t.Helper()
	require.Equal(t, status, rec.Code, rec.Body.String())
	var answer struct{ Error APIError }
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
	return answer.Error
}

func invoiceDescription(jobSchema string) *workflowclient.Description {
	desc := &workflowclient.Description{
		SDK:       "@strait/ts@0.7.0",
		Workflows: []workflowclient.DescribedWorkflow{{Slug: "send-invoice", Name: "Send invoice"}, {Slug: "nightly-report"}},
		Jobs:      []workflowclient.DescribedJob{{Slug: "resize-image"}},
	}
	if jobSchema != "" {
		desc.Jobs[0].InputSchema = jsontext.Value(jobSchema)
	}
	return desc
}

func items(entries []SyncedItem) map[string]string {
	out := make(map[string]string, len(entries))
	for _, e := range entries {
		out[e.Slug] = e.Status
	}
	return out
}

// CLI-036: the first sync of an endpoint registers its code version, workflows and jobs and answers created; the
// same code again answers unchanged everywhere and writes nothing. The job row is the one the SDK makes: slug as its
// name, the endpoint with ?strait_job=, the input schema as payload_schema, in the environment of the sync.
func TestCLI036_SyncCreatesThenAnswersUnchanged(t *testing.T) {
	f := newSyncFixture(t)
	f.serves(syncSecret, "3f9c2ab", invoiceDescription(`{"type":"object"}`))

	first := answered[SyncEndpointResponse](t, f.sync(f.key, f.body(syncSecret), ""), http.StatusOK)
	assert.Equal(t, "created", first.Status)
	assert.Equal(t, "3f9c2ab", first.CodeVersion)
	assert.Equal(t, f.endpoint.URL, first.URL)
	assert.Empty(t, first.PerBuildURL)
	assert.Equal(t, map[string]string{"send-invoice": "created", "nightly-report": "created"}, items(first.Workflows))
	assert.Equal(t, map[string]string{"resize-image": "created"}, items(first.Jobs))
	assert.Empty(t, first.MissingWorkflows)
	assert.NotNil(t, first.MissingWorkflows, "missing_workflows is always present")
	assert.Equal(t, "3f9c2ab", f.currentCode(t, "send-invoice"))

	var name, endpointURL, envID string
	var schema json.RawMessage
	require.NoError(t, f.db.Pool.QueryRow(t.Context(), `SELECT name, endpoint_url, environment_id::text, payload_schema
		FROM jobs WHERE project_id = $1 AND slug = 'resize-image'`, f.project).Scan(&name, &endpointURL, &envID, &schema))
	assert.Equal(t, "resize-image", name)
	assert.Equal(t, f.endpoint.URL+"?strait_job=resize-image", endpointURL)
	assert.Equal(t, f.env, envID)
	assert.JSONEq(t, `{"type":"object"}`, string(schema))

	// The next sync needs no secret: Strait signs with the one it holds for the address.
	again := answered[SyncEndpointResponse](t, f.sync(f.deployer, f.body(""), ""), http.StatusOK)
	assert.Equal(t, "unchanged", again.Status)
	assert.Equal(t, map[string]string{"send-invoice": "unchanged", "nightly-report": "unchanged"}, items(again.Workflows))
	assert.Equal(t, map[string]string{"resize-image": "unchanged"}, items(again.Jobs))
}

// CLI-037: a sync always makes the synced code version current, so a sync of an older build rolls back, and a job
// whose schema changed is updated.
func TestCLI037_SyncOfAnOlderBuildMakesItCurrentAgain(t *testing.T) {
	f := newSyncFixture(t)
	f.serves(syncSecret, "v1", invoiceDescription(""))
	require.Equal(t, "created", answered[SyncEndpointResponse](t, f.sync(f.key, f.body(syncSecret), ""), http.StatusOK).Status)
	f.serves(syncSecret, "v2", invoiceDescription(`{"type":"object","required":["url"]}`))
	second := answered[SyncEndpointResponse](t, f.sync(f.deployer, f.body(""), ""), http.StatusOK)
	assert.Equal(t, "created", second.Status)
	assert.Equal(t, map[string]string{"resize-image": "updated"}, items(second.Jobs))
	assert.Equal(t, "v2", f.currentCode(t, "send-invoice"))

	f.serves(syncSecret, "v1", invoiceDescription(`{"type":"object","required":["url"]}`))
	rollback := answered[SyncEndpointResponse](t, f.sync(f.deployer, f.body(""), ""), http.StatusOK)
	assert.Equal(t, "updated", rollback.Status)
	assert.Equal(t, map[string]string{"send-invoice": "updated", "nightly-report": "updated"}, items(rollback.Workflows))
	assert.Equal(t, map[string]string{"resize-image": "unchanged"}, items(rollback.Jobs))
	assert.Equal(t, "v1", f.currentCode(t, "send-invoice"))
	assert.Equal(t, "v1", f.currentCode(t, "nightly-report"))
}

// CLI-038: workflows the environment has that the endpoint no longer answers with are listed, and stay.
func TestCLI038_SyncListsMissingWorkflowsAndKeepsThem(t *testing.T) {
	f := newSyncFixture(t)
	f.serves(syncSecret, "v1", invoiceDescription(""))
	answered[SyncEndpointResponse](t, f.sync(f.key, f.body(syncSecret), ""), http.StatusOK)
	f.serves(syncSecret, "v2", &workflowclient.Description{Workflows: []workflowclient.DescribedWorkflow{{Slug: "send-invoice"}}})
	out := answered[SyncEndpointResponse](t, f.sync(f.deployer, f.body(""), ""), http.StatusOK)
	assert.Equal(t, []string{"nightly-report"}, out.MissingWorkflows)
	assert.Equal(t, 2, f.workflowsOfEnv(t), "a missing workflow is not removed")
	assert.Equal(t, "v1", f.currentCode(t, "nightly-report"))
}

// CLI-039: every refusal of a sync answers its code and registers nothing.
func TestCLI039_SyncRefusalsRegisterNothing(t *testing.T) {
	f := newSyncFixture(t)
	f.serves(syncSecret, "v1", invoiceDescription(""))
	other := &domain.Environment{ProjectID: f.project, Name: "Production", Slug: "production"}
	require.NoError(t, f.admin.CreateEnvironment(t.Context(), testutil.AccessProjectScope(f.project), other))
	prodKey := f.areaRoutes.key(t, f.project, other.ID, domain.PermissionDeploymentsWrite, domain.PermissionSecretsWrite)
	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()

	cases := []struct {
		name   string
		key    string
		body   map[string]any
		before func()
		status int
		code   string
		field  string
	}{
		{name: "a new endpoint without its secret", key: f.key, body: f.body(""), status: http.StatusUnprocessableEntity, code: workflows.CodeSigningSecretRequired, field: "signing_secret"},
		{name: "a secret the endpoint does not hold", key: f.key, body: f.body(syncOtherSecret), status: http.StatusBadGateway, code: workflows.CodeDescribeSignatureInvalid},
		{name: "an endpoint nothing listens at", key: f.key, body: map[string]any{"url": closedURL, "environment": "staging", "signing_secret": syncSecret}, status: http.StatusBadGateway, code: workflows.CodeEndpointUnreachable},
		{name: "an endpoint that fails", key: f.key, body: f.body(syncSecret), before: func() {
			f.servesHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }))
		}, status: http.StatusBadGateway, code: workflows.CodeEndpointUnreachable},
		{name: "an answer of another protocol", key: f.key, body: f.body(syncSecret), before: func() {
			f.servesHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"protocol":"9.0","sdk":"x@1","code_version":"v1","url":null,"workflows":[{"slug":"a"}],"jobs":[]}`))
			}))
		}, status: http.StatusUnprocessableEntity, code: workflows.CodeDescribeInvalid, field: "protocol"},
		{name: "an answer over the limit of workflows", key: f.key, body: f.body(syncSecret), before: func() {
			many := make([]workflowclient.DescribedWorkflow, domain.MaxWorkflowsPerRegistration+1)
			for i := range many {
				many[i].Slug = "wf-" + strconv.Itoa(i)
			}
			f.serves(syncSecret, "v1", &workflowclient.Description{Workflows: many})
		}, status: http.StatusUnprocessableEntity, code: workflows.CodeDescribeInvalid, field: "workflows"},
		{name: "an answer that is not JSON", key: f.key, body: f.body(syncSecret), before: func() {
			f.servesHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`<html>`)) }))
		}, status: http.StatusUnprocessableEntity, code: workflows.CodeDescribeInvalid},
		{name: "an address the SSRF guard refuses", key: f.key, body: map[string]any{"url": "http://169.254.169.254/latest", "environment": "staging", "signing_secret": syncSecret}, status: http.StatusUnprocessableEntity, code: workflows.CodeSSRFBlocked, field: "url"},
		{name: "an environment the project does not have", key: f.key, body: map[string]any{"url": f.endpoint.URL, "environment": "nope", "signing_secret": syncSecret}, status: http.StatusNotFound, code: workflows.CodeEnvironmentNotFound, field: "environment"},
		{name: "a key of another environment", key: prodKey, body: f.body(syncSecret), status: http.StatusForbidden, code: ErrorCodeForbidden},
		{name: "a secret from a key that may not write secrets", key: f.deployer, body: f.body(syncSecret), status: http.StatusForbidden, code: ErrorCodeForbidden},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f.serves(syncSecret, "v1", invoiceDescription(""))
			if c.before != nil {
				c.before()
			}
			refused := syncRefused(t, f.sync(c.key, c.body, ""), c.status)
			assert.Equal(t, c.code, refused.Code, refused.Message)
			if c.field != "" {
				assert.Equal(t, c.field, refused.Field)
			}
			assert.Zero(t, f.workflowsOfEnv(t), "a refused sync registers no workflow")
			assert.Zero(t, f.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1 AND slug = 'resize-image'`, f.project))
			assert.Zero(t, f.count(t, `SELECT count(*) FROM workflow_endpoints WHERE project_id = $1`, f.project))
		})
	}
}

// CLI-040: a sync sent again with its idempotency key answers the first answer and calls the endpoint no more.
func TestCLI040_SyncRepeatedWithItsKeyReplaysTheAnswer(t *testing.T) {
	f := newSyncFixture(t)
	f.serves(syncSecret, "v1", invoiceDescription(""))
	first := f.sync(f.key, f.body(syncSecret), "sync_0123456789abcdef0123456789abcdef")
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	calls := f.describe.Load()
	again := f.sync(f.key, f.body(syncSecret), "sync_0123456789abcdef0123456789abcdef")
	require.Equal(t, http.StatusOK, again.Code, again.Body.String())
	assert.JSONEq(t, first.Body.String(), again.Body.String())
	assert.Equal(t, calls, f.describe.Load(), "the repeat makes no describe call")
	assert.Equal(t, "created", answered[SyncEndpointResponse](t, again, http.StatusOK).Status)
}

// CLI-042: a build with a per-build URL is registered there, and the address the sync names keeps the secret, so the
// next sync of the next build needs none.
func TestCLI042_SyncRegistersThePerBuildURL(t *testing.T) {
	f := newSyncFixture(t)
	build := func(code string) *workflowclient.Description {
		desc := invoiceDescription("")
		desc.URL = f.endpoint.URL + "/build-" + code
		return desc
	}
	f.serves(syncSecret, "b1", build("b1"))
	first := answered[SyncEndpointResponse](t, f.sync(f.key, f.body(syncSecret), ""), http.StatusOK)
	assert.Equal(t, f.endpoint.URL+"/build-b1", first.PerBuildURL)
	assert.Equal(t, f.endpoint.URL, first.URL)
	var registered string
	require.NoError(t, f.db.Pool.QueryRow(t.Context(), `SELECT e.url FROM workflows w
		JOIN workflow_versions v ON v.id = w.current_version_id JOIN workflow_endpoints e ON e.id = v.endpoint_id
		WHERE w.project_id = $1 AND w.slug = 'send-invoice'`, f.project).Scan(&registered))
	assert.Equal(t, f.endpoint.URL+"/build-b1", registered)
	var jobURL string
	require.NoError(t, f.db.Pool.QueryRow(t.Context(), `SELECT endpoint_url FROM jobs WHERE project_id = $1 AND slug = 'resize-image'`, f.project).Scan(&jobURL))
	assert.Equal(t, f.endpoint.URL+"/build-b1?strait_job=resize-image", jobURL)

	f.serves(syncSecret, "b2", build("b2"))
	next := answered[SyncEndpointResponse](t, f.sync(f.key, f.body(""), ""), http.StatusOK)
	assert.Equal(t, "created", next.Status)
	assert.Equal(t, "b2", f.currentCode(t, "send-invoice"))
}

// CLI-039: a sync is all or none. A job whose slug another environment of the project already has refuses the sync
// after its workflows were written, and the workflows are gone with it.
func TestCLI039_SyncThatFailsAtAJobKeepsNoWorkflow(t *testing.T) {
	f := newSyncFixture(t)
	slug := "resize-image"
	testutil.MustCreateJob(t, t.Context(), f.admin, &testutil.JobOpts{ProjectID: &f.project, Slug: &slug})
	f.serves(syncSecret, "v1", invoiceDescription(""))
	rec := f.sync(f.key, f.body(syncSecret), "")
	assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	assert.Zero(t, f.workflowsOfEnv(t))
	assert.Zero(t, f.count(t, `SELECT count(*) FROM workflow_endpoints WHERE project_id = $1`, f.project))
}
