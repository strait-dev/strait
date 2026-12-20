//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bundle"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// bundleAPI is the API with one project and keys of it.
type bundleAPI struct {
	appRoleAPI

	project string
	// owner is a key of the project with every permission.
	owner string
}

func newBundleAPI(t *testing.T) bundleAPI {
	t.Helper()
	api := newAppRoleAPI(t)
	queries, ok := api.srv.store.(*store.Queries)
	require.True(t, ok)
	auditKey, err := store.DeriveAuditSigningKey("bundle-api-secret")
	require.NoError(t, err)
	keys, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("bundle-apply-encryption-key-0000"))
	require.NoError(t, err)
	for _, q := range []*store.Queries{queries, api.admin} {
		q.SetSealer(projects.NewStoreSealer(projects.NewSealer(keys)))
		q.SetAuditSigningKey(auditKey)
		q.SetSecretEncryptionKey("bundle-apply-encryption-key-0000")
	}
	api.srv.encryptor = roundTripEncryptor{}
	a := bundleAPI{appRoleAPI: api}
	return a.in(t, newAppProject(t, api, "bundle-apply"))
}

// in is the same API for a key of another project.
func (a bundleAPI) in(t *testing.T, project string) bundleAPI {
	t.Helper()
	a.project = project
	a.owner = a.key(t, "", domain.PermissionAll)
	return a
}

func (a bundleAPI) key(t *testing.T, environmentID string, scopes ...string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"project_id": a.project, "name": "bundle", "environment_id": environmentID, "expires_in_days": 1, "scopes": scopes,
	})
	require.NoError(t, err)
	return answered[CreateAPIKeyResponse](t, a.internal(http.MethodPost, "/v2/api-keys", a.project, string(body)), http.StatusCreated).Key
}

func (a bundleAPI) send(t *testing.T, key, action, document, checksum, idempotencyKey string) *httptest.ResponseRecorder {
	t.Helper()
	fields := map[string]string{"bundle": document}
	if action == "apply" {
		fields["checksum"] = checksum
	}
	body, err := json.Marshal(fields)
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/v2/bundles/"+action, strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	rec := httptest.NewRecorder()
	publicidtest.Customer(a.srv).ServeHTTP(rec, req)
	return rec
}

func (a bundleAPI) check(t *testing.T, document string) BundleResult {
	t.Helper()
	return answered[BundleResult](t, a.send(t, a.owner, "check", document, "", ""), http.StatusOK)
}

// apply checks the document and applies what the check showed.
func (a bundleAPI) apply(t *testing.T, document string) BundleResult {
	t.Helper()
	return answered[BundleResult](t, a.send(t, a.owner, "apply", document, a.check(t, document).Checksum, ""), http.StatusOK)
}

// refused applies a document that has to fail, and proves that it left nothing behind.
func (a bundleAPI) refused(t *testing.T, key, document, checksum string, status int) APIError {
	t.Helper()
	before := a.rows(t)
	rec := a.send(t, key, "apply", document, checksum, "")
	answer := answered[ErrorResponse](t, rec, status).Error
	require.NotNil(t, answer)
	testutil.AssertEqual(t, before, a.rows(t))
	return *answer
}

// rows is everything an apply can write in the project, the events and the Record included.
func (a bundleAPI) rows(t *testing.T) map[string]string {
	t.Helper()
	rows := map[string]string{}
	for _, table := range []string{
		"environments", "secrets", "job_groups", "jobs", "job_versions", "pipelines", "pipeline_versions",
		"webhook_subscriptions", "schedules", "event_outbox", "record_entries",
	} {
		var all string
		require.NoError(t, a.db.Pool.QueryRow(context.Background(),
			fmt.Sprintf(`SELECT COALESCE(string_agg(t::text, E'\n' ORDER BY t::text), '') FROM %s t WHERE project_id::text = $1`, table), a.project).Scan(&all), table)
		rows[table] = all
	}
	return rows
}

func (a bundleAPI) config(t *testing.T) *store.ProjectConfig {
	t.Helper()
	config, err := a.admin.ReadProjectConfig(context.Background(), a.projectScope(t))
	require.NoError(t, err)
	return config
}

func (a bundleAPI) projectScope(t *testing.T) store.ProjectScope {
	t.Helper()
	scope, err := store.NewProjectScope(a.project)
	require.NoError(t, err)
	return scope
}

// export is the project as a bundle, without what differs between two exports of one content.
func (a bundleAPI) export(t *testing.T) string {
	t.Helper()
	config := a.config(t)
	slugs := map[string]string{}
	for i := range config.Jobs {
		slugs[config.Jobs[i].ID] = config.Jobs[i].Slug
	}
	exported, err := bundle.Export(bundle.ExportInput{
		ProjectID: a.project, JobGroups: config.JobGroups, Jobs: config.Jobs, Pipelines: config.Pipelines, Steps: config.Steps,
		Environments: config.Environments, Subscriptions: config.Subscriptions, Schedules: config.Schedules, Workflows: config.Workflows, JobIDToSlug: slugs,
	})
	require.NoError(t, err)
	exported.ExportedAt, exported.SourceProjectID = time.Time{}, ""
	document, err := bundle.MarshalYAML(exported)
	require.NoError(t, err)
	return string(document)
}

func actions(result BundleResult) map[string]bundle.DiffAction {
	all := map[string]bundle.DiffAction{}
	for i := range result.Diff {
		all[result.Diff[i].ResourceType+" "+result.Diff[i].Slug] = result.Diff[i].Action
	}
	return all
}

const everyKind = `
version: "2"
source_project_id: 00000000-0000-0000-0000-000000000001
resources:
  environments:
    - {slug: qa-eu, name: QA in Europe, parent_slug: qa, variables: {REGION: eu}}
    - {slug: qa, name: QA, variables: {LEVEL: low, REGION: none}}
  job_groups:
    - {slug: money, name: Money, description: What moves money}
  jobs:
    - slug: charge
      name: Charge
      description: Takes the money
      environment_slug: qa
      group_slug: money
      endpoint_url: https://example.com/charge
      fallback_endpoint_url: https://example.com/charge-again
      webhook_url: https://example.com/charged
      timezone: Europe/Berlin
      payload_schema: {type: object, properties: {amount: {type: integer}}}
      result_schema: {type: object}
      tags: {team: billing}
      default_run_metadata: {source: bundle}
      max_attempts: 5
      timeout_secs: 60
      run_timeout_secs: 600
      run_ttl_secs: 3600
      retry_policy: {backoff: exponential, initial_delay_secs: 2, max_delay_secs: 60}
      retry_priority_boost: 0
      poison_pill_threshold: 4
      max_concurrency: 10
      max_concurrency_per_key: 2
      rate_limit_max: 100
      rate_limit_window_secs: 60
      dedup_window_secs: 30
    - slug: refund
      name: Refund
      dispatch_mode: worker
      queue_name: refunds
      enabled: false
      max_attempts: 1
      timeout_secs: 30
  pipelines:
    - slug: order
      name: Order
      environment_slug: qa
      max_concurrent_runs: 3
      undo_on_failure: true
      tags: {team: orders}
      steps:
        - {step_ref: charge, job_slug: charge, undo_job_slug: refund, payload: {amount: 5}, retry_max_attempts: 2}
        - {step_ref: approve, step_type: approval, depends_on: [charge], approval_timeout_secs: 600, approval_approvers: [ana]}
        - {step_ref: ship, step_type: sub_pipeline, depends_on: [approve], sub_pipeline_slug: shipping}
    - slug: shipping
      name: Shipping
      steps:
        - {step_ref: send, job_slug: refund}
  webhook_subscriptions:
    - {url: "https://example.com/hook?token=first-secret-token", events: [run.completed, run.failed]}
    - {url: "https://example.com/old", events: [run.completed], enabled: false}
  schedules:
    - {target_kind: job, target_slug: charge, name: nightly, cron: "0 4 * * *", overlap_policy: skip, payload: {amount: 7}}
    - {target_kind: pipeline, target_slug: order, name: early, cron: "0 5 * * *", timezone: Europe/Berlin}
`

func TestApplyBundle_BUN049(t *testing.T) {
	a := newBundleAPI(t)
	checked := a.check(t, everyKind)
	require.Equal(t, 11, checked.Created, "%+v", checked)
	assert.Empty(t, checked.Applied)
	assert.Empty(t, a.config(t).Jobs, "a check writes nothing")

	applied := answered[BundleResult](t, a.send(t, a.owner, "apply", everyKind, checked.Checksum, ""), http.StatusOK)

	assert.Equal(t, checked.Diff, applied.Diff, "BUN-049: the apply does what the check showed")
	require.Len(t, applied.Applied, 11)
	config := a.config(t)
	require.Len(t, config.Jobs, 2)
	for i := range config.Jobs {
		job := &config.Jobs[i]
		if job.Slug != "charge" {
			continue
		}
		assert.Zero(t, job.RetryPriorityBoost, "0 is a setting and not the default")
		assert.Equal(t, "https://example.com/charged", job.WebhookURL)
		assert.NotEmpty(t, job.GroupID)
		assert.NotEmpty(t, job.EnvironmentID)
		assert.NotEmpty(t, job.EndpointSigningSecret, "a new job gets a signing secret as on its own route")
	}
	exported := a.export(t)
	assert.NotContains(t, exported, "first-secret-token")

	t.Run("BUN-051 a second apply changes nothing", func(t *testing.T) {
		// A variable that the bundle gives in clear is written each time, because no read can compare it.
		document := strings.NewReplacer("REGION: eu", `REGION: "<REDACTED>"`, "LEVEL: low, REGION: none", `LEVEL: "<REDACTED>"`).Replace(everyKind)
		before := a.rows(t)
		again := a.apply(t, document)
		assert.Equal(t, 11, again.Skipped, "%+v", again.Diff)
		assert.Empty(t, again.Applied)
		testutil.AssertEqual(t, before, a.rows(t))
	})
	t.Run("BUN-050 an export goes into an empty project and gives the same export", func(t *testing.T) {
		// What an export hides has to be written by hand: the URL of a subscription is its name.
		document := strings.ReplaceAll(exported, "token=%3CREDACTED%3E", "token=other-secret-token")
		require.NotEqual(t, exported, document)
		other := a.in(t, newAppProject(t, a.appRoleAPI, "bundle-apply-empty"))
		result := other.apply(t, document)
		assert.Positive(t, result.Created)
		for i := range result.Diff {
			if result.Diff[i].Slug == "qa" {
				assert.Equal(t, []string{"variables.LEVEL", "variables.REGION"}, result.Diff[i].NeedsValue)
			}
		}
		// The values of the variables did not travel, and the placeholder is not written in their place.
		want := strings.NewReplacer(
			"          variables:\n            LEVEL: <REDACTED>\n            REGION: <REDACTED>\n", "",
			"          variables:\n            REGION: <REDACTED>\n", "",
		).Replace(exported)
		assert.Equal(t, want, other.export(t))
	})
}

const oneJob = `{"version":"2","resources":{"jobs":[{"slug":"report","name":"Report","endpoint_url":"https://example.com/report","timeout_secs":%d,"description":"%s"}]}}`

func TestApplyBundleChangesAndKeeps_BUN046(t *testing.T) {
	ctx := context.Background()
	a := newBundleAPI(t)
	scope := a.projectScope(t)
	a.apply(t, fmt.Sprintf(oneJob, 60, "first"))
	kept := &domain.Job{ProjectID: a.project, Name: "Kept", Slug: "kept", EndpointURL: "https://example.com/kept", MaxAttempts: 1, TimeoutSecs: 30, Enabled: true}
	require.NoError(t, a.admin.CreateJob(ctx, kept))
	env := &domain.Environment{ProjectID: a.project, Name: "Mine", Slug: "mine", Variables: map[string]string{"KEPT": "kept", "CHANGED": "old"}}
	require.NoError(t, a.admin.CreateEnvironment(ctx, scope, env))
	keptBefore, err := a.admin.GetJob(ctx, kept.ID)
	require.NoError(t, err)
	var jobID, versionID string
	var version int
	require.NoError(t, a.db.Pool.QueryRow(ctx, `SELECT id::text, version, version_id::text FROM jobs WHERE project_id = $1 AND slug = 'report'`, a.project).Scan(&jobID, &version, &versionID))
	trigger := a.bearer(http.MethodPost, "/v2/jobs/"+jobID+"/trigger", a.owner, `{}`)
	require.Equal(t, http.StatusCreated, trigger.Code, trigger.Body.String())
	runID := jsonField(t, trigger.Body.String(), "id")

	changed := `{"version":"2","resources":{
		"environments":[{"slug":"mine","name":"Mine","variables":{"CHANGED":"new","ADDED":"added","KEPT":"<REDACTED>","UNKNOWN":"<REDACTED>"}}],
		"jobs":[{"slug":"report","name":"Report","endpoint_url":"https://example.com/report","timeout_secs":90}]}}`
	result := a.apply(t, changed)
	assert.Equal(t, map[string]bundle.DiffAction{"environment mine": bundle.DiffUpdate, "job report": bundle.DiffUpdate}, actions(result))

	t.Run("BUN-046 what the bundle does not name stays", func(t *testing.T) {
		after, err := a.admin.GetJob(ctx, kept.ID)
		require.NoError(t, err)
		testutil.AssertEqual(t, keptBefore, after)
	})
	t.Run("BUN-050 the job has a new version and a queued run keeps its own", func(t *testing.T) {
		job, err := a.admin.GetJob(ctx, jobID)
		require.NoError(t, err)
		assert.Equal(t, 90, job.TimeoutSecs)
		assert.Empty(t, job.Description, "a setting the bundle leaves out goes back to its default")
		assert.Equal(t, version+1, job.Version)
		run, err := a.admin.GetRun(ctx, runID)
		require.NoError(t, err)
		assert.Equal(t, versionID, run.JobVersionID)
	})
	t.Run("BUN-057 a placeholder is never stored and keeps what is there", func(t *testing.T) {
		variables, err := a.admin.GetResolvedEnvironmentVariables(ctx, scope, env.ID)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"KEPT": "kept", "CHANGED": "new", "ADDED": "added"}, variables)
	})
	t.Run("BUN-057 a redacted URL keeps its secret", func(t *testing.T) {
		withURL := func(url string, timeout int) string {
			return fmt.Sprintf(`{"version":"2","resources":{"jobs":[{"slug":"report","name":"Report","endpoint_url":%q,"timeout_secs":%d}]}}`, url, timeout)
		}
		a.apply(t, withURL("https://example.com/report?key=very-secret-value", 90))
		shown := a.export(t)
		require.NotContains(t, shown, "very-secret-value")
		a.apply(t, withURL("https://example.com/report?key=<REDACTED>", 91))
		job, err := a.admin.GetJob(ctx, jobID)
		require.NoError(t, err)
		assert.Equal(t, "https://example.com/report?key=very-secret-value", job.EndpointURL)
		assert.Equal(t, 91, job.TimeoutSecs)
	})
}

func TestApplyBundleReferences_BUN034(t *testing.T) {
	a := newBundleAPI(t)
	for name, document := range map[string]struct{ body, problem string }{
		"an unknown job": {`{"version":"2","resources":{"pipelines":[{"slug":"p","name":"P","steps":[{"step_ref":"a","job_slug":"ghost"}]}]}}`, "steps[0].job_slug"},
		"a circle of steps": {`{"version":"2","resources":{"jobs":[{"slug":"j","name":"J","endpoint_url":"https://example.com/j"}],"pipelines":[{"slug":"p","name":"P","steps":[
			{"step_ref":"a","job_slug":"j","depends_on":["b"]},{"step_ref":"b","job_slug":"j","depends_on":["a"]}]}]}}`, "depends_on"},
		"a circle of pipelines": {`{"version":"2","resources":{"pipelines":[
			{"slug":"p","name":"P","steps":[{"step_ref":"a","step_type":"sub_pipeline","sub_pipeline_slug":"q"}]},
			{"slug":"q","name":"Q","steps":[{"step_ref":"a","step_type":"sub_pipeline","sub_pipeline_slug":"p"}]}]}}`, "sub_pipeline_slug"},
	} {
		t.Run("BUN-034 "+name, func(t *testing.T) {
			answer := a.refused(t, a.owner, document.body, "none", http.StatusUnprocessableEntity)
			assert.Contains(t, strings.Join(answer.Details, "\n"), document.problem)
			assert.Equal(t, http.StatusUnprocessableEntity, a.send(t, a.owner, "check", document.body, "", "").Code, "the check says the same")
		})
	}

	t.Run("BUN-034 a circle through a pipeline that only the project has", func(t *testing.T) {
		a.apply(t, `{"version":"2","resources":{"pipelines":[
			{"slug":"inner","name":"Inner"},
			{"slug":"outside","name":"Outside","steps":[{"step_ref":"a","step_type":"sub_pipeline","sub_pipeline_slug":"inner"}]}]}}`)
		circle := `{"version":"2","resources":{
			"job_groups":[{"slug":"before","name":"Written before the circle is found"}],
			"pipelines":[{"slug":"inner","name":"Inner","steps":[{"step_ref":"b","step_type":"sub_pipeline","sub_pipeline_slug":"outside"}]}]}}`
		answer := a.refused(t, a.owner, circle, a.check(t, circle).Checksum, http.StatusBadRequest)
		require.Len(t, answer.Details, 1)
		assert.Contains(t, answer.Details[0], "pipeline inner")
	})
}

func TestApplyBundleIdempotency_BUN052(t *testing.T) {
	a := newBundleAPI(t)
	document := fmt.Sprintf(oneJob, 60, "once")
	checksum := a.check(t, document).Checksum
	first := a.send(t, a.owner, "apply", document, checksum, "bundle-once")
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	before := a.rows(t)

	second := a.send(t, a.owner, "apply", document, checksum, "bundle-once")

	assert.Equal(t, http.StatusOK, second.Code)
	assert.JSONEq(t, first.Body.String(), second.Body.String())
	testutil.AssertEqual(t, before, a.rows(t))
}

func TestApplyBundleStale_BUN053(t *testing.T) {
	ctx := context.Background()
	a := newBundleAPI(t)
	two := func(timeout int) string {
		return fmt.Sprintf(`{"version":"2","resources":{"job_groups":[{"slug":"same","name":"Same"}],"jobs":[
			{"slug":"report","name":"Report","endpoint_url":"https://example.com/report","timeout_secs":%d},
			{"slug":"other","name":"Other","endpoint_url":"https://example.com/other"}]}}`, timeout)
	}
	a.apply(t, two(60))
	document := two(90)
	checksum := a.check(t, document).Checksum
	_, err := a.db.Pool.Exec(ctx, `UPDATE jobs SET name = 'Renamed meanwhile' WHERE project_id = $1 AND slug = 'report'`, a.project)
	require.NoError(t, err)

	answer := a.refused(t, a.owner, document, checksum, http.StatusConflict)
	assert.Equal(t, []string{"job report"}, answer.Details)

	t.Run("BUN-053 a checksum of another bundle or project is stale", func(t *testing.T) {
		assert.Len(t, a.refused(t, a.owner, two(91), a.check(t, document).Checksum, http.StatusConflict).Details, 1)
		other := a.in(t, newAppProject(t, a.appRoleAPI, "bundle-apply-stale"))
		other.refused(t, other.owner, document, a.check(t, document).Checksum, http.StatusConflict)
		other.refused(t, other.owner, document, "not a checksum", http.StatusConflict)
	})
}

// Two callers saw the same diff. The second one waits for the first, and then its diff is another one.
func TestApplyBundleTwoAtOnce_BUN053(t *testing.T) {
	a := newBundleAPI(t)
	for round := range 5 {
		document := fmt.Sprintf(oneJob, 60+round, "together")
		checksum := a.check(t, document).Checksum
		answers := make([]*httptest.ResponseRecorder, 4)
		group := tasks.New(t)
		for i := range answers {
			group.Go(func() { answers[i] = a.send(t, a.owner, "apply", document, checksum, "") })
		}
		group.Wait()

		codes := map[int]int{}
		for _, answer := range answers {
			codes[answer.Code]++
		}
		assert.Equal(t, map[int]int{http.StatusOK: 1, http.StatusConflict: 3}, codes)
	}
	var announced int
	require.NoError(t, a.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM event_outbox WHERE project_id::text = $1 AND topic = 'bundle.applied'`, a.project).Scan(&announced))
	assert.Equal(t, 5, announced, "one event for each apply that changed something")
}

// Each kind is refused in turn, after resources that were written.
func TestApplyBundleAllOrNothing_BUN054(t *testing.T) {
	a := newBundleAPI(t)
	long := strings.Repeat("n", 300)
	for _, failing := range []struct {
		kind, resource string
		status         int
	}{
		{"environment", `"environments":[{"slug":"good","name":"Good"},{"slug":"bad","name":"` + long + `"}]`, http.StatusUnprocessableEntity},
		{"job_group", `"environments":[{"slug":"good","name":"Good"}],"job_groups":[{"slug":"bad","name":"` + long + `"}]`, http.StatusUnprocessableEntity},
		{"job", `"job_groups":[{"slug":"good","name":"Good"}],"jobs":[{"slug":"bad","name":"Bad","endpoint_url":"http://169.254.169.254/latest"}]`, http.StatusBadRequest},
		{"pipeline", `"job_groups":[{"slug":"good","name":"Good"}],"pipelines":[{"slug":"bad","name":"` + long + `"}]`, http.StatusUnprocessableEntity},
		{"webhook_subscription", `"job_groups":[{"slug":"good","name":"Good"}],"webhook_subscriptions":[{"url":"https://example.com/hook","events":["no.such"]}]`, http.StatusBadRequest},
		{"schedule", `"jobs":[{"slug":"good","name":"Good","endpoint_url":"https://example.com/good","payload_schema":{"type":"object","required":["a"]}}],
			"schedules":[{"target_kind":"job","target_slug":"good","name":"bad","cron":"0 4 * * *","payload":{}}]`, http.StatusBadRequest},
	} {
		t.Run("BUN-054 a refused "+failing.kind, func(t *testing.T) {
			document := `{"version":"2","resources":{` + failing.resource + `}}`
			answer := a.refused(t, a.owner, document, a.check(t, document).Checksum, failing.status)
			require.Len(t, answer.Details, 1)
			assert.True(t, strings.HasPrefix(answer.Details[0], failing.kind+" "), answer.Details[0])
		})
	}

	t.Run("BUN-054 every refused resource is named, and what needed one", func(t *testing.T) {
		document := `{"version":"2","resources":{"jobs":[
			{"slug":"bad","name":"Bad","endpoint_url":"http://169.254.169.254/latest"},
			{"slug":"worse","name":"` + long + `","endpoint_url":"https://example.com/worse"},
			{"slug":"good","name":"Good","endpoint_url":"https://example.com/good"}],
			"pipelines":[{"slug":"after","name":"After","steps":[{"step_ref":"a","job_slug":"bad"}]}]}}`
		answer := a.refused(t, a.owner, document, a.check(t, document).Checksum, http.StatusBadRequest)
		require.Len(t, answer.Details, 3)
		for i, name := range []string{"job bad: ", "job worse: ", "pipeline after: uses job \"bad\""} {
			assert.Contains(t, answer.Details[i], name)
		}
	})
}

func TestApplyBundleDatabaseFailure_BUN055(t *testing.T) {
	ctx := context.Background()
	for table, when := range map[string]string{
		"environments": "", "job_groups": "", "jobs": "", "pipelines": "", "webhook_subscriptions": "", "schedules": "", "record_entries": "",
		"event_outbox": "WHEN (NEW.topic = 'bundle.applied')",
	} {
		t.Run("BUN-055 an insert into "+table+" fails", func(t *testing.T) {
			a := newBundleAPI(t)
			checksum := a.check(t, everyKind).Checksum
			_, err := a.db.Pool.Exec(ctx, `
				CREATE FUNCTION bundle_refuse() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RAISE EXCEPTION ''disk is full'' USING ERRCODE = ''53100''; END';
				CREATE TRIGGER bundle_refuse BEFORE INSERT ON `+table+` FOR EACH ROW `+when+` EXECUTE FUNCTION bundle_refuse()`)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := a.db.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS bundle_refuse() CASCADE`)
				require.NoError(t, err)
			})
			before := a.rows(t)
			rec := a.send(t, a.owner, "apply", everyKind, checksum, "")
			assert.GreaterOrEqual(t, rec.Code, http.StatusInternalServerError, rec.Body.String())
			assert.NotContains(t, rec.Body.String(), "disk is full")
			testutil.AssertEqual(t, before, a.rows(t))
		})
	}
}

func TestApplyBundleOfAnotherProject_BUN056(t *testing.T) {
	a := newBundleAPI(t)
	a.apply(t, everyKind)
	before := a.rows(t)
	other := a.in(t, newAppProject(t, a.appRoleAPI, "bundle-apply-other"))
	document := strings.Replace(everyKind, "00000000-0000-0000-0000-000000000001", a.project, 1)

	result := other.apply(t, document)

	assert.Equal(t, 11, result.Created, "the source project of a bundle is a note and not a scope")
	testutil.AssertEqual(t, before, a.rows(t))
	theirs := map[string]bool{}
	config := a.config(t)
	for i := range config.Jobs {
		theirs[config.Jobs[i].ID] = true
		theirs[config.Jobs[i].GroupID] = true
		theirs[config.Jobs[i].EnvironmentID] = true
	}
	for i := range config.Pipelines {
		theirs[config.Pipelines[i].ID] = true
	}
	delete(theirs, "")
	written := other.rows(t)
	for id := range theirs {
		for table, rows := range written {
			assert.NotContains(t, rows, id, table)
		}
	}
	t.Run("BUN-056 a slug of another project names nothing", func(t *testing.T) {
		empty := a.in(t, newAppProject(t, a.appRoleAPI, "bundle-apply-thief"))
		empty.refused(t, empty.owner, `{"version":"2","resources":{"pipelines":[{"slug":"p","name":"P","steps":[{"step_ref":"a","job_slug":"charge"}]}]}}`, "none", http.StatusUnprocessableEntity)
	})
}

func TestApplyBundlePermissions_BUN059(t *testing.T) {
	ctx := context.Background()
	a := newBundleAPI(t)
	jobs := []string{
		domain.PermissionDeploymentsRead, domain.PermissionDeploymentsWrite, domain.PermissionJobsRead, domain.PermissionJobsWrite,
		domain.PermissionEnvironmentsRead, domain.PermissionEnvironmentsWrite,
	}
	job := fmt.Sprintf(oneJob, 60, "first")
	pipeline := `{"version":"2","resources":{"job_groups":[{"slug":"g","name":"G"}],"pipelines":[{"slug":"p","name":"P"}]}}`
	subscription := `{"version":"2","resources":{"job_groups":[{"slug":"g","name":"G"}],"webhook_subscriptions":[{"url":"https://example.com/hook","events":["run.completed"]}]}}`
	variable := `{"version":"2","resources":{"job_groups":[{"slug":"g","name":"G"}],"environments":[{"slug":"e","name":"E","variables":{"A":"b"}}]}}`
	for _, tc := range []struct {
		name, document string
		scopes         []string
		missing        string
	}{
		{"deployments:write", job, []string{domain.PermissionDeploymentsRead, domain.PermissionJobsRead, domain.PermissionJobsWrite}, domain.PermissionDeploymentsWrite},
		{"jobs:write", job, []string{domain.PermissionDeploymentsRead, domain.PermissionDeploymentsWrite, domain.PermissionJobsRead}, domain.PermissionJobsWrite},
		{"jobs:read", job, []string{domain.PermissionDeploymentsRead, domain.PermissionDeploymentsWrite, domain.PermissionJobsWrite}, domain.PermissionJobsRead},
		{"pipelines:write", pipeline, append([]string{domain.PermissionPipelinesRead}, jobs...), domain.PermissionPipelinesWrite},
		{"webhooks:write", subscription, append([]string{domain.PermissionWebhooksRead}, jobs...), domain.PermissionWebhooksWrite},
		{"environments:write", variable, []string{domain.PermissionDeploymentsRead, domain.PermissionDeploymentsWrite, domain.PermissionJobsRead, domain.PermissionJobsWrite, domain.PermissionEnvironmentsRead}, domain.PermissionEnvironmentsWrite},
		{"secrets:write for a variable", variable, jobs, domain.PermissionSecretsWrite},
	} {
		t.Run("BUN-059 without "+tc.name, func(t *testing.T) {
			answer := a.refused(t, a.key(t, "", tc.scopes...), tc.document, a.check(t, tc.document).Checksum, http.StatusForbidden)
			assert.Contains(t, answer.Message, tc.missing)
		})
	}
	t.Run("BUN-059 a check needs to read each kind", func(t *testing.T) {
		assert.Equal(t, http.StatusForbidden, a.send(t, a.key(t, "", domain.PermissionDeploymentsRead, domain.PermissionJobsRead), "check", pipeline, "", "").Code)
		assert.Equal(t, http.StatusOK, a.send(t, a.key(t, "", domain.PermissionDeploymentsRead, domain.PermissionJobsRead, domain.PermissionPipelinesRead), "check", pipeline, "", "").Code)
	})
	t.Run("BUN-059 a key of one environment", func(t *testing.T) {
		env := &domain.Environment{ProjectID: a.project, Name: "Bound", Slug: "bound"}
		require.NoError(t, a.admin.CreateEnvironment(ctx, a.projectScope(t), env))
		bound := a.key(t, env.ID, jobs...)
		a.refused(t, bound, job, a.check(t, job).Checksum, http.StatusForbidden)
		assert.Equal(t, http.StatusForbidden, a.send(t, bound, "check", job, "", "").Code)
	})

	withSecret := func(t *testing.T, slug string) {
		t.Helper()
		for _, stored := range a.config(t).Jobs {
			if stored.Slug == slug {
				require.NoError(t, a.admin.CreateJobSecret(ctx, a.projectScope(t), &domain.JobSecret{
					ProjectID: a.project, JobID: stored.ID, SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("value")),
				}))
			}
		}
	}
	for _, tc := range []struct{ name, from, to, environments string }{
		{"BUN-058 a new environment of a job that has secrets", `"dispatch_mode":"http"`, `"dispatch_mode":"http","environment_slug":"moved"`, `{"slug":"moved","name":"Moved"}`},
		{"BUN-058 a worker job that has secrets becomes an HTTP job", `"dispatch_mode":"worker"`, `"dispatch_mode":"http"`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slug := fmt.Sprintf("secret-%d", len(a.config(t).Jobs))
			document := func(settings, environments string) string {
				return fmt.Sprintf(`{"version":"2","resources":{"environments":[%s],"jobs":[{"slug":%q,"name":"S","endpoint_url":"https://example.com/s",%s}]}}`,
					environments, slug, settings)
			}
			a.apply(t, document(tc.from, ""))
			withSecret(t, slug)
			moved := document(tc.to, tc.environments)
			answer := a.refused(t, a.key(t, "", jobs...), moved, a.check(t, moved).Checksum, http.StatusForbidden)
			assert.Contains(t, answer.Message, domain.PermissionSecretsWrite)
			allowed := a.key(t, "", append([]string{domain.PermissionSecretsWrite}, jobs...)...)
			answered[BundleResult](t, a.send(t, allowed, "apply", moved, a.check(t, moved).Checksum, ""), http.StatusOK)
		})
	}

	t.Run("BUN-058 the endpoint of a job that has secrets", func(t *testing.T) {
		a.apply(t, job)
		withSecret(t, "report")
		moved := strings.Replace(job, "example.com/report", "example.com/elsewhere", 1)
		writer := a.key(t, "", jobs...)
		answer := a.refused(t, writer, moved, a.check(t, moved).Checksum, http.StatusForbidden)
		assert.Contains(t, answer.Message, domain.PermissionSecretsWrite)
		renamed := fmt.Sprintf(oneJob, 61, "another change")
		answered[BundleResult](t, a.send(t, writer, "apply", renamed, a.check(t, renamed).Checksum, ""), http.StatusOK)
		allowed := a.key(t, "", append([]string{domain.PermissionSecretsWrite}, jobs...)...)
		answered[BundleResult](t, a.send(t, allowed, "apply", moved, a.check(t, moved).Checksum, ""), http.StatusOK)
	})
}

func TestApplyBundleRecord_BUN060(t *testing.T) {
	ctx := context.Background()
	a := newBundleAPI(t)
	result := a.apply(t, everyKind)

	rows, err := a.db.Pool.Query(ctx, `SELECT action, subject_id, actor_id, data::text FROM record_entries WHERE project_id::text = $1 ORDER BY action`, a.project)
	require.NoError(t, err)
	defer rows.Close()
	recorded := map[string]string{}
	for rows.Next() {
		var action, resource, actor, details string
		require.NoError(t, rows.Scan(&action, &resource, &actor, &details))
		if !strings.HasSuffix(action, ".created") || action == domain.AuditActionAPIKeyCreated {
			continue
		}
		recorded[resource] = action
		assert.True(t, strings.HasPrefix(actor, "apikey:"), actor)
		assert.NotContains(t, details, "first-secret-token")
	}
	require.NoError(t, rows.Err())
	assert.Len(t, recorded, len(result.Applied))
	for _, resource := range result.Applied {
		assert.Contains(t, recorded, resource.ID, resource.Slug)
	}

	var payload domain.BundleApplied
	require.NoError(t, a.db.Pool.QueryRow(ctx, `SELECT payload FROM event_outbox WHERE project_id::text = $1 AND topic = $2`, a.project, domain.BundleAppliedTopic).Scan(&payload))
	assert.Equal(t, 11, payload.Created)
	assert.NotEmpty(t, payload.ActorID)

	t.Run("BUN-060 a changed subscription", func(t *testing.T) {
		document := `{"version":"2","resources":{"webhook_subscriptions":[{"url":"https://example.com/old","events":["run.failed"]}]}}`
		changed := a.apply(t, document)
		require.Len(t, changed.Applied, 1)
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM record_entries WHERE project_id::text = $1 AND action = 'webhook_subscription.updated' AND subject_id = $2`, a.project, changed.Applied[0].ID))
		assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM webhook_subscriptions WHERE id::text = $1 AND active AND event_types = '{run.failed}'`, changed.Applied[0].ID))
		assert.Equal(t, 2, a.count(t, `SELECT count(*) FROM event_outbox WHERE project_id::text = $1 AND topic = $2`, a.project, domain.BundleAppliedTopic))
	})
}

func TestApplyBundleLimits_BUN061(t *testing.T) {
	a := newBundleAPI(t)
	groups := make([]string, bundle.MaxResources+1)
	for i := range groups {
		groups[i] = fmt.Sprintf(`{"slug":"g%d","name":"G"}`, i)
	}
	document := func(n int) string {
		return `{"version":"2","resources":{"job_groups":[` + strings.Join(groups[:n], ",") + `]}}`
	}
	t.Run("BUN-061 one resource too many", func(t *testing.T) {
		answer := a.refused(t, a.owner, document(bundle.MaxResources+1), "none", http.StatusUnprocessableEntity)
		assert.Contains(t, strings.Join(answer.Details, "\n"), "over the limit of 1000")
	})
	t.Run("BUN-061 a body over the limit", func(t *testing.T) {
		a.refused(t, a.owner, strings.Repeat(" ", 1<<20)+document(1), "none", http.StatusRequestEntityTooLarge)
	})
	t.Run("the largest bundle is applied", func(t *testing.T) {
		began := time.Now()
		assert.Equal(t, bundle.MaxResources, a.apply(t, document(bundle.MaxResources)).Created)
		t.Logf("%d job groups in %s", bundle.MaxResources, time.Since(began))
	})
}

// The filter of a subscription travels: a project that gets the bundle hears of the same runs.
func TestApplyBundleSubscriptionFilter_BUN001(t *testing.T) {
	a := newBundleAPI(t)
	document := func(filter string) string {
		return `{"version":"2","resources":{"webhook_subscriptions":[{"url":"https://example.com/hook","events":["run.completed"]` + filter + `}]}}`
	}
	stored := func() domain.WebhookSubscription {
		subs := a.config(t).Subscriptions
		require.Len(t, subs, 1)
		return subs[0]
	}
	a.apply(t, document(`,"kinds":["workflow"],"top_level_only":true`))
	assert.Equal(t, []domain.RunKind{domain.RunKindWorkflow}, stored().Kinds)
	assert.True(t, stored().TopLevelOnly)

	a.apply(t, document(`,"kinds":["job","pipeline"]`))
	assert.Equal(t, []domain.RunKind{domain.RunKindJob, domain.RunKindPipeline}, stored().Kinds)
	assert.False(t, stored().TopLevelOnly)

	a.apply(t, document(""))
	assert.Empty(t, stored().Kinds, "every kind")
}

func TestWebhookSubscriptionFilterOverTheAPI(t *testing.T) {
	a := newBundleAPI(t)
	send := func(filter string) *httptest.ResponseRecorder {
		return a.bearer(http.MethodPost, "/v2/webhook-subscriptions", a.owner, fmt.Sprintf(
			`{"webhook_url":"https://example.com/%d","event_types":["run.completed"]%s}`, time.Now().UnixNano(), filter))
	}
	plain := answered[CreateWebhookSubscriptionResponse](t, send(""), http.StatusCreated)
	assert.Equal(t, []domain.RunKind{}, plain.Kinds)
	narrow := answered[CreateWebhookSubscriptionResponse](t, send(`,"kinds":["workflow"],"top_level_only":true`), http.StatusCreated)
	assert.Equal(t, http.StatusBadRequest, send(`,"kinds":["robot"]`).Code)

	first := answered[Page[WebhookSubscriptionResponse]](t, a.bearer(http.MethodGet, "/v2/webhook-subscriptions?limit=1", a.owner, ""), http.StatusOK)
	require.Len(t, first.Data, 1)
	assert.Equal(t, []domain.RunKind{domain.RunKindWorkflow}, first.Data[0].Kinds)
	assert.True(t, first.Data[0].TopLevelOnly)
	assert.Equal(t, narrow.ID, first.Data[0].ID)
	require.True(t, first.HasMore)
	second := answered[Page[WebhookSubscriptionResponse]](t, a.bearer(http.MethodGet, "/v2/webhook-subscriptions?limit=1&cursor="+url.QueryEscape(*first.NextCursor), a.owner, ""), http.StatusOK)
	require.Len(t, second.Data, 1)
	assert.Equal(t, plain.ID, second.Data[0].ID)
	assert.False(t, second.HasMore)
}
