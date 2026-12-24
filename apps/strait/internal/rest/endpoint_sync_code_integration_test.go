//go:build integration

package rest

import (
	"encoding/json"
	"encoding/json/jsontext"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
	"strait/internal/usage"
	"strait/internal/workflowclient"
	"strait/internal/workflows"
)

// describes serves one job and one workflow with these settings and schedules.
func (f *syncFixture) describes(settings workflowclient.DescribedJobSettings, ofJob, ofWorkflow []workflowclient.DescribedSchedule) {
	f.serves(syncSecret, "v1", &workflowclient.Description{
		Jobs:      []workflowclient.DescribedJob{{Slug: "resize-image", DescribedJobSettings: settings, Schedules: ofJob}},
		Workflows: []workflowclient.DescribedWorkflow{{Slug: "send-invoice", Schedules: ofWorkflow}},
	})
}

// scheduler may sync and change the schedules of jobs and workflows.
func (f *syncFixture) scheduler(t *testing.T, more ...string) string {
	t.Helper()
	return f.areaRoutes.key(t, f.project, "", append(more, domain.PermissionDeploymentsWrite, domain.PermissionSchedulesWrite,
		domain.PermissionJobsTrigger, domain.PermissionWorkflowsTrigger)...)
}

func (f *syncFixture) synced(t *testing.T, key, secret string) SyncEndpointResponse {
	t.Helper()
	return answered[SyncEndpointResponse](t, f.sync(key, f.body(secret), ""), http.StatusOK)
}

// idOf is the id of the job or workflow that the fixture syncs.
func (f *syncFixture) idOf(t *testing.T, table, slug string) string {
	t.Helper()
	var id string
	require.NoError(t, f.db.Pool.QueryRow(t.Context(), `SELECT id::text FROM `+table+` WHERE project_id = $1 AND slug = $2`, f.project, slug).Scan(&id))
	return id
}

// jobRow reads the settings a sync can change.
func (f *syncFixture) jobRow(t *testing.T) *domain.Job {
	t.Helper()
	job, err := f.admin.GetJob(t.Context(), f.idOf(t, "jobs", "resize-image"))
	require.NoError(t, err)
	return job
}

func (f *syncFixture) codeSchedules(t *testing.T) int {
	t.Helper()
	return f.count(t, `SELECT count(*) FROM schedules WHERE project_id = $1 AND starts_with(name, 'code:')`, f.project)
}

// SDK-160: a sync creates a job with the settings of its code, changes what the code changed, and leaves what the code
// does not set as a person set it.
func TestSDK160_SyncAppliesTheSettingsOfTheCode(t *testing.T) {
	f := newSyncFixture(t)
	f.describes(workflowclient.DescribedJobSettings{
		MaxAttempts: new(7), TimeoutSecs: new(120), RunTimeoutSecs: new(600), RunTTLSecs: new(3600), QueueName: new("images"),
		MaxConcurrency: new(20), MaxConcurrencyPerKey: new(2), RateLimitMax: new(100), RateLimitWindowSecs: new(60),
		BatchWindowSecs: new(10), BatchMaxSize: new(50), RetryPolicy: jsontext.Value(`{"backoff":"linear","initial_delay_secs":5}`),
	}, nil, nil)
	require.Equal(t, "created", f.synced(t, f.key, syncSecret).Status)
	job := f.jobRow(t)
	assert.Equal(t, []any{7, 120, 600, 3600, "images", 20, 2, 100, 60, 0, 10, 50}, []any{
		job.MaxAttempts, job.TimeoutSecs, job.RunTimeoutSecs, job.RunTTLSecs, job.Queue, job.MaxConcurrency, job.MaxConcurrencyPerKey,
		job.RateLimitMax, job.RateLimitWindowSecs, job.DebounceWindowSecs, job.BatchWindowSecs, job.BatchMaxSize,
	})
	assert.Equal(t, &domain.RetryPolicy{Backoff: "linear", InitialDelaySecs: 5}, job.RetryPolicy)
	assert.Equal(t, "unchanged", f.synced(t, f.deployer, "").Status, "the same settings change nothing")

	// A person sets what the code does not: the window of the retries, and the attempts once the code drops them.
	admin := f.areaRoutes.key(t, f.project, "", "*")
	answered[Job](t, f.bearer(http.MethodPatch, "/v2/jobs/"+public(domain.IDPrefixJob, job.ID), admin,
		`{"max_attempts":9,"retry_policy":{"backoff":"linear","initial_delay_secs":5,"window_cron":"* 9-17 * * *"}}`), http.StatusOK)
	f.describes(workflowclient.DescribedJobSettings{
		DebounceWindowSecs: new(30), RateLimitMax: new(0), RetryPolicy: jsontext.Value(`{"initial_delay_secs":15,"jitter_pct":0}`),
	}, nil, nil)
	second := f.synced(t, f.deployer, "")
	assert.Equal(t, "updated", second.Status)
	require.Len(t, second.Jobs, 1)
	assert.Equal(t, "updated", second.Jobs[0].Status)
	assert.ElementsMatch(t, []string{"debounce_window_secs", "batch_window_secs", "rate_limit_max", "retry_policy"}, second.Jobs[0].ChangedFields)
	job = f.jobRow(t)
	assert.Equal(t, []int{9, 120, 0, 30, 0}, []int{job.MaxAttempts, job.TimeoutSecs, job.RateLimitMax, job.DebounceWindowSecs, job.BatchWindowSecs},
		"what the code leaves out stays, a 0 is set, and the debounce window ends the batch")
	assert.Equal(t, &domain.RetryPolicy{Backoff: "linear", InitialDelaySecs: 15, JitterPct: new(0), WindowCron: "* 9-17 * * *"}, job.RetryPolicy)
	assert.Equal(t, "unchanged", f.synced(t, f.deployer, "").Status)
}

// SDK-160: a setting that a job route refuses refuses the sync, names the job, and changes nothing.
func TestSDK160_SyncRefusesASettingOutOfRange(t *testing.T) {
	f := newSyncFixture(t)
	for name, settings := range map[string]workflowclient.DescribedJobSettings{
		"attempts under 1":        {MaxAttempts: new(0)},
		"a timeout over a day":    {TimeoutSecs: new(86401)},
		"an unknown backoff":      {RetryPolicy: jsontext.Value(`{"backoff":"sometimes"}`)},
		"a policy that is a list": {RetryPolicy: jsontext.Value(`[1]`)},
		"debounce and batch":      {DebounceWindowSecs: new(5), BatchWindowSecs: new(5)},
	} {
		t.Run(name, func(t *testing.T) {
			f.describes(settings, nil, nil)
			refused := syncRefused(t, f.sync(f.key, f.body(syncSecret), ""), http.StatusUnprocessableEntity)
			assert.Equal(t, workflows.CodeDescribeInvalid, refused.Code, refused.Message)
			assert.Equal(t, "jobs[0]", refused.Field)
			assert.Zero(t, f.workflowsOfEnv(t))
		})
	}
}

// SDK-161: a sync creates, updates and deletes the schedules that the code declares, each with its Record entry, and
// touches no schedule that a person made and none of a job the endpoint does not answer with.
func TestSDK161_SyncBringsTheSchedulesOfTheCodeInStep(t *testing.T) {
	f := newSyncFixture(t)
	key := f.scheduler(t, domain.PermissionSecretsWrite)
	f.schedule(t, scheduleBody(domain.RunKindJob, f.job.ID, "code:of-another-app"))
	f.describes(workflowclient.DescribedJobSettings{}, []workflowclient.DescribedSchedule{
		{Name: "code:nightly", Cron: "0 3 * * *", Timezone: "Europe/Lisbon", OverlapPolicy: "skip", Payload: jsontext.Value(`{"all":true}`)},
		{Name: "code:hourly", Cron: "@hourly"},
	}, []workflowclient.DescribedSchedule{{Name: "code:weekly", Cron: "0 9 * * 1"}})
	first := f.synced(t, key, syncSecret)
	assert.Equal(t, []SyncedSchedule{
		{Name: "code:nightly", TargetKind: "job", TargetSlug: "resize-image", Status: "created"},
		{Name: "code:hourly", TargetKind: "job", TargetSlug: "resize-image", Status: "created"},
		{Name: "code:weekly", TargetKind: "workflow", TargetSlug: "send-invoice", Status: "created"},
	}, first.Schedules)
	jobID := f.idOf(t, "jobs", "resize-image")
	schedulesOfJob := func() map[string]domain.Schedule {
		stored, err := f.admin.ListCodeSchedules(t.Context(), testutil.AccessProjectScope(f.project), []string{jobID, f.idOf(t, "workflows", "send-invoice")})
		require.NoError(t, err)
		byName := map[string]domain.Schedule{}
		for _, s := range stored {
			byName[s.Name] = s
		}
		return byName
	}
	stored := schedulesOfJob()
	require.Len(t, stored, 3)
	nightly := stored["code:nightly"]
	assert.Equal(t, []string{"0 3 * * *", "Europe/Lisbon", "skip", f.env}, []string{nightly.Cron, nightly.Timezone, string(nightly.OverlapPolicy), nightly.EnvironmentID})
	assert.JSONEq(t, `{"all":true}`, string(nightly.Payload))
	assert.NotNil(t, nightly.NextFireAt)
	assert.Equal(t, 1, f.entries(t, domain.AuditActionScheduleCreated, nightly.ID))

	// A sync that changes no schedule needs no permission for one.
	again := f.synced(t, f.deployer, "")
	assert.Equal(t, "unchanged", again.Status)
	assert.Len(t, again.Schedules, 3)

	// A person pauses one and adds one of their own. The next build leaves fields out, which go to their defaults, and
	// drops two schedules.
	admin := f.areaRoutes.key(t, f.project, "", "*")
	answered[ScheduleResponse](t, f.bearer(http.MethodPost, "/v2/schedules/"+public(domain.IDPrefixSchedule, nightly.ID)+"/pause", admin, `{}`), http.StatusOK)
	f.schedule(t, scheduleBody(domain.RunKindJob, jobID, "by-hand"))
	f.describes(workflowclient.DescribedJobSettings{}, []workflowclient.DescribedSchedule{{Name: "code:nightly", Cron: "0 4 * * *"}}, nil)
	next := f.synced(t, key, "")
	assert.Equal(t, "updated", next.Status)
	assert.ElementsMatch(t, []SyncedSchedule{
		{Name: "code:nightly", TargetKind: "job", TargetSlug: "resize-image", Status: "updated", ChangedFields: []string{"cron", "timezone", "overlap_policy", "payload"}},
		{Name: "code:hourly", TargetKind: "job", TargetSlug: "resize-image", Status: "deleted"},
		{Name: "code:weekly", TargetKind: "workflow", TargetSlug: "send-invoice", Status: "deleted"},
	}, next.Schedules)
	after := schedulesOfJob()
	require.Len(t, after, 1)
	assert.Equal(t, nightly.ID, after["code:nightly"].ID)
	assert.Equal(t, []string{"0 4 * * *", "", "allow", ""}, []string{
		after["code:nightly"].Cron, after["code:nightly"].Timezone, string(after["code:nightly"].OverlapPolicy), string(after["code:nightly"].Payload),
	})
	assert.NotNil(t, after["code:nightly"].PausedAt, "a sync does not resume a schedule that a person paused")
	assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM schedules WHERE target_id = $1 AND name = 'by-hand'`, jobID))
	assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM schedules WHERE target_id = $1 AND name = 'code:of-another-app'`, f.job.ID))
	assert.Equal(t, 1, f.entries(t, domain.AuditActionScheduleUpdated, nightly.ID))
	assert.Equal(t, 1, f.entries(t, domain.AuditActionScheduleDeleted, stored["code:hourly"].ID))
}

// SDK-161: a key that may not change a schedule, or may not start its target, gets a 403 that names the missing
// permission, for a create, an update and a delete alike, and the whole sync changes nothing.
func TestSDK161_SyncWithoutAPermissionOfASchedule(t *testing.T) {
	f := newSyncFixture(t)
	onJob := []workflowclient.DescribedSchedule{{Name: "code:nightly", Cron: "0 3 * * *"}}
	onWorkflow := []workflowclient.DescribedSchedule{{Name: "code:weekly", Cron: "0 9 * * 1"}}
	noWrite := f.areaRoutes.key(t, f.project, "", domain.PermissionDeploymentsWrite, domain.PermissionSecretsWrite, domain.PermissionJobsTrigger, domain.PermissionWorkflowsTrigger)
	noJobs := f.areaRoutes.key(t, f.project, "", domain.PermissionDeploymentsWrite, domain.PermissionSecretsWrite, domain.PermissionSchedulesWrite, domain.PermissionWorkflowsTrigger)
	noWorkflows := f.areaRoutes.key(t, f.project, "", domain.PermissionDeploymentsWrite, domain.PermissionSecretsWrite, domain.PermissionSchedulesWrite, domain.PermissionJobsTrigger)
	refusals := func(t *testing.T, secret string) {
		t.Helper()
		for permission, key := range map[string]string{
			domain.PermissionSchedulesWrite: noWrite, domain.PermissionJobsTrigger: noJobs, domain.PermissionWorkflowsTrigger: noWorkflows,
		} {
			refused := syncRefused(t, f.sync(key, f.body(secret), ""), http.StatusForbidden)
			assert.Equal(t, ErrorCodeForbidden, refused.Code)
			assert.Contains(t, refused.Message, permission)
		}
	}

	f.describes(workflowclient.DescribedJobSettings{}, onJob, onWorkflow)
	refusals(t, syncSecret)
	assert.Zero(t, f.workflowsOfEnv(t), "a refused sync registers no workflow")
	assert.Zero(t, f.count(t, `SELECT count(*) FROM jobs WHERE project_id = $1 AND slug = 'resize-image'`, f.project))
	f.synced(t, f.scheduler(t, domain.PermissionSecretsWrite), syncSecret)
	require.Equal(t, 2, f.codeSchedules(t))

	f.describes(workflowclient.DescribedJobSettings{MaxAttempts: new(8)}, []workflowclient.DescribedSchedule{{Name: "code:nightly", Cron: "0 4 * * *"}},
		[]workflowclient.DescribedSchedule{{Name: "code:weekly", Cron: "0 8 * * 1"}})
	refusals(t, "")
	f.describes(workflowclient.DescribedJobSettings{MaxAttempts: new(8)}, nil, nil)
	refusals(t, "")
	assert.NotEqual(t, 8, f.jobRow(t).MaxAttempts, "the settings are rolled back with the schedules")
	assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM schedules WHERE project_id = $1 AND name = 'code:nightly' AND cron = '0 3 * * *'`, f.project))
	assert.Equal(t, 2, f.codeSchedules(t))
}

// SDK-161: a payload the schema of the job refuses is a fault of the description, and the limit on the schedules of a
// project holds a sync too. Both leave nothing behind.
func TestSDK161_SyncRefusesAScheduleTheProjectCannotHave(t *testing.T) {
	f := newSyncFixture(t)
	key := f.scheduler(t, domain.PermissionSecretsWrite)
	f.serves(syncSecret, "v1", &workflowclient.Description{Jobs: []workflowclient.DescribedJob{{
		Slug: "resize-image", InputSchema: jsontext.Value(`{"type":"object","required":["url"]}`),
		Schedules: []workflowclient.DescribedSchedule{{Name: "code:good", Cron: "@daily", Payload: jsontext.Value(`{"url":"a"}`)}, {Name: "code:bad", Cron: "@daily"}},
	}}})
	refused := syncRefused(t, f.sync(key, f.body(syncSecret), ""), http.StatusUnprocessableEntity)
	assert.Equal(t, workflows.CodeDescribeInvalid, refused.Code)
	assert.Equal(t, "jobs[0].schedules[1]", refused.Field)
	assert.Zero(t, f.codeSchedules(t))

	limits, err := usage.ParseLimits(`{"default":{"cron_schedules":1}}`)
	require.NoError(t, err)
	f.srv.resourceLimit, err = usage.New(usage.Options{Store: usage.PGStore{}, DB: f.db.Pool, Limits: limits})
	require.NoError(t, err)
	two := []workflowclient.DescribedSchedule{{Name: "code:a", Cron: "@daily"}, {Name: "code:b", Cron: "@daily"}}
	f.describes(workflowclient.DescribedJobSettings{}, two, nil)
	assert.Equal(t, http.StatusTooManyRequests, f.sync(key, f.body(syncSecret), "").Code)
	assert.Zero(t, f.codeSchedules(t))
	f.describes(workflowclient.DescribedJobSettings{}, two[:1], nil)
	f.synced(t, key, syncSecret)
	// A renamed schedule is a delete and a create, and fits in a full project.
	f.describes(workflowclient.DescribedJobSettings{}, two[1:], nil)
	renamed := f.synced(t, key, "")
	assert.Len(t, renamed.Schedules, 2)
	assert.Equal(t, 1, f.codeSchedules(t))
}

// SDK-161: the answer always has the list of schedules.
func TestSDK161_SyncWithoutSchedulesAnswersAnEmptyList(t *testing.T) {
	f := newSyncFixture(t)
	f.serves(syncSecret, "v1", invoiceDescription(""))
	rec := f.sync(f.key, f.body(syncSecret), "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var answer map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
	assert.JSONEq(t, `[]`, string(answer["schedules"]))
}
