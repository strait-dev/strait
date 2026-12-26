//go:build integration

package rest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/usage"
)

func scheduleBody(kind domain.RunKind, id, name string) string {
	return fmt.Sprintf(`{"target":{"kind":%q,"id":%q},"name":%q,"cron":"0 3 * * *","payload":{}}`, kind, id, name)
}

func (a *areaRoutes) schedule(t *testing.T, body string) ScheduleResponse {
	t.Helper()
	return answered[ScheduleResponse](t, a.internal(http.MethodPost, "/v2/schedules", a.project, body), http.StatusCreated)
}

// assertNextFire holds that the answer names a time of the expression. No leader runs here, so the row still has the
// moment of the write.
func assertNextFire(t *testing.T, got ScheduleResponse) {
	t.Helper()
	schedule, err := domain.CronSchedule(got.Cron, got.Timezone)
	require.NoError(t, err)
	want := schedule.Next(time.Now())
	if assert.NotNil(t, got.NextFireAt) {
		assert.True(t, want.Equal(*got.NextFireAt), "want %s, got %s", want, got.NextFireAt)
	}
}

func TestREST588_ScheduleLifeOverTheAPI(t *testing.T) {
	a := newAreaRoutes(t)
	key := a.key(t, a.project, "", "*")
	call := func(method, path, body string) *httptest.ResponseRecorder { return a.bearer(method, path, key, body) }

	// The workflow is the last, so the first of the list: it has no schema, and takes any payload.
	for _, of := range []struct {
		kind domain.RunKind
		id   string
	}{{domain.RunKindJob, a.job.ID}, {domain.RunKindPipeline, a.pipeline}, {domain.RunKindWorkflow, a.workflow}} {
		kind, id := of.kind, of.id
		target := publicTarget(string(kind), id)
		made := answered[ScheduleResponse](t, call(http.MethodPost, "/v2/schedules", scheduleBody(kind, target.ID, "nightly")), http.StatusCreated)
		assert.Equal(t, target, made.Target)
		assert.True(t, strings.HasPrefix(made.ID, "sched_"), made.ID)
		assert.Equal(t, public(domain.IDPrefixProject, a.project), made.ProjectID)
		assert.Equal(t, domain.OverlapPolicyAllow, made.OverlapPolicy)
		assertNextFire(t, made)
		assert.Nil(t, made.LastFiredAt)
		assert.NotEmpty(t, made.CreatedBy)
		bare, err := uuidOf(domain.IDPrefixSchedule, made.ID)
		require.NoError(t, err)
		assert.Equal(t, 1, a.entries(t, domain.AuditActionScheduleCreated, bare))

		assert.Equal(t, made, answered[ScheduleResponse](t, call(http.MethodGet, "/v2/schedules/"+made.ID, ""), http.StatusOK))
		for _, query := range []string{"kind=" + string(kind), "target_id=" + target.ID, "kind=" + string(kind) + "&target_id=" + id} {
			list := answered[Page[ScheduleResponse]](t, call(http.MethodGet, "/v2/schedules?"+query, ""), http.StatusOK)
			if assert.Len(t, list.Data, 1, query) {
				assert.Equal(t, made.ID, list.Data[0].ID)
			}
		}
	}

	all := answered[Page[ScheduleResponse]](t, call(http.MethodGet, "/v2/schedules?limit=2", ""), http.StatusOK)
	require.Len(t, all.Data, 2)
	require.True(t, all.HasMore)
	rest := answered[Page[ScheduleResponse]](t, call(http.MethodGet, "/v2/schedules?limit=2&cursor="+*all.NextCursor, ""), http.StatusOK)
	require.Len(t, rest.Data, 1)
	assert.False(t, rest.HasMore)

	made := all.Data[0]
	id, err := uuidOf(domain.IDPrefixSchedule, made.ID)
	require.NoError(t, err)
	path := "/v2/schedules/" + made.ID

	// What the leader did with it shows.
	runID := a.run(t, domain.RunKindJob)
	a.exec(t, `UPDATE schedules SET last_fired_at = now(), last_run_id = $2, last_refused_at = now(), last_refused_reason = 'job_paused' WHERE id = $1`, id, runID)
	shown := answered[ScheduleResponse](t, call(http.MethodGet, path, ""), http.StatusOK)
	assertNear(t, time.Now(), shown.LastFiredAt)
	assert.Equal(t, public(domain.IDPrefixRun, runID), *shown.LastRunID)
	assertNear(t, time.Now(), shown.LastRefusedAt)
	assert.Equal(t, "job_paused", shown.LastRefusedReason)

	// A field that is not sent stays, and null clears one.
	changed := answered[ScheduleResponse](t, call(http.MethodPatch, path, `{"timezone":"Europe/Paris","payload":{"a":1}}`), http.StatusOK)
	assert.Equal(t, made.Name, changed.Name)
	assert.Equal(t, "Europe/Paris", changed.Timezone)
	assert.JSONEq(t, `{"a":1}`, string(changed.Payload))
	changed = answered[ScheduleResponse](t, call(http.MethodPatch, path, `{"timezone":null,"payload":null}`), http.StatusOK)
	assert.Empty(t, changed.Timezone)
	assert.Empty(t, changed.Payload)
	require.Equal(t, 2, a.entries(t, domain.AuditActionScheduleUpdated, id))
	answered[ScheduleResponse](t, call(http.MethodPatch, path, `{"name":"nightly"}`), http.StatusOK)
	assert.Equal(t, 2, a.entries(t, domain.AuditActionScheduleUpdated, id), "a change of nothing leaves no entry")
	refusal(t, call(http.MethodPatch, path, `{"name":null}`), http.StatusBadRequest)

	paused := answered[ScheduleResponse](t, call(http.MethodPost, path+"/pause", `{"reason":"move"}`), http.StatusOK)
	assertNear(t, time.Now(), paused.PausedAt)
	assert.Equal(t, "move", paused.PauseReason)
	assert.Nil(t, paused.NextFireAt)
	answered[ScheduleResponse](t, call(http.MethodPost, path+"/pause", `{"reason":"move"}`), http.StatusOK)
	assert.Equal(t, 1, a.entries(t, domain.AuditActionSchedulePaused, id))
	resumed := answered[ScheduleResponse](t, call(http.MethodPost, path+"/resume", ""), http.StatusOK)
	assert.Nil(t, resumed.PausedAt)
	assertNextFire(t, resumed)
	answered[ScheduleResponse](t, call(http.MethodPost, path+"/resume", ""), http.StatusOK)
	assert.Equal(t, 1, a.entries(t, domain.AuditActionScheduleResumed, id))

	require.Equal(t, http.StatusNoContent, call(http.MethodDelete, path, "").Code)
	assert.Equal(t, 1, a.entries(t, domain.AuditActionScheduleDeleted, id))
	assert.Equal(t, messageScheduleNotFound, refusal(t, call(http.MethodDelete, path, ""), http.StatusNotFound))
	assert.Equal(t, messageScheduleNotFound, refusal(t, call(http.MethodGet, path, ""), http.StatusNotFound))
}

func TestREST588_ScheduleRefusals(t *testing.T) {
	a := newAreaRoutes(t)
	a.schedule(t, scheduleBody(domain.RunKindJob, a.job.ID, "nightly"))
	create := func(body string) *httptest.ResponseRecorder {
		return a.internal(http.MethodPost, "/v2/schedules", a.project, body)
	}

	for name, c := range map[string]struct {
		body string
		code int
	}{
		"a name that is taken":      {scheduleBody(domain.RunKindJob, a.job.ID, "nightly"), http.StatusConflict},
		"a target that is not one":  {scheduleBody(domain.RunKindJob, "job", "b"), http.StatusBadRequest},
		"a target of another kind":  {scheduleBody(domain.RunKindJob, public(domain.IDPrefixPipeline, a.pipeline), "b"), http.StatusNotFound},
		"a target that is missing":  {scheduleBody(domain.RunKindPipeline, a.job.ID, "b"), http.StatusNotFound},
		"a kind that is not one":    {scheduleBody("agent", a.job.ID, "b"), http.StatusBadRequest},
		"a cron that is not one":    {strings.Replace(scheduleBody(domain.RunKindJob, a.job.ID, "b"), "0 3 * * *", "soon", 1), http.StatusBadRequest},
		"no name":                   {scheduleBody(domain.RunKindJob, a.job.ID, ""), http.StatusUnprocessableEntity},
		"a field that is not there": {strings.Replace(scheduleBody(domain.RunKindJob, a.job.ID, "b"), `"cron"`, `"crom"`, 1), http.StatusUnprocessableEntity},
	} {
		rec := create(c.body)
		assert.Equal(t, c.code, rec.Code, "%s: %s", name, rec.Body.String())
	}
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM schedules WHERE project_id = $1 AND target_id = $2`, a.project, a.job.ID))

	noPayload := strings.Replace(scheduleBody(domain.RunKindJob, a.job.ID, "b"), `{}}`, `null}`, 1)
	assert.Equal(t, "payload does not match the schema of the target: $ must be object", refusal(t, create(noPayload), http.StatusBadRequest))

	for query, code := range map[string]int{"kind=agent": 400, "target_id=nope": 400, "target_id=run_01ma47ahe7fhfrztc0j3r8me8g": 404} {
		assert.Equal(t, code, a.internal(http.MethodGet, "/v2/schedules?"+query, a.project, "").Code, query)
	}

	// One key is one schedule.
	body := scheduleBody(domain.RunKindJob, a.job.ID, "once")
	key := a.key(t, a.project, "", "*")
	first := answered[ScheduleResponse](t, bearerWithIdempotencyKey(a, key, "/v2/schedules", body, "k1"), http.StatusCreated)
	again := answered[ScheduleResponse](t, bearerWithIdempotencyKey(a, key, "/v2/schedules", body, "k1"), http.StatusCreated)
	assert.Equal(t, first.ID, again.ID)
}

func bearerWithIdempotencyKey(a *areaRoutes, key, path, body, idempotencyKey string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", idempotencyKey)
	rec := httptest.NewRecorder()
	a.srv.ServeHTTP(rec, publicidtest.Request(req))
	return rec
}

func TestREST588_SchedulesStayInTheirProjectAndEnvironment(t *testing.T) {
	a := newAreaRoutes(t)
	ours := a.schedule(t, scheduleBody(domain.RunKindJob, a.job.ID, "ours"))
	staged := a.schedule(t, scheduleBody(domain.RunKindJob, a.envJob.ID, "staged"))
	assert.Equal(t, public(domain.IDPrefixEnvironment, a.env), staged.EnvironmentID)
	stranger := a.key(t, a.theirs, "", "*")
	bound := a.key(t, a.project, a.env, domain.PermissionSchedulesRead, domain.PermissionSchedulesWrite, domain.PermissionJobsTrigger)

	for _, c := range []struct{ method, suffix, body string }{
		{http.MethodGet, "", ""},
		{http.MethodPatch, "", `{"name":"x"}`},
		{http.MethodPost, "/pause", `{}`},
		{http.MethodPost, "/resume", ""},
		{http.MethodDelete, "", ""},
	} {
		path := "/v2/schedules/" + ours.ID + c.suffix
		assert.Equal(t, messageScheduleNotFound, refusal(t, a.bearer(c.method, path, stranger, c.body), http.StatusNotFound))
		assert.Equal(t, messageScheduleNotFound, refusal(t, a.bearer(c.method, path, bound, c.body), http.StatusNotFound))
	}
	assert.Empty(t, answered[Page[ScheduleResponse]](t, a.bearer(http.MethodGet, "/v2/schedules", stranger, ""), http.StatusOK).Data)
	seen := answered[Page[ScheduleResponse]](t, a.bearer(http.MethodGet, "/v2/schedules", bound, ""), http.StatusOK).Data
	require.Len(t, seen, 1)
	assert.Equal(t, staged.ID, seen[0].ID)
	answered[ScheduleResponse](t, a.bearer(http.MethodPatch, "/v2/schedules/"+staged.ID, bound, `{"name":"renamed"}`), http.StatusOK)

	for _, key := range []string{stranger, bound} {
		rec := a.bearer(http.MethodPost, "/v2/schedules", key, scheduleBody(domain.RunKindJob, a.job.ID, "theirs"))
		assert.Contains(t, []int{http.StatusForbidden, http.StatusNotFound}, rec.Code, rec.Body.String())
	}
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM schedules WHERE target_id = $1`, a.job.ID))
}

// A schedule starts its target, so whoever makes it start asks for that permission too.
func TestREST571_AScheduleAsksForTheTriggerOfItsTarget(t *testing.T) {
	a := newAreaRoutes(t)
	read := a.key(t, a.project, "", domain.PermissionSchedulesRead)
	write := a.key(t, a.project, "", domain.PermissionSchedulesWrite, domain.PermissionPipelinesTrigger)
	both := a.key(t, a.project, "", domain.PermissionSchedulesWrite, domain.PermissionJobsTrigger)
	body := scheduleBody(domain.RunKindJob, a.job.ID, "mine")

	assert.Equal(t, []int{403, 403}, a.statuses(http.MethodPost, "/v2/schedules", body, read, write))
	assert.Zero(t, a.count(t, `SELECT count(*) FROM schedules WHERE target_id = $1`, a.job.ID))
	made := answered[ScheduleResponse](t, a.bearer(http.MethodPost, "/v2/schedules", both, body), http.StatusCreated)

	path := "/v2/schedules/" + made.ID
	assert.Equal(t, []int{200, 403, 403}, a.statuses(http.MethodGet, path, "", read, write, both))
	assert.Equal(t, []int{200, 403}, a.statuses(http.MethodGet, "/v2/schedules", "", read, write))
	assert.Equal(t, []int{403, 403, 200}, a.statuses(http.MethodPatch, path, `{"cron":"0 4 * * *"}`, read, write, both))
	assert.Equal(t, []int{403, 200}, a.statuses(http.MethodPost, path+"/pause", `{}`, read, write), "a pause starts nothing")
	assert.Equal(t, []int{403, 403, 200}, a.statuses(http.MethodPost, path+"/resume", "", read, write, both))
	assert.Equal(t, []int{403, 204}, a.statuses(http.MethodDelete, path, "", read, write))
}

func TestREST588_CreateScheduleHoldsTheProjectLimit(t *testing.T) {
	a := newAreaRoutes(t)
	limits, err := usage.ParseLimits(`{"default":{"cron_schedules":1}}`)
	require.NoError(t, err)
	a.srv.resourceLimit, err = usage.New(usage.Options{Store: usage.PGStore{}, DB: a.db.Pool, Limits: limits})
	require.NoError(t, err)

	a.schedule(t, scheduleBody(domain.RunKindJob, a.job.ID, "first"))
	rec := a.internal(http.MethodPost, "/v2/schedules", a.project, scheduleBody(domain.RunKindJob, a.job.ID, "second"))
	assert.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM schedules WHERE project_id = $1 AND target_id = $2`, a.project, a.job.ID))
}

// The schedule and its Record entry are one write.
func TestREST588_AScheduleWithoutItsEntryIsNotSaved(t *testing.T) {
	a := newAreaRoutes(t)
	id := domain.NewIDString()
	err := writeRecorded(t.Context(), a.srv, auditEntry{action: "no.such_action", resource: resourceSchedule, id: &id}, func(schedules scheduleStore) (bool, error) {
		scope, err := store.NewProjectScope(a.project)
		require.NoError(t, err)
		return true, schedules.CreateSchedule(t.Context(), scope, &domain.Schedule{TargetKind: domain.ScheduleTargetJob, TargetID: a.job.ID, Name: "n", Cron: "@daily"})
	})
	require.Error(t, err)
	assert.Zero(t, a.count(t, `SELECT count(*) FROM schedules WHERE target_id = $1`, a.job.ID))
}

// The cron of a job or a pipeline is a schedule: their requests refuse the old fields, their answers have none, and a
// copy of a target starts with no schedule.
func TestREST588_ACronIsOnlyAScheduleOfItsTarget(t *testing.T) {
	a := newAreaRoutes(t)
	key := a.key(t, a.project, "", "*")
	a.schedule(t, scheduleBody(domain.RunKindJob, a.job.ID, "nightly"))
	a.schedule(t, scheduleBody(domain.RunKindPipeline, a.pipeline, "nightly"))
	job, pipeline := "/v2/jobs/"+public(domain.IDPrefixJob, a.job.ID), "/v2/pipelines/"+public(domain.IDPrefixPipeline, a.pipeline)

	for path, fields := range map[string][]string{job: {"cron", "cron_overlap_policy"}, pipeline: {"cron", "cron_timezone", "cron_overlap_policy"}} {
		read := a.bearer(http.MethodGet, path, key, "")
		require.Equal(t, http.StatusOK, read.Code, read.Body.String())
		for _, field := range fields {
			refused := a.bearer(http.MethodPatch, path, key, `{"`+field+`":"allow"}`)
			assert.Equal(t, http.StatusUnprocessableEntity, refused.Code, refused.Body.String())
			assert.Contains(t, refused.Body.String(), field)
			assert.NotContains(t, read.Body.String(), `"`+field+`"`)
		}
		copied := a.bearer(http.MethodPost, path+"/clone", key, `{"name":"copy","slug":"copy"}`)
		require.Equal(t, http.StatusCreated, copied.Code, copied.Body.String())
	}
	assert.Equal(t, 2, a.count(t, `SELECT count(*) FROM schedules WHERE project_id = $1`, a.project))
}

func TestTRIG041_AnUnknownOverlapPolicyIsRefused(t *testing.T) {
	a := newAreaRoutes(t)
	body := scheduleBody(domain.RunKindJob, a.job.ID, "nightly")
	made := a.schedule(t, body)
	for _, rec := range []*httptest.ResponseRecorder{
		a.internal(http.MethodPost, "/v2/schedules", a.project, strings.Replace(body, `"name":"nightly"`, `"name":"b","overlap_policy":"queue"`, 1)),
		a.internal(http.MethodPatch, "/v2/schedules/"+made.ID, a.project, `{"overlap_policy":"queue"}`),
	} {
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "overlap_policy")
	}
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM schedules WHERE project_id = $1 AND overlap_policy = 'allow'`, a.project))
}

// A project may raise its shortest interval above the 60 s of the product.
func TestTRIG004_AScheduleHoldsTheShortestIntervalOfItsProject(t *testing.T) {
	a := newAreaRoutes(t)
	withCron := func(cron string) string {
		return strings.Replace(scheduleBody(domain.RunKindPipeline, a.pipeline, "n"+cron[:3]), "0 3 * * *", cron, 1)
	}
	create := func(cron string) *httptest.ResponseRecorder {
		return a.internal(http.MethodPost, "/v2/schedules", a.project, withCron(cron))
	}
	for _, cron := range []string{"@every 1s", "@every 45s", "* * * * * *"} {
		assert.Equal(t, http.StatusBadRequest, create(cron).Code, cron)
	}
	a.exec(t, `INSERT INTO project_settings (project_id, min_schedule_interval_secs) VALUES ($1, 300)
		ON CONFLICT (project_id) DO UPDATE SET min_schedule_interval_secs = 300`, a.project)
	assert.Contains(t, refusal(t, create("* * * * *"), http.StatusBadRequest), "minimum")
	made := answered[ScheduleResponse](t, create("*/5 * * * *"), http.StatusCreated)
	path := "/v2/schedules/" + made.ID
	assert.Contains(t, refusal(t, a.internal(http.MethodPatch, path, a.project, `{"cron":"* * * * *"}`), http.StatusBadRequest), "minimum")
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM schedules WHERE project_id = $1 AND cron = '*/5 * * * *'`, a.project))
}

func TestBUN035_AScheduleTakesOnlyATimeZoneThatLoads(t *testing.T) {
	a := newAreaRoutes(t)
	body := scheduleBody(domain.RunKindPipeline, a.pipeline, "nightly")
	made := a.schedule(t, body)
	for _, zone := range []string{"Local", "Mars/Olympus"} {
		inZone := strings.Replace(body, `"name":"nightly"`, `"name":"b","timezone":"`+zone+`"`, 1)
		refusal(t, a.internal(http.MethodPost, "/v2/schedules", a.project, inZone), http.StatusBadRequest)
		refusal(t, a.internal(http.MethodPatch, "/v2/schedules/"+made.ID, a.project, `{"timezone":"`+zone+`"}`), http.StatusBadRequest)
	}
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM schedules WHERE project_id = $1 AND timezone IS NULL`, a.project))
}

func TestSDK162_AScheduleOfTheCodeSaysSo(t *testing.T) {
	a := newAreaRoutes(t)
	job := publicTarget("job", a.job.ID)
	made := a.schedule(t, scheduleBody(domain.RunKindJob, job.ID, domain.CodeSchedulePrefix+"nightly"))
	assert.True(t, made.InCode)
	assert.False(t, a.schedule(t, scheduleBody(domain.RunKindJob, job.ID, "my code: nightly")).InCode)

	// A person may still change and pause it.
	path := "/v2/schedules/" + made.ID
	changed := answered[ScheduleResponse](t, a.internal(http.MethodPatch, path, a.project, `{"cron":"0 4 * * *"}`), http.StatusOK)
	assert.Equal(t, "0 4 * * *", changed.Cron)
	assert.True(t, changed.InCode)
	paused := answered[ScheduleResponse](t, a.internal(http.MethodPost, path+"/pause", a.project, `{}`), http.StatusOK)
	assert.NotNil(t, paused.PausedAt)
	assert.True(t, paused.InCode)
}
