//go:build integration

package rest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A key of one environment may not start a pipeline that runs a job outside it. A schedule starts its pipeline with
// nobody asked, so the key may not make one, change its payload or resume it either.
func TestSecurityP7_AScheduleDoesNotLeaveTheEnvironmentOfItsKey(t *testing.T) {
	p := newBoundProject(t, "schedule-fence")
	made := p.internal(http.MethodPost, "/v2/api-keys", p.id, fmt.Sprintf(
		`{"project_id":%q,"name":"schedules","expires_in_days":1,"environment_id":%q,"scopes":[%q,%q,%q,%q]}`, p.id, p.aaID,
		domain.PermissionSchedulesRead, domain.PermissionSchedulesWrite, domain.PermissionPipelinesRead, domain.PermissionPipelinesTrigger))
	require.Equal(t, http.StatusCreated, made.Code, made.Body.String())
	var created CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(made.Body.Bytes(), &created))
	key := created.Key

	job := func(slug string) string {
		return p.send(t, http.MethodPost, "/v2/jobs", p.aa, map[string]any{
			"project_id": p.id, "environment_id": p.aaID, "name": slug, "slug": slug, "endpoint_url": "https://example.com/run",
		}, http.StatusCreated)
	}
	stays, moves := job("stays"), job("moves")
	pipeline := p.send(t, http.MethodPost, "/v2/pipelines", p.aa, map[string]any{
		"project_id": p.id, "name": "pinned", "slug": "pinned",
		"steps": []map[string]any{{"step_ref": "stays", "job_id": stays}, {"step_ref": "moves", "job_id": moves}},
	}, http.StatusCreated)
	before := p.bearer(http.MethodPost, "/v2/schedules", key, scheduleBody(domain.RunKindPipeline, pipeline, "before"))
	require.Equal(t, http.StatusCreated, before.Code, before.Body.String())
	schedule := "/v2/schedules/" + answered[ScheduleResponse](t, before, http.StatusCreated).ID
	p.moveJob(t, moves, p.bbID)

	trigger := p.bearer(http.MethodPost, "/v2/pipelines/"+pipeline+"/trigger", key, `{"project_id":"`+p.id+`"}`)
	require.Equal(t, http.StatusNotFound, trigger.Code, "the pipeline now leaves the environment: %s", trigger.Body.String())

	for _, call := range []struct{ name, method, path, body string }{
		{"create", http.MethodPost, "/v2/schedules", scheduleBody(domain.RunKindPipeline, pipeline, "detour")},
		{"change", http.MethodPatch, schedule, `{"cron":"* * * * *","payload":{"chosen":"by the key"}}`},
		{"resume", http.MethodPost, schedule + "/resume", ``},
	} {
		t.Run(call.name, func(t *testing.T) {
			rec := p.bearer(call.method, call.path, key, call.body)
			assert.Equal(t, http.StatusNotFound, rec.Code, "the key may not start this pipeline: %s", rec.Body.String())
		})
	}
}

// An event trigger starts its target with nobody asked as well, so the key of one environment may not give it another
// filter or turn it on once its pipeline runs a job elsewhere. It may still turn it off and delete it.
func TestSecurityP7_AnEventTriggerDoesNotLeaveTheEnvironmentOfItsKey(t *testing.T) {
	p := newBoundProject(t, "trigger-fence")
	made := p.internal(http.MethodPost, "/v2/api-keys", p.id, fmt.Sprintf(
		`{"project_id":%q,"name":"triggers","expires_in_days":1,"environment_id":%q,"scopes":[%q,%q,%q,%q]}`, p.id, p.aaID,
		domain.PermissionEventsRead, domain.PermissionEventsWrite, domain.PermissionPipelinesRead, domain.PermissionPipelinesTrigger))
	key := answered[CreateAPIKeyResponse](t, made, http.StatusCreated).Key
	source := &domain.EventSource{ProjectID: p.id, Name: "orders", Enabled: true}
	require.NoError(t, p.admin.CreateEventSource(t.Context(), source))

	job := p.send(t, http.MethodPost, "/v2/jobs", p.aa, map[string]any{
		"project_id": p.id, "environment_id": p.aaID, "name": "moves", "slug": "moves", "endpoint_url": "https://example.com/run",
	}, http.StatusCreated)
	pipeline := p.send(t, http.MethodPost, "/v2/pipelines", p.aa, map[string]any{
		"project_id": p.id, "name": "pinned", "slug": "pinned", "steps": []map[string]any{{"step_ref": "moves", "job_id": job}},
	}, http.StatusCreated)
	before := p.bearer(http.MethodPost, "/v2/event-triggers", key, fmt.Sprintf(
		`{"event_source_id":%q,"target":{"kind":"pipeline","id":%q}}`, source.ID, pipeline))
	trigger := "/v2/event-triggers/" + answered[EventTriggerResponse](t, before, http.StatusCreated).ID

	p.send(t, http.MethodPatch, "/v2/jobs/"+job, p.aa, map[string]any{"environment_id": p.bbID}, http.StatusForbidden)
	p.moveJob(t, job, p.bbID)

	for _, change := range []struct {
		body string
		code int
	}{
		{`{"filter":{"eq":[["type","paid"]]}}`, http.StatusNotFound},
		{`{"enabled":false}`, http.StatusOK},
		{`{"enabled":true}`, http.StatusNotFound},
	} {
		rec := p.bearer(http.MethodPatch, trigger, key, change.body)
		assert.Equal(t, change.code, rec.Code, "%s: %s", change.body, rec.Body.String())
	}
	rec := p.bearer(http.MethodDelete, trigger, key, "")
	assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
}

// A bundle writes the schedules of the whole project, so a key of one environment neither checks nor applies one,
// whatever its permissions.
func TestSecurityP7_ABundleIsNotForAKeyOfOneEnvironment(t *testing.T) {
	p := newBoundProject(t, "bundle-fence")
	for route, body := range map[string]string{
		"/v2/bundles/check": `{"bundle":"version: 2"}`, "/v2/bundles/apply": `{"bundle":"version: 2","checksum":"x"}`,
	} {
		rec := p.bearer(http.MethodPost, route, p.aa, body)
		assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "a bundle requires a project-wide key")
	}
}

// A delivery that is sent again goes to the subscription as it is now. An address that was taken away from it, or a
// subscription that was turned off, gets nothing new, whoever asks for the replay.
func TestSecurityP7_AReplayDoesNotReachAnAddressThatWasTakenAway(t *testing.T) {
	p := newBoundProject(t, "replay-address")
	made := p.internal(http.MethodPost, "/v2/api-keys", p.id, fmt.Sprintf(
		`{"project_id":%q,"name":"operator","expires_in_days":1,"scopes":[%q,%q]}`, p.id, domain.PermissionRunsRead, domain.PermissionRunsWrite))
	require.Equal(t, http.StatusCreated, made.Code, made.Body.String())
	var operator CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(made.Body.Bytes(), &operator))

	for _, change := range []struct {
		name, body string
		code       int
	}{
		{"a replaced URL", `{"webhook_url":"https://new.example.com/hook"}`, http.StatusCreated},
		{"a subscription that is off", `{"enabled":false}`, http.StatusConflict},
	} {
		t.Run(change.name, func(t *testing.T) {
			row := domain.NewIDString()
			_, err := p.db.Pool.Exec(t.Context(), `INSERT INTO webhook_subscriptions (id, project_id, webhook_url, event_types, secret)
				VALUES ($1, $2, 'https://old.example.com/hook', '{run.completed}', 's')`, row, p.id)
			require.NoError(t, err)
			path := "/v2/webhook-subscriptions/" + row
			delivery := domain.NewIDString()
			_, err = p.db.Pool.Exec(t.Context(), `INSERT INTO webhook_deliveries
				(id, webhook_url, status, attempts, max_attempts, payload, event_type, subscription_id, project_id)
				VALUES ($1, 'https://old.example.com/hook', 'delivered', 1, 3, '{"secret":"payload"}', 'run.completed', $2, $3)`, delivery, row, p.id)
			require.NoError(t, err)
			changed := p.bearer(http.MethodPatch, path, p.project, change.body)
			require.Equal(t, http.StatusOK, changed.Code, changed.Body.String())

			replayed := p.bearer(http.MethodPost, "/v2/webhook-deliveries/"+delivery+"/replay", operator.Key, "")

			assert.Equal(t, change.code, replayed.Code, replayed.Body.String())
			assert.Zero(t, p.count(t, `SELECT count(*) FROM webhook_deliveries
				WHERE subscription_id = $1 AND status = 'pending' AND webhook_url = 'https://old.example.com/hook'`, row),
				"a new delivery waits for the old address: %d %s", replayed.Code, replayed.Body.String())
			deleted := p.bearer(http.MethodDelete, path, p.project, "")
			require.Less(t, deleted.Code, http.StatusMultipleChoices, deleted.Body.String())
		})
	}
}
