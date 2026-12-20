//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflows"
)

// One POST /v2/events starts the runs of every kind that its event triggers name, and a second one with its dedupe key
// does nothing again.
func TestREST584_OneSendOverTheAPI(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	queries, ok := api.srv.store.(*store.Queries)
	require.True(t, ok)
	queries.SetSecretEncryptionKey("event-send-secret-encryption-key")
	var err error
	api.srv.workflows, err = workflows.New(workflows.Config{Store: queries, CheckURL: func(context.Context, string) error { return nil }})
	require.NoError(t, err)

	p := newRoleProject(t, api, "event-send", "owners")
	production := &domain.Environment{ProjectID: p.id, Name: "sales", Slug: "sales"}
	staging := &domain.Environment{ProjectID: p.id, Name: "trial", Slug: "trial"}
	require.NoError(t, api.admin.CreateEnvironment(ctx, testutil.AccessProjectScope(p.id), production))
	require.NoError(t, api.admin.CreateEnvironment(ctx, testutil.AccessProjectScope(p.id), staging))
	key := func(environmentID string, scopes ...string) string {
		body, err := json.Marshal(map[string]any{"name": "key", "expires_in_days": 1, "scopes": scopes, "environment_id": environmentID})
		require.NoError(t, err)
		rec := api.internal(http.MethodPost, "/v2/api-keys", p.id, string(body))
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var created CreateAPIKeyResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
		return created.Key
	}
	writer := key(production.ID, domain.PermissionWorkflowsWrite, domain.PermissionWorkflowsRead, domain.PermissionSecretsWrite)
	registered := p.bearer(http.MethodPost, "/v2/workflows/register", writer, `{"protocol":"`+domain.WorkflowProtocolVersion+`","code_version":"v1",
		"url":"https://shop.example.com/api/strait","signing_secret":"a-signing-secret-of-at-least-32-bytes","workflows":[{"slug":"order"}]}`)
	require.Equal(t, http.StatusOK, registered.Code, registered.Body.String())
	var workflow string
	require.NoError(t, api.db.Pool.QueryRow(ctx, `SELECT id::text FROM workflows WHERE project_id = $1`, p.id).Scan(&workflow))
	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &p.id})

	source := &domain.EventSource{ProjectID: p.id, Name: "orders", Enabled: true}
	require.NoError(t, api.admin.CreateEventSource(ctx, source))
	subscribe := func(key, kind, id string) int {
		rec := p.bearer(http.MethodPost, "/v2/event-triggers", key, `{"event_source_id":"`+source.ID+`","target":{"kind":"`+kind+`","id":"`+id+`"}}`)
		return rec.Code
	}
	assert.Equal(t, http.StatusForbidden, subscribe(key("", domain.PermissionEventsWrite), "workflow", workflow))
	assert.Equal(t, http.StatusNotFound, subscribe(key(staging.ID, domain.PermissionEventsWrite, domain.PermissionWorkflowsTrigger), "workflow", workflow))
	require.Equal(t, http.StatusCreated, subscribe(key(production.ID, domain.PermissionEventsWrite, domain.PermissionWorkflowsTrigger), "workflow", workflow))
	require.Equal(t, http.StatusCreated, subscribe(key("", domain.PermissionEventsWrite, domain.PermissionJobsTrigger), "job", job.ID))

	send := func(t *testing.T, key, body string) SendEventsResponse {
		t.Helper()
		rec := p.bearer(http.MethodPost, "/v2/events", key, body)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var answer SendEventsResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
		return answer
	}
	count := func(query string) (n int) {
		require.NoError(t, api.db.Pool.QueryRow(ctx, query, p.id).Scan(&n))
		return n
	}
	const runsOf = `SELECT count(*) FROM runs WHERE project_id = $1`
	body := `{"source":"orders","key":"order-42","payload":{"total":3},"dedupe_key":"evt-9"}`

	// A sender of another environment is told nothing of what it may not start.
	_, err = api.db.Pool.Exec(ctx, `UPDATE jobs SET environment_id = $2 WHERE id = $1`, job.ID, production.ID)
	require.NoError(t, err)
	elsewhere := send(t, key(staging.ID, domain.PermissionEventsSend), `{"source":"orders","payload":{}}`)
	assert.Zero(t, *elsewhere.Dispatched)
	assert.Empty(t, *elsewhere.Results)
	assert.Zero(t, count(runsOf))
	assert.Equal(t, 1, count(`SELECT count(*) FROM record_entries WHERE project_id = $1 AND action = 'event_source.dispatched'`),
		"REC-001: the entry is there with the event, not some time after the answer")

	sender := key("", domain.PermissionEventsSend)
	first := send(t, sender, body)
	assert.Equal(t, 2, *first.Dispatched)
	assert.Len(t, *first.Results, 3, "the job, the workflow and the waits: %+v", *first.Results)
	assert.False(t, *first.Duplicate)
	again := send(t, sender, body)
	assert.Equal(t, first.EventID, again.EventID)
	assert.True(t, *again.Duplicate)
	assert.Zero(t, *again.Dispatched)
	assert.ElementsMatch(t, *first.Results, *again.Results)
	assert.Equal(t, 2, count(runsOf))
	assert.Equal(t, 1, count(`SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'workflow' AND triggered_by = 'event'`))

	// A key alone can have a dedupe key too.
	woken := send(t, sender, `{"key":"order-43","dedupe_key":"evt-10"}`)
	repeated := send(t, sender, `{"key":"order-43","dedupe_key":"evt-10"}`)
	assert.Equal(t, woken.EventID, repeated.EventID)
	assert.True(t, *repeated.Duplicate)
	assert.Nil(t, woken.Dispatched, "an event without a source starts no run")
}
