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
	"strait/internal/testutil"
)

// A key bound to one environment must not be able to use up the dedupe key of an event for the targets of another one:
// what it may not start and may not wake has not seen the event.
func TestSecurityP7_ADedupeKeyOfOneEnvironmentDoesNotSilenceAnother(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	p := newRoleProject(t, api, "event-silence", "owners")
	scope := testutil.AccessProjectScope(p.id)
	production := &domain.Environment{ProjectID: p.id, Name: "sales", Slug: "sales"}
	staging := &domain.Environment{ProjectID: p.id, Name: "trial", Slug: "trial"}
	require.NoError(t, api.admin.CreateEnvironment(ctx, scope, production))
	require.NoError(t, api.admin.CreateEnvironment(ctx, scope, staging))

	job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &p.id})
	_, err := api.db.Pool.Exec(ctx, `UPDATE jobs SET environment_id = $2 WHERE id = $1`, job.ID, production.ID)
	require.NoError(t, err)
	source := &domain.EventSource{ProjectID: p.id, Name: "orders", Enabled: true}
	require.NoError(t, api.admin.CreateEventSource(ctx, source))
	require.NoError(t, api.admin.CreateEventSubscription(ctx, &domain.EventSubscription{
		SourceID: source.ID, TargetType: "job", TargetID: job.ID, Enabled: true,
	}))

	key := func(environmentID string) string {
		body, err := json.Marshal(map[string]any{
			"name": "key", "expires_in_days": 1, "scopes": []string{domain.PermissionEventsSend}, "environment_id": environmentID,
		})
		require.NoError(t, err)
		rec := api.internal(http.MethodPost, "/v2/api-keys", p.id, string(body))
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var created CreateAPIKeyResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
		return created.Key
	}
	send := func(t *testing.T, key, body string) SendEventsResponse {
		t.Helper()
		rec := p.bearer(http.MethodPost, "/v2/events", key, body)
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		var answer SendEventsResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
		return answer
	}
	count := func(t *testing.T, query string) (n int) {
		t.Helper()
		require.NoError(t, api.db.Pool.QueryRow(ctx, query, p.id).Scan(&n))
		return n
	}
	attacker, sender := key(staging.ID), key(production.ID)

	t.Run("the runs of an event source", func(t *testing.T) {
		const (
			fromStaging = `{"source":"orders","payload":{"total":3},"dedupe_key":"order-1"}`
			genuineBody = `{"source":"orders","payload":{"total":9},"dedupe_key":"order-1"}`
		)
		control := send(t, sender, `{"source":"orders","payload":{"total":3},"dedupe_key":"order-0"}`)
		require.Equal(t, 1, *control.Dispatched, "the production key starts the production job")

		silenced := send(t, attacker, fromStaging)
		require.Zero(t, *silenced.Dispatched)
		genuine := send(t, sender, genuineBody)
		assert.Equal(t, silenced.EventID, genuine.EventID, "it stays one event of the project")
		assert.Equal(t, 1, *genuine.Dispatched, "the production event starts no run: %+v", genuine)
		again := send(t, sender, genuineBody)
		assert.Zero(t, *again.Dispatched)
		assert.Equal(t, 2, count(t, `SELECT count(*) FROM runs WHERE project_id = $1`))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM events WHERE project_id = $1 AND dedupe_key = 'order-1'`))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND payload->>'total' = '9'`),
			"a run has the payload of the sender that started it")
	})

	t.Run("the waits on a key", func(t *testing.T) {
		send(t, attacker, `{"key":"paid-1","payload":{},"dedupe_key":"paid-1"}`)
		send(t, sender, `{"key":"paid-1","payload":{"paid":true},"dedupe_key":"paid-1"}`)
		send(t, sender, `{"key":"paid-1","payload":{"paid":true},"dedupe_key":"paid-1"}`)
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM events WHERE project_id = $1 AND dedupe_key = 'paid-1'`))
		var payload string
		require.NoError(t, api.db.Pool.QueryRow(ctx, `SELECT payload::text FROM events
			WHERE project_id = $1 AND event_key = 'paid-1' AND environment_id = $2`, p.id, production.ID).Scan(&payload))
		assert.JSONEq(t, `{"paid":true}`, payload, "the waits of production get the production event once")
	})
}
