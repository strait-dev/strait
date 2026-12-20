//go:build integration

package rest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

const webhookSecretPath = "/v2/settings/webhook-secret"

//nolint:paralleltest // swaps the process default logger.
func TestREST588_WebhookSecretIsShownOneTime(t *testing.T) {
	a := newAreaRoutes(t)
	key := a.key(t, a.project, "", domain.PermissionWebhooksRead, domain.PermissionWebhooksWrite)
	scope := testutil.AccessProjectScope(a.project)
	logs := secSecretsCaptureLogs(t)
	var answers []string
	send := func(method, path, body string) *httptest.ResponseRecorder {
		rec := a.bearer(method, path, key, body)
		answers = append(answers, rec.Body.String())
		return rec
	}
	read := func() WebhookSecretDates {
		return answered[WebhookSecretDates](t, send(http.MethodGet, webhookSecretPath, ""), http.StatusOK)
	}
	rotate := func(body string) RotatedWebhookSecret {
		rec := a.bearer(http.MethodPost, webhookSecretPath+"/rotate", key, body)
		return answered[RotatedWebhookSecret](t, rec, http.StatusOK)
	}

	assert.Equal(t, http.StatusNotFound, send(http.MethodGet, webhookSecretPath, "").Code)
	first := rotate(`{}`)
	require.True(t, strings.HasPrefix(first.Secret, "whsec_"))
	assert.Nil(t, first.RotatedAt)
	assert.Nil(t, first.PreviousExpiresAt)
	assert.Equal(t, first.WebhookSecretDates, read())

	second := rotate(`{}`)
	assert.NotEqual(t, first.Secret, second.Secret)
	require.NotNil(t, second.RotatedAt)
	require.NotNil(t, second.PreviousExpiresAt)
	assert.WithinDuration(t, time.Now().Add(time.Hour), *second.PreviousExpiresAt, time.Minute)
	assert.Equal(t, second.WebhookSecretDates, read())
	a.admin.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	current, previous, _, err := a.admin.OpenProjectWebhookSecrets(t.Context(), scope)
	require.NoError(t, err)
	assert.Equal(t, []string{second.Secret, first.Secret}, []string{current, previous})

	third := rotate(`{"grace_period_secs":0}`)
	assert.Nil(t, third.PreviousExpiresAt)
	for body, code := range map[string]int{`{"grace_period_secs":604801}`: 400, `{"grace_period_secs":-1}`: 400, `{"grace_period_minutes":5}`: 422} {
		assert.Equal(t, code, send(http.MethodPost, webhookSecretPath+"/rotate", body).Code, body)
	}
	assert.Equal(t, 3, a.entries(t, domain.AuditActionProjectWebhookSecretRotated, a.project))

	// Nothing but the answer that made it has it.
	var entries, stored string
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT string_agg(data::text, ' ') FROM record_entries WHERE project_id = $1`, a.project).Scan(&entries))
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT row_to_json(s)::text FROM project_webhook_secrets s WHERE project_id = $1`, a.project).Scan(&stored))
	for _, secret := range []string{first.Secret, second.Secret, third.Secret} {
		for place, text := range map[string]string{"the log": logs.String(), "the Record": entries, "the row": stored, "another answer": strings.Join(answers, " ")} {
			assert.NotContains(t, text, strings.TrimPrefix(secret, "whsec_"), place)
		}
	}
}

func TestREST588_WebhookSecretStaysInItsProject(t *testing.T) {
	a := newAreaRoutes(t)
	scopes := []string{domain.PermissionWebhooksRead, domain.PermissionWebhooksWrite}
	ours, stranger, bound := a.key(t, a.project, "", scopes...), a.key(t, a.theirs, "", scopes...), a.key(t, a.project, a.env, scopes...)
	reader, writer := a.key(t, a.project, "", domain.PermissionWebhooksRead), a.key(t, a.project, "", domain.PermissionWebhooksWrite)

	assert.Equal(t, []int{403, 403}, a.statuses(http.MethodPost, webhookSecretPath+"/rotate", `{}`, bound, reader))
	assert.Zero(t, a.count(t, `SELECT count(*) FROM project_webhook_secrets`))
	assert.Equal(t, []int{200}, a.statuses(http.MethodPost, webhookSecretPath+"/rotate", `{}`, writer))
	// A key of another project sees the secret of its own, which it has not made.
	assert.Equal(t, []int{200, 404, 403, 200, 403}, a.statuses(http.MethodGet, webhookSecretPath, "", ours, stranger, bound, reader, writer))
	assert.Equal(t, []int{200}, a.statuses(http.MethodPost, webhookSecretPath+"/rotate", `{}`, stranger))
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM project_webhook_secrets WHERE project_id = $1 AND rotated_at IS NULL`, a.project))
}

func (a *areaRoutes) subscription(t *testing.T, project, url string) string {
	t.Helper()
	sub := &domain.WebhookSubscription{ProjectID: project, WebhookURL: url, EventTypes: []string{"run.failed"}, Secret: "stored-secret", Active: true}
	require.NoError(t, a.admin.CreateWebhookSubscription(t.Context(), sub))
	return sub.ID
}

func TestREST588_WebhookSubscriptionIsReadAndChanged(t *testing.T) {
	a := newAreaRoutes(t)
	a.srv.config.AllowPrivateEndpoints = true
	id := a.subscription(t, a.project, "https://hooks.example.com/token-in-path")
	a.subscription(t, a.project, "https://taken.example.com/hook")
	path := "/v2/webhook-subscriptions/" + public(domain.IDPrefixWebhookSubscription, id)
	key := a.key(t, a.project, "", domain.PermissionWebhooksRead, domain.PermissionWebhooksWrite)
	change := func(body string) WebhookSubscriptionResponse {
		return answered[WebhookSubscriptionResponse](t, a.bearer(http.MethodPatch, path, key, body), http.StatusOK)
	}

	read := a.bearer(http.MethodGet, path, key, "")
	assert.NotContains(t, read.Body.String(), "token-in-path")
	assert.NotContains(t, read.Body.String(), "stored-secret")
	assert.Contains(t, read.Body.String(), `"kinds":[]`)
	was := answered[WebhookSubscriptionResponse](t, read, http.StatusOK)
	assert.Equal(t, "https://hooks.example.com", was.WebhookURL)
	assert.True(t, was.Enabled)

	want := was
	want.Kinds, want.TopLevelOnly = []domain.RunKind{domain.RunKindJob}, true
	assert.Equal(t, want, change(`{"kinds":["job"],"top_level_only":true}`))
	want.Enabled = false
	assert.Equal(t, want, change(`{"enabled":false}`))
	want.Kinds = []domain.RunKind{}
	assert.Equal(t, want, change(`{"kinds":null}`))
	assert.Equal(t, want, change(`{}`))
	assert.Equal(t, want, change(`{"enabled":false,"kinds":["job","pipeline","workflow","agent","external"]}`), "every kind is no filter")
	assert.Equal(t, 3, a.entries(t, domain.AuditActionWebhookSubscriptionUpdated, id))
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM webhook_subscriptions WHERE id = $1 AND webhook_url LIKE '%/token-in-path' AND secret = 'stored-secret'`, id))

	for body, code := range map[string]int{
		`{"webhook_url":"https://taken.example.com/hook","enabled":true}`: 409,
		`{"webhook_url":null}`: 400, `{"event_types":null}`: 400, `{"event_types":[]}`: 400, `{"event_types":["run.nope"]}`: 400,
		`{"kinds":["step"]}`: 400, `{"webhook_url":"ftp://hooks.example.com"}`: 400, `{"secret":"mine"}`: 422, `{"active":true}`: 422,
	} {
		rec := a.bearer(http.MethodPatch, path, key, body)
		assert.Equal(t, code, rec.Code, "%s: %s", body, rec.Body.String())
	}
	assert.Equal(t, "https://other.example.com", change(`{"webhook_url":"https://other.example.com/new"}`).WebhookURL)
	var entries string
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT string_agg(data::text, ' ') FROM record_entries WHERE project_id = $1`, a.project).Scan(&entries))
	assert.NotContains(t, entries, "/new")
}

// A change of the address is held to the guard of a new subscription.
func TestREST588_WebhookSubscriptionTakesNoPrivateAddress(t *testing.T) {
	a := newAreaRoutes(t)
	id := a.subscription(t, a.project, "https://hooks.example.com/hook")
	key := a.key(t, a.project, "", domain.PermissionWebhooksWrite)
	for _, url := range []string{"http://169.254.169.254/latest", "https://127.0.0.1/hook", "https://10.0.0.1/hook"} {
		assert.Equal(t, http.StatusBadRequest, a.bearer(http.MethodPatch, "/v2/webhook-subscriptions/"+id, key, `{"webhook_url":"`+url+`"}`).Code, url)
	}
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM webhook_subscriptions WHERE id = $1 AND webhook_url = 'https://hooks.example.com/hook'`, id))
}

func TestREST588_WebhookSubscriptionsStayInTheirProject(t *testing.T) {
	a := newAreaRoutes(t)
	path := "/v2/webhook-subscriptions/" + a.subscription(t, a.project, "https://hooks.example.com/hook")
	scopes := []string{domain.PermissionWebhooksRead, domain.PermissionWebhooksWrite}
	stranger, bound := a.key(t, a.theirs, "", scopes...), a.key(t, a.project, a.env, scopes...)
	reader, writer := a.key(t, a.project, "", domain.PermissionWebhooksRead), a.key(t, a.project, "", domain.PermissionWebhooksWrite)
	assert.Equal(t, []int{404, 403, 200, 403}, a.statuses(http.MethodGet, path, "", stranger, bound, reader, writer))
	assert.Equal(t, []int{404, 403, 403, 200}, a.statuses(http.MethodPatch, path, `{"enabled":false}`, stranger, bound, reader, writer))
}
