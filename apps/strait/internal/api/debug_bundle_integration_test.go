//go:build integration

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
	"strait/internal/testutil"
)

// brokenSealer is a key store that is down.
type brokenSealer struct{ store.ValueSealer }

func (brokenSealer) OpenValues(context.Context, crypto.KeyScope, [][]byte) ([][]byte, error) {
	return nil, errors.New("the key store is down")
}

// TestDebugBundleRedaction reads the bundle of a run that failed after it stored secrets in every
// part, over the API and under row level security.
func TestDebugBundleRedaction(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	keys, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("debug-bundle-redaction-key-00000"))
	require.NoError(t, err)
	sealer := projects.NewStoreSealer(projects.NewSealer(keys))
	signing, err := store.DeriveAuditSigningKey("debug-bundle-redaction")
	require.NoError(t, err)
	served, ok := api.srv.store.(*store.Queries)
	require.True(t, ok)
	for _, q := range []*store.Queries{api.admin, served} {
		q.SetSealer(sealer)
		q.SetAuditSigningKey(signing)
	}

	projectID := testutil.ID("debug-redaction")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-debug-redaction", Name: "debug"}))
	project, err := store.NewProjectScope(projectID)
	require.NoError(t, err)

	const (
		stripe     = "sk_live_" + "0123456789abcdefABCDEF"
		variable   = "db-password-of-staging"
		jobSecret  = "secret-of-another-job"
		connection = "refresh-token-value"
		queryValue = "signature-in-a-url"
		header     = "header-value-of-acme"
		failure    = "order of Jane Doe failed"
		email      = "jane@example.com"
	)
	staging := &domain.Environment{Name: "staging", Slug: "staging", Variables: map[string]string{"DB_PASSWORD": variable}}
	require.NoError(t, api.admin.CreateEnvironment(ctx, project, staging))
	otherJob := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
	require.NoError(t, api.admin.CreateJob(ctx, otherJob))
	require.NoError(t, api.admin.CreateJobSecret(ctx, project, &domain.JobSecret{
		ProjectID: projectID, JobID: otherJob.ID, Environment: staging.ID, SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte(jobSecret)),
	}))
	environment, err := store.NewScope(projectID, staging.ID)
	require.NoError(t, err)
	require.NoError(t, api.admin.CreateConnection(ctx, environment, &domain.Connection{
		Provider: "acme", ExternalAccountID: "1",
	}, crypto.NewSecretString(`{"refresh_token":"`+connection+`"}`)))

	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
	require.NoError(t, api.admin.CreateJob(ctx, job))
	run := testutil.BuildRun(job, &testutil.RunOpts{Payload: json.RawMessage(
		`{"customer":{"email":"` + email + `","plan":"pro"},"note":"` + stripe + `","db":"` + variable + `"}`)})
	run.Status = domain.RunStateRunning
	run.Error = failure
	run.Metadata = map[string]string{"token": jobSecret}
	require.NoError(t, api.admin.CreateRun(ctx, run))
	for _, event := range []*domain.RunEvent{
		{Message: "calling https://acme.test/hook?sig=" + queryValue, Data: json.RawMessage(`{"headers":{"X-Acme":"` + header + `"}}`)},
		{Message: "refreshed " + connection, Data: json.RawMessage(`{}`)},
	} {
		event.RunID, event.Type, event.Level = run.ID, domain.EventLog, "info"
		require.NoError(t, api.admin.InsertEvent(ctx, event))
	}
	require.NoError(t, api.admin.CreateRunCheckpoint(ctx, &domain.RunCheckpoint{
		RunID: run.ID, Source: "sdk", State: json.RawMessage(`{"next":"https://acme.test/?sig=` + queryValue + `","Authorization":"` + header + `"}`),
	}))
	require.NoError(t, api.admin.UpsertRunOutput(ctx, &domain.RunOutput{
		RunID: run.ID, OutputKey: "reply", Schema: json.RawMessage(`{}`), Value: json.RawMessage(`{"customer":{"email":"` + email + `"}}`),
	}))

	minted := api.internal(http.MethodPost, "/v1/api-keys", projectID,
		`{"project_id":"`+projectID+`","name":"reader","scopes":["runs:read"],"expires_in_days":1}`)
	require.Equal(t, http.StatusCreated, minted.Code, minted.Body.String())
	var reader CreateAPIKeyResponse
	require.NoError(t, json.Unmarshal(minted.Body.Bytes(), &reader))

	const route = "/debug-bundle"
	read := func(t *testing.T, query string) (string, domain.DebugBundle) {
		t.Helper()
		rec := api.bearer(http.MethodGet, "/v1/runs/"+run.ID+route+query, reader.Key, "")
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var bundle domain.DebugBundle
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &bundle))
		return rec.Body.String(), bundle
	}

	body, bundle := read(t, "")
	require.Len(t, bundle.Events, 2)
	require.Len(t, bundle.Checkpoints, 1)
	require.Len(t, bundle.Outputs, 1)

	t.Run("DBG-022 a secret in a payload is a hash and the rest of the payload stays", func(t *testing.T) {
		assert.NotContains(t, body, stripe)
		assert.Contains(t, string(bundle.Run.Payload), `"plan":"pro"`)
		assert.Regexp(t, `"note":"hmac-sha256:[0-9a-f]{64}"`, string(bundle.Run.Payload))
	})
	t.Run("DBG-023 no sealed value of the project is in the bundle", func(t *testing.T) {
		for _, secret := range []string{variable, jobSecret, connection} {
			assert.NotContains(t, body, secret)
		}
	})
	t.Run("DBG-024 query values of URLs and header values are hashes in events and checkpoints", func(t *testing.T) {
		assert.NotContains(t, body, queryValue)
		assert.NotContains(t, body, header)
		assert.Contains(t, body, "https://acme.test/hook?sig=hmac-sha256:")
	})
	t.Run("DBG-025 the error is what kind of failure it was", func(t *testing.T) {
		assert.NotContains(t, body, "Jane Doe")
		assert.Regexp(t, `^the last attempt failed \(hmac-sha256:[0-9a-f]{64}\)$`, bundle.Run.Error)
	})

	t.Run("DBG-026 payloads and outputs follow the hidden fields of the project", func(t *testing.T) {
		assert.Contains(t, string(bundle.Outputs[0].Value), email, "nothing is hidden by default")

		settings := "/v1/projects/" + projectID + "/settings"
		rec := api.internal(http.MethodPut, settings, projectID, `{"hidden_fields":["customer.email"]}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), `"hidden_fields":["customer.email"]`)

		hidden, after := read(t, "")
		assert.NotContains(t, hidden, email)
		assert.Contains(t, string(after.Run.Payload), `"plan":"pro"`)

		rec = api.internal(http.MethodPut, settings, projectID, `{"hidden_fields":["customer..email"]}`)
		assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
		rec = api.internal(http.MethodPut, settings, projectID, `{"timezone":"UTC"}`)
		assert.Contains(t, rec.Body.String(), `"hidden_fields":["customer.email"]`, "another change keeps the list")
		rec = api.internal(http.MethodPut, settings, projectID, `{"hidden_fields":[]}`)
		assert.Contains(t, rec.Body.String(), `"hidden_fields":[]`)
	})

	readAt := regexp.MustCompile(`"read_at":"[^"]*",`)
	t.Run("DBG-029 no query option changes the answer", func(t *testing.T) {
		for _, query := range []string{"?redact=false", "?raw=true&unredacted=1", "?include_secrets=true", "?reader=project&values_allowed=true"} {
			got, _ := read(t, query)
			assert.JSONEq(t, readAt.ReplaceAllString(body, ""), readAt.ReplaceAllString(got, ""), query)
		}
	})
	t.Run("DBG-029 a bundle whose secrets cannot be looked for is refused", func(t *testing.T) {
		served.SetSealer(brokenSealer{sealer})
		defer served.SetSealer(sealer)
		rec := api.bearer(http.MethodGet, "/v1/runs/"+run.ID+route, reader.Key, "")
		assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
		assert.NotContains(t, rec.Body.String(), email)
	})
}
