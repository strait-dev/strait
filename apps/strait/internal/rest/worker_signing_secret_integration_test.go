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
	"strait/internal/store"
)

const workerSigningPath = "/v2/settings/worker-signing-secret"

//nolint:paralleltest // swaps the process default logger.
func TestWorkerSigningSecret_IsShownOneTime(t *testing.T) {
	a := newAreaRoutes(t)
	key := a.key(t, a.project, "", domain.PermissionSecretsRead, domain.PermissionSecretsWrite)
	query := "?environment=" + a.env
	scope, err := store.NewScope(a.project, a.env)
	require.NoError(t, err)
	logs := secSecretsCaptureLogs(t)
	var answers []string
	send := func(method, path, body string) *httptest.ResponseRecorder {
		rec := a.bearer(method, path, key, body)
		answers = append(answers, rec.Body.String())
		return rec
	}
	read := func() WorkerSigningSecretDates {
		return answered[WorkerSigningSecretDates](t, send(http.MethodGet, workerSigningPath+query, ""), http.StatusOK)
	}
	rotate := func(body string) RotatedWorkerSigningSecret {
		return answered[RotatedWorkerSigningSecret](t, a.bearer(http.MethodPost, workerSigningPath+"/rotate"+query, key, body), http.StatusOK)
	}

	assert.Equal(t, http.StatusNotFound, send(http.MethodGet, workerSigningPath+query, "").Code)
	assert.Equal(t, http.StatusNotFound, send(http.MethodDelete, workerSigningPath+query, "").Code)
	first := rotate(`{}`)
	require.True(t, strings.HasPrefix(first.Secret, "whsec_"))
	assert.Nil(t, first.PreviousExpiresAt)
	assert.Equal(t, first.WorkerSigningSecretDates, read())

	second := rotate(`{}`)
	assert.NotEqual(t, first.Secret, second.Secret)
	require.NotNil(t, second.PreviousExpiresAt)
	assert.WithinDuration(t, time.Now().Add(24*time.Hour), *second.PreviousExpiresAt, time.Minute, "a day when nothing is said")
	assert.Equal(t, second.WorkerSigningSecretDates, read())
	a.admin.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	opened, err := a.admin.OpenWorkerSigningSecrets(t.Context(), scope)
	require.NoError(t, err)
	assert.Equal(t, []string{second.Secret, first.Secret}, []string{string(opened.Current.Reveal()), string(opened.Previous.Reveal())})

	third := rotate(`{"grace_period_secs":0}`)
	assert.Nil(t, third.PreviousExpiresAt)
	for body, code := range map[string]int{`{"grace_period_secs":604801}`: 400, `{"grace_period_secs":-1}`: 400, `{"grace_period_minutes":5}`: 422} {
		assert.Equal(t, code, send(http.MethodPost, workerSigningPath+"/rotate"+query, body).Code, body)
	}
	var entries, stored string
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT row_to_json(s)::text FROM worker_signing_secrets s WHERE project_id = $1`, a.project).Scan(&stored))
	assert.Equal(t, http.StatusNoContent, send(http.MethodDelete, workerSigningPath+query, "").Code)
	assert.Equal(t, http.StatusNotFound, send(http.MethodGet, workerSigningPath+query, "").Code)
	assert.Equal(t, 3, a.entries(t, domain.AuditActionWorkerSigningSecretRotated, a.env))
	assert.Equal(t, 1, a.entries(t, domain.AuditActionWorkerSigningSecretDeleted, a.env))

	// Nothing but the answer that made it has it.
	require.NoError(t, a.db.Pool.QueryRow(t.Context(), `SELECT string_agg(data::text, ' ') FROM record_entries WHERE project_id = $1`, a.project).Scan(&entries))
	for _, secret := range []string{first.Secret, second.Secret, third.Secret} {
		for place, text := range map[string]string{"the log": logs.String(), "the Record": entries, "the row": stored, "another answer": strings.Join(answers, " ")} {
			assert.NotContains(t, text, strings.TrimPrefix(secret, "whsec_"), place)
		}
	}
}

func TestWorkerSigningSecret_StaysInItsScope(t *testing.T) {
	a := newAreaRoutes(t)
	scopes := []string{domain.PermissionSecretsRead, domain.PermissionSecretsWrite}
	ours, stranger, bound := a.key(t, a.project, "", scopes...), a.key(t, a.theirs, "", scopes...), a.key(t, a.project, a.env, scopes...)
	reader, writer := a.key(t, a.project, "", domain.PermissionSecretsRead), a.key(t, a.project, "", domain.PermissionSecretsWrite)
	rotate, named := workerSigningPath+"/rotate", "?environment="+a.env

	assert.Equal(t, []int{403}, a.statuses(http.MethodPost, rotate, `{}`, reader))
	assert.Equal(t, []int{404}, a.statuses(http.MethodPost, rotate+named, `{}`, stranger), "an environment of another project")
	assert.Equal(t, []int{404, 404}, a.statuses(http.MethodPost, rotate+"?environment=no-such-environment", `{}`, ours, bound))
	assert.Zero(t, a.count(t, `SELECT count(*) FROM worker_signing_secrets`))

	// A key with no environment makes that of the workers with no environment, which a bound key does not see.
	assert.Equal(t, []int{200}, a.statuses(http.MethodPost, rotate, `{}`, writer))
	assert.Equal(t, []int{200, 404, 404, 200, 403}, a.statuses(http.MethodGet, workerSigningPath, "", ours, stranger, bound, reader, writer))
	// A bound key makes and reads that of its environment, named or not.
	assert.Equal(t, []int{200}, a.statuses(http.MethodPost, rotate, `{}`, bound))
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM worker_signing_secrets WHERE environment_id = $1`, a.env))
	assert.Equal(t, []int{200, 200, 404}, a.statuses(http.MethodGet, workerSigningPath+named, "", bound, ours, stranger))

	// Deleting one leaves the other.
	assert.Equal(t, []int{403, 204}, a.statuses(http.MethodDelete, workerSigningPath, "", reader, bound))
	assert.Equal(t, 1, a.count(t, `SELECT count(*) FROM worker_signing_secrets WHERE project_id = $1 AND environment_id IS NULL`, a.project))
}
