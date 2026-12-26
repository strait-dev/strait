//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflows"
)

// areaRoutes is the API with two projects of one kind of content, and an environment in the first with a job of its
// own.
type areaRoutes struct {
	*kindRuns

	theirs string
	env    string
	envJob *domain.Job
}

func newAreaRoutes(t *testing.T) *areaRoutes {
	t.Helper()
	a := &areaRoutes{kindRuns: newKindRuns(t), theirs: testutil.ID("area-theirs")}
	queries, ok := a.srv.store.(*store.Queries)
	require.True(t, ok)
	queries.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	var err error
	a.srv.workflows, err = workflows.New(workflows.Config{Store: queries, CheckURL: httputil.AllowPrivate(true).Validate})
	require.NoError(t, err)
	require.NoError(t, a.admin.CreateProject(t.Context(), &domain.Project{ID: a.theirs, OrgID: "org-area-theirs", Name: "theirs"}))
	env := &domain.Environment{ProjectID: a.project, Name: "Staging", Slug: "staging"}
	require.NoError(t, a.admin.CreateEnvironment(t.Context(), testutil.AccessProjectScope(a.project), env))
	a.env = env.ID
	a.envJob = testutil.MustCreateJob(t, t.Context(), a.admin, &testutil.JobOpts{ProjectID: &a.project})
	a.exec(t, `UPDATE jobs SET environment_id = $2 WHERE id = $1`, a.envJob.ID, a.env)
	return a
}

// bearer and internal give the test the answer as a customer gets it, with public ids.
func (a *areaRoutes) bearer(method, path, key, body string) *httptest.ResponseRecorder {
	return a.call(method, path, body, http.Header{"Authorization": {"Bearer " + key}})
}

func (a *areaRoutes) internal(method, path, projectID, body string) *httptest.ResponseRecorder {
	return a.call(method, path, body, http.Header{"X-Internal-Secret": {"test-secret-value"}, "X-Project-Id": {projectID}})
}

func (a *areaRoutes) call(method, path, body string, header http.Header) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	r.Header = header
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	a.srv.ServeHTTP(rec, publicidtest.Request(r))
	return rec
}

// key makes an API key of a project. One with an environment reaches nothing else.
func (a *areaRoutes) key(t *testing.T, project, environment string, scopes ...string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"project_id": project, "name": domain.NewIDString(), "environment_id": environment, "expires_in_days": 1, "scopes": scopes,
	})
	require.NoError(t, err)
	return answered[CreateAPIKeyResponse](t, a.internal(http.MethodPost, "/v2/api-keys", project, string(body)), http.StatusCreated).Key
}

// entries counts the Record entries of an action on a thing.
func (a *areaRoutes) entries(t *testing.T, action, id string) int {
	t.Helper()
	return a.count(t, `SELECT count(*) FROM record_entries WHERE action = $1 AND subject_id = $2`, action, id)
}

// statuses sends the same call with each key and returns the statuses.
func (a *areaRoutes) statuses(method, path, body string, keys ...string) []int {
	codes := make([]int, len(keys))
	for i, key := range keys {
		codes[i] = a.bearer(method, path, key, body).Code
	}
	return codes
}

// refusal is the message of an error answer.
func refusal(t *testing.T, rec *httptest.ResponseRecorder, code int) string {
	t.Helper()
	require.Equal(t, code, rec.Code, rec.Body.String())
	var answer struct{ Error APIError }
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &answer))
	return answer.Error.Message
}

func assertNear(t *testing.T, want time.Time, got *time.Time) {
	t.Helper()
	if assert.NotNil(t, got) {
		assert.WithinDuration(t, want, *got, time.Second)
	}
}
