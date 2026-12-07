//go:build integration

package e2e_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// projectAPIKey creates a key of projectID with the given scopes, bound to
// environmentID when it is not empty.
func projectAPIKey(t *testing.T, projectID, environmentID string, scopes ...string) string {
	t.Helper()
	body := map[string]any{"project_id": projectID, "name": testutil.ID("key"), "scopes": scopes, "expires_in_days": 30}
	if environmentID != "" {
		body["environment_id"] = environmentID
	}
	w := doRequest(t, http.MethodPost, "/v1/api-keys/", mustJSON(t, body), projectID)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	return asString(t, mustDecodeObject(t, w), "key")
}

func keyRequest(method, path, key string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("Authorization", "Bearer "+key)
	w := httptest.NewRecorder()
	testServer.ServeHTTP(w, req)
	return w
}

func TestWorkflowDeadLettersE2E(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-194 a project lists and replays its dead letters and no other project can", func(t *testing.T) {
		mustClean(t)
		owner, other := newID(), newID()
		for _, project := range []string{owner, other} {
			require.NoError(t, testStore.CreateProject(ctx, &domain.Project{ID: project, OrgID: testutil.ID("dead-letter-org"), Name: project}))
		}
		env := doRequest(t, http.MethodPost, "/v1/environments/",
			fmt.Sprintf(`{"project_id":"%s","name":"staging","slug":"staging"}`, owner), owner)
		require.Equal(t, http.StatusCreated, env.Code, env.Body.String())

		var id string
		require.NoError(t, testEnv.DB.Pool.QueryRow(ctx, `
			INSERT INTO workflow_dead_letters (project_id, kind, subject_id, attempts, last_error)
			VALUES ($1, 'sleep', $2, 11, 'dependent could not start') RETURNING id::text`,
			owner, testutil.ID("trigger")).Scan(&id))

		reader := projectAPIKey(t, owner, "", domain.ScopeWorkflowsRead)
		writer := projectAPIKey(t, owner, "", domain.ScopeWorkflowsRead, domain.ScopeWorkflowsWrite)
		stranger := projectAPIKey(t, other, "", domain.ScopeWorkflowsRead, domain.ScopeWorkflowsWrite)
		bound := projectAPIKey(t, owner, asString(t, mustDecodeObject(t, env), "id"),
			domain.ScopeWorkflowsRead, domain.ScopeWorkflowsWrite)
		replay := "/v1/workflow-dead-letters/" + id + "/replay"

		listed := keyRequest(http.MethodGet, "/v1/workflow-dead-letters", reader)
		require.Equal(t, http.StatusOK, listed.Code, listed.Body.String())
		items, ok := mustDecodeObject(t, listed)["data"].([]any)
		require.True(t, ok, listed.Body.String())
		require.Len(t, items, 1)
		item, ok := items[0].(map[string]any)
		require.True(t, ok)
		assert.Equal(t, id, item["id"])
		assert.Equal(t, "sleep", item["kind"])
		assert.Equal(t, "dependent could not start", item["last_error"])

		foreign := keyRequest(http.MethodGet, "/v1/workflow-dead-letters", stranger)
		require.Equal(t, http.StatusOK, foreign.Code)
		assert.NotContains(t, foreign.Body.String(), id)
		assert.Equal(t, http.StatusNotFound, keyRequest(http.MethodPost, replay, stranger).Code)
		assert.Equal(t, http.StatusForbidden, keyRequest(http.MethodPost, replay, reader).Code, "replay needs workflows:write")
		assert.Equal(t, http.StatusForbidden, keyRequest(http.MethodGet, "/v1/workflow-dead-letters", bound).Code)
		assert.Equal(t, http.StatusForbidden, keyRequest(http.MethodPost, replay, bound).Code)

		replayed := keyRequest(http.MethodPost, replay, writer)
		require.Equal(t, http.StatusOK, replayed.Code, replayed.Body.String())
		assert.Equal(t, id, mustDecodeObject(t, replayed)["id"])
		assert.Equal(t, http.StatusNotFound, keyRequest(http.MethodPost, replay, writer).Code)
		assert.Equal(t, http.StatusNotFound,
			keyRequest(http.MethodPost, "/v1/workflow-dead-letters/not-an-id/replay", writer).Code)

		var timers int
		require.NoError(t, testEnv.DB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM timers WHERE project_id = $1 AND kind = 'sleep'`, owner).Scan(&timers))
		assert.Equal(t, 1, timers)
	})
}
