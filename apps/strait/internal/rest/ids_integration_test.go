//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The id of another kind of thing is answered as an id that names nothing, so the two cannot be told apart.
func TestREST030_WrongPrefixReadsAsAMissingRow(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)
	projectID := testutil.ID("project-wrong-prefix")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-wrong-prefix", Name: "wrong"}))

	public := func(prefix domain.IDPrefix) string {
		id, err := domain.EncodeID(prefix, uuid.Must(uuid.NewV7()))
		require.NoError(t, err)
		return id
	}
	answer := func(method, path string) (int, APIError) {
		body := ""
		if method != http.MethodGet && method != http.MethodDelete {
			body = `{}`
		}
		rec := api.internal(method, path, projectID, body)
		var got struct{ Error APIError }
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got), "%s %s: %s", method, path, rec.Body.String())
		return rec.Code, got.Error
	}

	compared := map[string]bool{}
	for _, op := range api.srv.operations().ops {
		params := pathParamNames(op.path)
		if len(params) != 1 || !op.refusesPathIDs() || op.plane == PlaneStream {
			continue
		}
		name := params[0]
		other := domain.IDPrefixRun
		if name == pathParamRunID {
			other = domain.IDPrefixJob
		}
		of := func(prefix domain.IDPrefix) string { return strings.ReplaceAll(op.path, "{"+name+"}", public(prefix)) }

		status, wrong := answer(op.method, of(other))
		assert.Equal(t, http.StatusNotFound, status, op.name())

		status, missing := answer(op.method, of(pathIDs[name].prefix))
		assert.NotEqual(t, store.MalformedIDMessage, missing.Message, "%s takes the prefix of its own", op.name())
		if status == http.StatusNotFound {
			assert.Equal(t, missing, wrong, op.name())
			compared[name] = true
		}
	}
	assert.Greater(t, len(compared), 15)
}
