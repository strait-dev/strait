//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/workflows"
)

// A trigger of a workflow takes its key from the header as every other call does, or from its body. The older name of
// the header counts only without the new one.
func TestREST075_AWorkflowTriggerHonorsTheHeader(t *testing.T) {
	ctx := context.Background()
	f := newCreatorAPI(t)
	queries, ok := f.srv.store.(*store.Queries)
	require.True(t, ok)
	queries.SetSecretEncryptionKey("trigger-route-secret-encryption-key")
	var err error
	f.srv.workflows, err = workflows.New(workflows.Config{Store: queries, CheckURL: func(context.Context, string) error { return nil }})
	require.NoError(t, err)
	project := createdProject(t, f.as(t, "owner", "", http.MethodPost, "/v2/projects", f.body("Keyed"))).ID
	registered := f.internal(http.MethodPost, "/v2/workflows/register", project, `{"protocol":"`+domain.WorkflowProtocolVersion+`","code_version":"v1",
		"url":"https://shop.example.com/api/strait","signing_secret":"a-signing-secret-of-at-least-32-bytes","workflows":[{"slug":"order"}]}`)
	require.Equal(t, http.StatusOK, registered.Code, registered.Body.String())
	var workflow string
	require.NoError(t, f.db.Pool.QueryRow(ctx, `SELECT id::text FROM workflows WHERE project_id = $1`, project).Scan(&workflow))

	trigger := func(body string, headers map[string]string) string {
		request := authedProjectRequest(http.MethodPost, "/v2/workflows/"+workflow+"/trigger", body, project)
		for name, value := range headers {
			request.Header.Set(name, value)
		}
		w := httptest.NewRecorder()
		publicidtest.Customer(f.srv).ServeHTTP(w, request)
		require.Less(t, w.Code, http.StatusBadRequest, w.Body.String())
		var run struct {
			ID string `json:"id"`
		}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &run))
		require.NotEmpty(t, run.ID)
		return run.ID
	}

	first := trigger(`{"payload":{}}`, map[string]string{"Idempotency-Key": "one"})
	assert.Equal(t, first, trigger(`{"payload":{}}`, map[string]string{"Idempotency-Key": "one"}))
	assert.Equal(t, first, trigger(`{"payload":{}}`, map[string]string{"Idempotency-Key": "one", "X-Idempotency-Key": "two"}))
	older := trigger(`{"payload":{}}`, map[string]string{"X-Idempotency-Key": "two"})
	assert.NotEqual(t, first, older)
	assert.Equal(t, older, trigger(`{"payload":{},"idempotency_key":"two"}`, nil))
	assert.NotEqual(t, first, trigger(`{"payload":{}}`, nil))
}
