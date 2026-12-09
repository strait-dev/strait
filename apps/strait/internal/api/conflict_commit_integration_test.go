//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
	"strait/internal/testutil"
)

// newConflictAPI is the API as a deployment runs it, with secrets sealing on:
// the application role under row level security, one request transaction per
// mutating request, and a pool that reports refused statements to the request.
func newConflictAPI(t *testing.T) appRoleAPI {
	t.Helper()
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	cfg, err := pgxpool.ParseConfig(db.ConnStr)
	require.NoError(t, err)
	cfg.ConnConfig.Tracer = store.RefusalTracer{}
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE strait_app`)
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	scoped := store.NewScopedPool(pool, pool, false)
	st := store.NewWithContextRouting(scoped)
	st.SetSecretEncryptionKey("conflict-commit-encryption-key00")
	keys, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("conflict-commit-encryption-key00"))
	require.NoError(t, err)
	st.SetSealer(projects.NewStoreSealer(projects.NewSealer(keys)))
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:        "test-secret-value",
			JWTSigningKey:         testJWTSigningKey,
			SecretEncryptionKey:   "conflict-commit-encryption-key00",
			AllowPrivateEndpoints: true,
		},
		Store:  st,
		Queue:  newTriggerLimitPgQueQueue(t, db),
		TxPool: scoped,
	})
	closeOnCleanup(t, srv)

	return appRoleAPI{db: db, admin: store.New(db.Pool), srv: srv}
}

func jsonField(t *testing.T, body, field string) string {
	t.Helper()
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &decoded), body)
	value, _ := decoded[field].(string)
	return value
}

// TestUniqueViolationKeepsRequestTransactionUsable pins that a request refused
// for a duplicate answers its own 4xx. The API rolls the request transaction
// back after a client error, and a statement that raised a unique, foreign key
// or check violation aborts it, so a handler that mapped the violation to a 4xx
// without isolating the statement left the request transaction unusable.
func TestUniqueViolationKeepsRequestTransactionUsable(t *testing.T) {
	ctx := context.Background()
	api := newConflictAPI(t)

	projectID := testutil.ID("conflict-commit")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-conflict-commit", Name: "conflict"}))
	require.NoError(t, api.admin.SeedProjectSystemRoles(ctx, projectID))

	post := func(path, body string) (int, string) {
		rec := api.internal(http.MethodPost, path, projectID, body)
		return rec.Code, rec.Body.String()
	}

	t.Run("REST-191 a job under a taken slug conflicts", func(t *testing.T) {
		body := `{"project_id":"` + projectID + `","name":"dup","slug":"dup-job","endpoint_url":"https://example.com/hook"}`
		code, resp := post("/v1/jobs", body)
		require.Equal(t, http.StatusCreated, code, resp)

		code, resp = post("/v1/jobs", body)
		assert.Equal(t, http.StatusConflict, code, resp)
	})

	t.Run("REST-192 an environment under a taken slug conflicts", func(t *testing.T) {
		body := `{"project_id":"` + projectID + `","name":"qa","slug":"qa"}`
		code, resp := post("/v1/environments", body)
		require.Equal(t, http.StatusCreated, code, resp)

		code, resp = post("/v1/environments", body)
		assert.Equal(t, http.StatusConflict, code, resp)
	})

	t.Run("REST-193 renaming an environment onto a taken slug conflicts", func(t *testing.T) {
		code, resp := post("/v1/environments", `{"project_id":"`+projectID+`","name":"other","slug":"other"}`)
		require.Equal(t, http.StatusCreated, code, resp)
		id := jsonField(t, resp, "id")

		rec := api.internal(http.MethodPatch, "/v1/environments/"+id, projectID, `{"slug":"qa"}`)
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	})

	t.Run("REST-194 deleting an environment others inherit from conflicts", func(t *testing.T) {
		code, resp := post("/v1/environments", `{"project_id":"`+projectID+`","name":"parent","slug":"parent"}`)
		require.Equal(t, http.StatusCreated, code, resp)
		parent := jsonField(t, resp, "id")
		code, resp = post("/v1/environments", `{"project_id":"`+projectID+`","name":"child","slug":"child","parent_id":"`+parent+`"}`)
		require.Equal(t, http.StatusCreated, code, resp)

		rec := api.internal(http.MethodDelete, "/v1/environments/"+parent, projectID, "")
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	})

	t.Run("REST-195 deleting an environment jobs run in conflicts", func(t *testing.T) {
		code, resp := post("/v1/environments", `{"project_id":"`+projectID+`","name":"busy","slug":"busy"}`)
		require.Equal(t, http.StatusCreated, code, resp)
		busy := jsonField(t, resp, "id")
		code, resp = post("/v1/jobs", `{"project_id":"`+projectID+`","name":"in-busy","slug":"in-busy","endpoint_url":"https://example.com/hook","environment_id":"`+busy+`"}`)
		require.Equal(t, http.StatusCreated, code, resp)

		rec := api.internal(http.MethodDelete, "/v1/environments/"+busy, projectID, "")
		assert.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	})

	t.Run("REST-196 a secret under a taken key conflicts", func(t *testing.T) {
		code, resp := post("/v1/environments", `{"project_id":"`+projectID+`","name":"secrets","slug":"secrets"}`)
		require.Equal(t, http.StatusCreated, code, resp)
		body := `{"project_id":"` + projectID + `","secret_key":"DUP_KEY","value":"v","environment":"secrets"}`
		code, resp = post("/v1/secrets", body)
		require.Equal(t, http.StatusCreated, code, resp)

		code, resp = post("/v1/secrets", body)
		assert.Equal(t, http.StatusConflict, code, resp)
	})

	t.Run("REST-197 a second job canary conflicts", func(t *testing.T) {
		code, resp := post("/v1/jobs", `{"project_id":"`+projectID+`","name":"canary","slug":"canary-job","endpoint_url":"https://example.com/hook"}`)
		require.Equal(t, http.StatusCreated, code, resp)
		jobID := jsonField(t, resp, "id")
		rec := api.internal(http.MethodPatch, "/v1/jobs/"+jobID, projectID, `{"name":"canary v2","endpoint_url":"https://example.com/hook2"}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		body := `{"source_version":1,"target_version":2,"traffic_pct":10}`
		code, resp = post("/v1/jobs/"+jobID+"/canary", body)
		require.Equal(t, http.StatusCreated, code, resp)

		code, resp = post("/v1/jobs/"+jobID+"/canary", body)
		assert.Equal(t, http.StatusConflict, code, resp)
	})

	t.Run("REST-198 a second mapping of a claim value conflicts", func(t *testing.T) {
		roles, err := api.admin.ListProjectRolesScoped(ctx, testutil.AccessProjectScope(projectID), 10, nil)
		require.NoError(t, err)
		require.NotEmpty(t, roles)

		body := `{"claim_name":"sub","claim_value":"client-1","role_id":"` + roles[0].ID + `"}`
		code, resp := post("/v1/oidc-mappings", body)
		require.Equal(t, http.StatusCreated, code, resp)

		code, resp = post("/v1/oidc-mappings", body)
		assert.Equal(t, http.StatusConflict, code, resp)
	})

	t.Run("REST-199 a second workflow canary conflicts", func(t *testing.T) {
		code, resp := post("/v1/workflows", `{"project_id":"`+projectID+`","name":"canary wf","slug":"canary-wf"}`)
		require.Equal(t, http.StatusCreated, code, resp)
		workflowID := jsonField(t, resp, "id")
		rec := api.internal(http.MethodPatch, "/v1/workflows/"+workflowID, projectID, `{"name":"canary wf v2"}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

		body := `{"workflow_id":"` + workflowID + `","source_version":1,"target_version":2,"traffic_pct":10}`
		code, resp = post("/v1/canary-deployments", body)
		require.Equal(t, http.StatusCreated, code, resp)

		code, resp = post("/v1/canary-deployments", body)
		assert.Equal(t, http.StatusConflict, code, resp)
	})
}
