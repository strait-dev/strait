//go:build integration

package rest

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/publicid/publicidtest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// appRoleAPI is the API as a deployment runs it: the application role, so row
// level security applies, with each statement and request transaction scoped by
// the request.
type appRoleAPI struct {
	db    *testutil.TestDB
	admin *store.Queries
	srv   *Server
	// pool is the pool of the server's own path, under the application role.
	pool *pgxpool.Pool
}

func newAppRoleAPI(t *testing.T) appRoleAPI {
	t.Helper()
	return newAppRoleAPIWith(t, func(*config.Config) {})
}

// newAppRoleAPIWith is newAppRoleAPI with a change to its config.
func newAppRoleAPIWith(t *testing.T, change func(*config.Config)) appRoleAPI {
	t.Helper()
	ctx := context.Background()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	pool := appRolePool(t, db.ConnStr)
	scoped := store.NewScopedPool(pool, pool, false)
	queries, runs := store.NewWithContextRouting(scoped), newTriggerLimitPgQueQueue(t, db)
	queries.SetSecretEncryptionKey("app-role-secret-encryption-key00")
	engine := pipelines.NewPipelineEngine(queries, runs, slog.Default())
	cfg := &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey}
	change(cfg)
	srv := NewServer(ServerDeps{
		Config:           cfg,
		Store:            queries,
		Queue:            runs,
		TxPool:           scoped,
		PipelineEngine:   engine,
		PipelineCallback: pipelines.NewStepCallback(queries, engine, slog.Default()),
	})
	closeOnCleanup(t, srv)
	withRunControls(t, srv)

	return appRoleAPI{db: db, admin: store.New(db.Pool), srv: srv, pool: pool}
}

// appRolePool is a pool on connStr whose sessions run as the application role, as the server's are.
func appRolePool(t *testing.T, connStr string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(connStr)
	require.NoError(t, err)
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE strait_app`)
		return err
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// internal sends a request with the internal secret. An empty projectID names no
// project.
func (a appRoleAPI) internal(method, path, projectID, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	if projectID != "" {
		req.Header.Set("X-Project-Id", projectID)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	publicidtest.Customer(a.srv).ServeHTTP(rec, req)
	return rec
}

func (a appRoleAPI) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, a.db.Pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

// TestMembershipChangesCommit guards the writes that drop a user's cached
// permissions: dropping them must not abort the request's transaction.
func TestMembershipChangesCommit(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	const orgID, userID = "org-membership-writes", "user-member"
	projectID := testutil.ID("membership-writes")
	require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: orgID, Name: "membership"}))
	require.NoError(t, api.admin.SeedProjectSystemRoles(ctx, projectID))
	roles, err := api.admin.ListProjectRolesScoped(ctx, testutil.AccessProjectScope(projectID), 10, nil)
	require.NoError(t, err)
	require.NotEmpty(t, roles)

	require.Equal(t, http.StatusOK,
		api.internal(http.MethodPut, "/v2/instance/organizations/"+orgID+"/members/"+userID, "", memberBody("member")).Code)

	assignments := func() int {
		return api.count(t, `SELECT COUNT(*) FROM project_member_roles WHERE project_id = $1 AND user_id = $2`, projectID, userID)
	}

	t.Run("PROJ-040 an assigned member is saved", func(t *testing.T) {
		rec := api.internal(http.MethodPut, "/v2/members/"+userID, projectID,
			`{"role_id":"`+roles[0].ID+`"}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, 1, assignments())
	})

	t.Run("PROJ-044 removing an organization member ends their project roles", func(t *testing.T) {
		require.Equal(t, 1, assignments())
		rec := api.internal(http.MethodDelete, "/v2/instance/organizations/"+orgID+"/members/"+userID, "", memberBody(""))
		require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		assert.Zero(t, assignments())
	})
}

// The organization lists answer for every project of the organization, also to
// a request that names one project: a read held to that project would list only
// its rows and say nothing of the rest.
func TestOrganizationListsSpanItsProjects(t *testing.T) {
	ctx := context.Background()
	api := newAppRoleAPI(t)

	orgID := uuid.Must(uuid.NewV7()).String()
	projects := []string{testutil.ID("org-lists-a"), testutil.ID("org-lists-b")}
	for _, id := range projects {
		require.NoError(t, api.admin.CreateProject(ctx, &domain.Project{ID: id, OrgID: orgID, Name: id}))
		job := testutil.MustCreateJob(t, ctx, api.admin, &testutil.JobOpts{ProjectID: &id})
		testutil.MustCreateRun(t, ctx, api.admin, job, nil)
	}

	for _, list := range []string{"jobs", "runs"} {
		t.Run("ACC-128 the organization's "+list+" span its projects", func(t *testing.T) {
			rec := api.internal(http.MethodGet, "/v2/organizations/"+orgID+"/"+list, projects[0], "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			for _, id := range projects {
				assert.Contains(t, rec.Body.String(), id)
			}
		})
	}
}
