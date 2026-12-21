//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/queue"
	"strait/internal/rest"
	"strait/internal/store"
	"strait/internal/testutil"
)

// Q7 of the P8 plan: on an empty migrated database the seed prints exactly one JSON object with a public
// organization id, a public project id and a strait_ key; the key works against the API with every permission; and a
// second run refuses, because the database is no longer empty, and creates nothing more.
func TestSeedDevOnAnEmptyDatabaseMakesAKeyThatWorks(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupTestDB(ctx, "../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	cfg := &config.Config{DatabaseURL: db.ConnStr, Mode: "all", DBMaxConns: 20, DeploymentEnvironment: "development"}

	var stdout bytes.Buffer
	require.NoError(t, runSeedDev(ctx, cfg, &stdout))

	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	require.Len(t, lines, 1, "stdout holds one line: %q", stdout.String())
	t.Logf("seed-dev printed %s", lines[0])
	var seeded map[string]string
	require.NoError(t, json.Unmarshal([]byte(lines[0]), &seeded))
	assert.Len(t, seeded, 3)
	assert.True(t, strings.HasPrefix(seeded["api_key"], "strait_"), seeded["api_key"])
	orgPrefix, _, err := domain.DecodeID(seeded["organization_id"])
	require.NoError(t, err)
	assert.Equal(t, domain.IDPrefixOrganization, orgPrefix)
	projectPrefix, _, err := domain.DecodeID(seeded["project_id"])
	require.NoError(t, err)
	assert.Equal(t, domain.IDPrefixProject, projectPrefix)

	api := seededAPI(t, cfg)
	for _, path := range []string{"/v2/jobs", "/v2/environments", "/v2/api-keys"} {
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+seeded["api_key"])
		rec := httptest.NewRecorder()
		api.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusOK, rec.Code, "%s: %s", path, rec.Body.String())
	}
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/jobs",
		strings.NewReader(`{"name":"seeded","slug":"seeded","dispatch_mode":"worker"}`))
	req.Header.Set("Authorization", "Bearer "+seeded["api_key"])
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

	var again bytes.Buffer
	require.ErrorIs(t, runSeedDev(ctx, cfg, &again), projects.ErrInstanceNotEmpty)
	assert.Empty(t, again.String())
	var projects, keys int
	require.NoError(t, db.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM projects), (SELECT count(*) FROM api_keys)`).Scan(&projects, &keys))
	assert.Equal(t, 1, projects)
	assert.Equal(t, 1, keys)
}

// seededAPI is the API of the database the seed wrote, built as runServe builds it.
func seededAPI(t *testing.T, cfg *config.Config) http.Handler {
	t.Helper()
	pools, err := connectDatabasePools(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pools.Close)
	paths, err := newDataPaths(pools, queue.PgQueConfig{TickInterval: 10 * time.Millisecond}, nil,
		func(*store.Queries) error { return nil })
	require.NoError(t, err)
	srv := rest.NewServer(rest.ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: "aaaa-test-jwt-signing-key-00000000"},
		Store:  paths.api.queries, Queue: paths.api.queue, TxPool: paths.api.db, AnalyticsDB: pools.analyticsDB,
	})
	t.Cleanup(srv.Close)
	return srv
}
