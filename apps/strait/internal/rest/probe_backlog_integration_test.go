//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/health"
	"strait/internal/store"
	"strait/internal/testutil"
)

// backlogRows is the queued backlog the probes are measured against. The default
// keeps the suite quick; set STRAIT_FAULT_BACKLOG_ROWS=5000000 for the full run.
func backlogRows(t *testing.T) int {
	t.Helper()
	if raw := os.Getenv("STRAIT_FAULT_BACKLOG_ROWS"); raw != "" {
		rows, err := strconv.Atoi(raw)
		require.NoError(t, err)
		return rows
	}
	return 200_000
}

func seedQueuedBacklog(t *testing.T, ctx context.Context, pool *pgxpool.Pool, rows int) {
	t.Helper()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	// Replica role skips the wake triggers, which are not under test.
	for _, statement := range []string{`SET session_replication_role = replica`, `SET statement_timeout = 0`} {
		_, err = conn.Exec(ctx, statement)
		require.NoError(t, err)
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx), `RESET session_replication_role`)
		_, _ = conn.Exec(context.WithoutCancel(ctx), `RESET statement_timeout`)
	}()
	_, err = conn.Exec(ctx, `
		INSERT INTO runs (project_id, definition_id, queued_at)
		SELECT $1, $2, now() FROM generate_series(1, $3::int)`,
		testutil.ID("backlog-project"), testutil.ID("backlog-job"), rows)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `ANALYZE runs`)
	require.NoError(t, err)
}

func smallPool(t *testing.T, ctx context.Context, connStr string, size int32) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(connStr)
	require.NoError(t, err)
	cfg.MaxConns = size
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// probeChecks registers the checks of a worker node as cmd/strait does: the
// database on the connection kept for probes, everything else on the request
// pool.
func probeChecks(requests, probe *pgxpool.Pool) *health.Registry {
	queries := store.New(requests)
	registry := health.NewRegistry()
	registry.Register(health.NewChecker("database", store.New(probe).Ping))
	registry.Register(health.NewAuditProbe(queries))
	registry.Register(health.NewAuditDMLGuardProbe(queries))
	registry.Register(health.NewQueueDepthChecker(func(ctx context.Context) (int64, error) {
		return queries.QueuedRunsUpTo(ctx, 1001)
	}, 1000))
	return registry
}

type probeResult struct {
	calls, succeeded int
	max              time.Duration
}

// callProbe calls path once every 100ms, giving each call the second a load
// balancer would.
func callProbe(ctx context.Context, handler http.Handler, path string, calls int) probeResult {
	result := probeResult{calls: calls}
	for range calls {
		callCtx, cancel := context.WithTimeout(ctx, time.Second)
		recorder := httptest.NewRecorder()
		started := time.Now()
		handler.ServeHTTP(recorder, httptest.NewRequestWithContext(callCtx, http.MethodGet, path, nil))
		elapsed := time.Since(started)
		cancel()
		result.max = max(result.max, elapsed)
		if recorder.Code == http.StatusOK && elapsed < time.Second {
			result.succeeded++
		}
		time.Sleep(100 * time.Millisecond)
	}
	return result
}

// TestIntegration_REST172_ProbesHoldWithABacklogAndAFullPool is the overload
// that used to take every node out of rotation at once.
func TestIntegration_REST172_ProbesHoldWithABacklogAndAFullPool(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	t.Cleanup(cancel)
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-probe-backlog")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	require.NoError(t, db.CleanTables(ctx))
	rows := backlogRows(t)
	seedQueuedBacklog(t, ctx, db.Pool, rows)
	t.Cleanup(func() { assert.NoError(t, db.CleanTables(context.Background())) })

	requests := smallPool(t, ctx, db.ConnStr, 4)
	probe := smallPool(t, ctx, db.ConnStr, 1)
	server := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret: "test-secret-value",
			JWTSigningKey:  testJWTSigningKey,
		},
		Store:          store.New(requests),
		Queue:          &mockQueue{},
		HealthRegistry: probeChecks(requests, probe),
	})
	closeOnCleanup(t, server)

	for range 4 {
		held, err := requests.Acquire(ctx)
		require.NoError(t, err)
		t.Cleanup(held.Release)
	}

	// Long enough to cross several sampler passes.
	ready := callProbe(ctx, server, "/health/ready", 150)
	live := callProbe(ctx, server, "/health", 50)

	t.Logf("REST-172 %d queued, pool full: ready %d/%d ok, max %s; live %d/%d ok, max %s",
		rows, ready.succeeded, ready.calls, ready.max, live.succeeded, live.calls, live.max)
	assert.Equal(t, ready.calls, ready.succeeded, "REST-172: readiness failed under overload")
	assert.Equal(t, live.calls, live.succeeded, "REST-172: liveness failed under overload")
}
