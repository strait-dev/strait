package store_test

import (
	"context"
	"testing"

	"strait/internal/config"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A process opens no more connections with two pools than DB_MAX_CONNS allows,
// and neither pool is ever empty.
func TestPoolShares(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name          string
		mode          string
		total, wanted int32
		app, platform int32
	}{
		{name: "DB-025 an api node keeps most for requests", mode: "api", total: 20, app: 16, platform: 4},
		{name: "DB-025 a worker leaves room for its lock sessions", mode: "worker", total: 20, app: 8, platform: 12},
		{name: "DB-025 all splits evenly", mode: "all", total: 20, app: 10, platform: 10},
		{name: "DB-025 a setting wins over the mode", mode: "api", total: 20, wanted: 7, app: 13, platform: 7},
		{name: "DB-025 a share leaves the other pool a connection", mode: "api", total: 20, wanted: 40, app: 1, platform: 19},
		{name: "DB-025 a small pool still has both", mode: "api", total: 3, app: 2, platform: 1},
		{name: "DB-025 one connection becomes one of each", mode: "all", total: 1, app: 1, platform: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			app, platform := store.PoolShares(&config.Config{
				Mode: tc.mode, DBMaxConns: tc.total, DBMinConns: tc.total, DBPlatformMaxConns: tc.wanted,
			})
			assert.Equal(t, tc.app, app.Max, "application pool")
			assert.Equal(t, tc.platform, platform.Max, "platform pool")
			assert.LessOrEqual(t, app.Min, app.Max)
			assert.LessOrEqual(t, platform.Min, platform.Max)
		})
	}
}

// The platform setting reaches the server as a startup parameter, or from the
// role of DATABASE_PLATFORM_URL, and never as a statement a pooler could leave
// on a shared connection.
func TestNewPlatformPoolConfig(t *testing.T) {
	t.Parallel()

	const (
		pooled = "postgres://strait_app:p@pooler:6432/strait"
		direct = "postgres://strait_app:p@postgres:5432/strait"
		role   = "postgres://strait_platform:p@pooler:6432/strait"
	)
	for _, tc := range []struct {
		name          string
		direct, named string
		host          string
		asks          bool
	}{
		{name: "DB-025 one URL asks for the scope as it connects", host: "pooler", asks: true},
		{name: "DB-025 the direct URL is preferred", direct: direct, host: "postgres", asks: true},
		{name: "DB-025 a platform URL leaves the scope to its role", direct: direct, named: role, host: "pooler"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := store.NewPlatformPoolConfig(&config.Config{
				DatabaseURL: pooled, DatabaseDirectURL: tc.direct, DatabasePlatformURL: tc.named, DBMaxConns: 4,
			})
			require.NoError(t, err)
			assert.Equal(t, tc.host, got.ConnConfig.Host)
			if tc.asks {
				assert.Equal(t, "on", got.ConnConfig.RuntimeParams["app.platform_scope"])
				return
			}
			assert.Equal(t, "strait_platform", got.ConnConfig.User)
			assert.NotContains(t, got.ConnConfig.RuntimeParams, "app.platform_scope")
		})
	}

	app, err := store.NewPoolConfig(&config.Config{DatabaseURL: pooled, DBMaxConns: 4})
	require.NoError(t, err)
	assert.NotContains(t, app.ConnConfig.RuntimeParams, "app.platform_scope", "DB-025 the application pool never asks")
}

// A context carries one scope, and the one set last is the one it carries.
func TestContextScope(t *testing.T) {
	t.Parallel()

	base := context.Background()
	platform := store.PlatformContext(base, store.PlatformScheduler)
	project := store.ProjectScopedContext(platform, "project-a")
	back := store.PlatformContext(project, store.PlatformRelay)
	cleared := store.ProjectScopedContext(platform, "")

	for _, tc := range []struct {
		name    string
		ctx     context.Context //nolint:containedctx // the context is the input under test
		project string
		reason  store.PlatformReason
	}{
		{name: "DB-025 no scope", ctx: base},
		{name: "DB-025 platform", ctx: platform, reason: store.PlatformScheduler},
		{name: "DB-025 a project narrows the platform scope", ctx: project, project: "project-a"},
		{name: "DB-025 platform after a project", ctx: back, reason: store.PlatformRelay},
		{name: "DB-025 an empty project is no scope", ctx: cleared},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			project, scoped := store.ScopedProject(tc.ctx)
			assert.Equal(t, tc.project, project)
			assert.Equal(t, tc.project != "", scoped)
			reason, spans := store.PlatformReasonFrom(tc.ctx)
			assert.Equal(t, tc.reason, reason)
			assert.Equal(t, tc.reason != (store.PlatformReason{}), spans)
		})
	}
}
