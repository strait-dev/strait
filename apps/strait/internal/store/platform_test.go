package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/store"
)

// Only the dispatch, timer and background pools connect with the platform scope. It
// reaches the server as a startup parameter, or from the role of
// DATABASE_PLATFORM_URL, and never as a statement a pooler could leave on a
// shared connection.
func TestNewClassPoolConfigPlatformScope(t *testing.T) {
	t.Parallel()

	const (
		pooled = "postgres://strait_app:p@pooler:6432/strait"
		direct = "postgres://strait_app:p@postgres:5432/strait"
		role   = "postgres://strait_platform:p@pooler:6432/strait"
	)
	for _, tc := range []struct {
		name          string
		class         store.PoolClass
		direct, named string
		host, user    string
		asks          bool
	}{
		{name: "DB-025 dispatch asks for the scope as it connects", class: store.PoolDispatch, host: "pooler", user: "strait_app", asks: true},
		{name: "DB-025 background prefers the direct URL", class: store.PoolBackground, direct: direct, host: "postgres", user: "strait_app", asks: true},
		{name: "DB-025 timer asks for the scope as it connects", class: store.PoolTimer, host: "pooler", user: "strait_app", asks: true},
		{name: "DB-025 trigger never asks", class: store.PoolTrigger, direct: direct, named: role, host: "pooler", user: "strait_app"},
		{name: "DB-025 a platform URL leaves the scope to its role", class: store.PoolBackground, direct: direct, named: role, host: "pooler", user: "strait_platform"},
		{name: "DB-025 api never asks", class: store.PoolAPI, direct: direct, named: role, host: "pooler", user: "strait_app"},
		{name: "DB-025 analytics never asks", class: store.PoolAnalytics, direct: direct, named: role, host: "pooler", user: "strait_app"},
		{name: "DB-025 lock sessions never ask", class: store.PoolLocks, direct: direct, named: role, host: "pooler", user: "strait_app"},
		{name: "DB-025 a shared pool never asks", class: store.PoolShared, direct: direct, named: role, host: "pooler", user: "strait_app"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := store.NewClassPoolConfig(
				&config.Config{DatabaseURL: pooled, DatabaseDirectURL: tc.direct, DatabasePlatformURL: tc.named},
				store.PoolSpec{Class: tc.class, MaxConns: 4},
			)
			require.NoError(t, err)
			assert.Equal(t, tc.host, got.ConnConfig.Host)
			assert.Equal(t, tc.user, got.ConnConfig.User)
			if tc.asks {
				assert.Equal(t, "on", got.ConnConfig.RuntimeParams["app.platform_scope"])
				return
			}
			assert.NotContains(t, got.ConnConfig.RuntimeParams, "app.platform_scope")
		})
	}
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
