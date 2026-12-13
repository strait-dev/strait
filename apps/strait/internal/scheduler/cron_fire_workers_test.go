package scheduler

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/store"
)

// TestCronFireWorkersLeaveHalfTheBackgroundPoolToOtherLoops pins the cap on
// CRON_FIRE_WORKERS: every worker holds one background pool connection while it
// fires, so the workers may take at most half of that pool, whatever the
// operator configured, and the other background loops keep the rest.
func TestCronFireWorkersLeaveHalfTheBackgroundPoolToOtherLoops(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		cfg        config.Config
		configured int
		want       int
	}{
		{name: "a roomier pool keeps a request of four", cfg: config.Config{Mode: config.ModeAll, DBMaxConns: 100}, configured: 4, want: 4},
		{name: "a request of four on the default pool is clamped", cfg: config.Config{Mode: config.ModeAll, DBMaxConns: 50}, configured: 4, want: 3},
		{name: "a large request is clamped", cfg: config.Config{Mode: config.ModeAll, DBMaxConns: 50}, configured: 32, want: 3},
		{name: "an engine node has a larger background pool", cfg: config.Config{Mode: config.ModeEngine, DBMaxConns: 50}, configured: 32, want: 8},
		{name: "an explicit background pool is the size the cap follows", cfg: config.Config{Mode: config.ModeAll, DBMaxConns: 50, DBBackgroundMaxConns: 20}, configured: 32, want: 10},
		{name: "a one connection background pool still fires", cfg: config.Config{Mode: config.ModeAll, DBMaxConns: 50, DBBackgroundMaxConns: 1}, configured: 4, want: 1},
		{name: "one shared pool leaves three quarters to everything else", cfg: config.Config{Mode: config.ModeAll, DBMaxConns: 10}, configured: 4, want: 2},
		{name: "a tiny shared pool still fires one at a time", cfg: config.Config{Mode: config.ModeAll, DBMaxConns: 2}, configured: 4, want: 1},
		{name: "zero workers stays zero", cfg: config.Config{Mode: config.ModeAll, DBMaxConns: 50}, configured: 0, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := tt.cfg
			got, limit := clampCronFireWorkers(&cfg, tt.configured)
			assert.Equal(t, tt.want, got)
			assert.LessOrEqual(t, got, max(limit, 1), "the workers never pass the limit")
		})
	}
}

// TestCronFireWorkersDefaultFitsTheDefaultPool keeps the shipped CRON_FIRE_WORKERS valid for the
// shipped DB_MAX_CONNS: a start with no settings never lowers it and logs no warning.
func TestCronFireWorkersDefaultFitsTheDefaultPool(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://localhost/test?sslmode=require")
	t.Setenv("REDIS_URL", "redis://localhost:6379")
	t.Setenv("ENCRYPTION_KEY", "0123456789abcdef0123456789abcdef")
	t.Setenv("STRAIT_ENV", "development")
	t.Setenv("INTERNAL_SECRET", "test-secret-value")
	t.Setenv("JWT_SIGNING_KEY", "aaaa-test-jwt-signing-key-00000000")
	// The modes that run the scheduler.
	for _, mode := range []string{config.ModeAll, config.ModeEngine} {
		t.Setenv("MODE", mode)
		cfg, err := config.Load()
		require.NoError(t, err)

		workers, limit := clampCronFireWorkers(cfg, cfg.CronFireWorkers)
		assert.Equal(t, cfg.CronFireWorkers, workers, "mode %s: the default is lowered to %d", mode, limit)
	}
}

// TestCronFireWorkersCapMatchesThePoolPlan guards the cap against drifting from
// the pools the process opens: the limit is half of what PlanPools gives the
// background class.
func TestCronFireWorkersCapMatchesThePoolPlan(t *testing.T) {
	t.Parallel()
	for _, conns := range []int32{16, 30, 50, 70, 100, 200} {
		cfg := &config.Config{Mode: config.ModeAll, DBMaxConns: conns}
		plan := store.PlanPools(cfg)
		var background int32
		for _, spec := range plan.Pools {
			if spec.Class == plan.Background {
				background = spec.MaxConns
			}
		}
		require.Positive(t, background)
		_, limit := clampCronFireWorkers(cfg, 32)
		assert.Equal(t, int(max(background/2, 1)), limit, "DB_MAX_CONNS=%d", conns)
	}
}
