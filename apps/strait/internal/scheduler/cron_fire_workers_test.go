package scheduler

import (
	"testing"

	"strait/internal/config"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCronFireWorkersLeaveHalfTheBackgroundPoolToOtherLoops pins the cap on
// CRON_FIRE_WORKERS: every worker holds one background pool connection while it
// fires, so the workers may take at most half of that pool, whatever the
// operator configured, and the other background loops keep the rest.
func TestCronFireWorkersLeaveHalfTheBackgroundPoolToOtherLoops(t *testing.T) {
	tests := []struct {
		name       string
		cfg        config.Config
		configured int
		want       int
	}{
		{name: "default pool keeps the default when it fits", cfg: config.Config{Mode: "all", DBMaxConns: 100}, configured: 4, want: 4},
		{name: "default pool size clamps the default", cfg: config.Config{Mode: "all", DBMaxConns: 50}, configured: 4, want: 3},
		{name: "a large request is clamped", cfg: config.Config{Mode: "all", DBMaxConns: 50}, configured: 32, want: 3},
		{name: "a worker node has a larger background pool", cfg: config.Config{Mode: "worker", DBMaxConns: 50}, configured: 32, want: 8},
		{name: "an explicit background pool is the size the cap follows", cfg: config.Config{Mode: "all", DBMaxConns: 50, DBBackgroundMaxConns: 20}, configured: 32, want: 10},
		{name: "a one connection background pool still fires", cfg: config.Config{Mode: "all", DBMaxConns: 50, DBBackgroundMaxConns: 1}, configured: 4, want: 1},
		{name: "one shared pool leaves three quarters to everything else", cfg: config.Config{Mode: "all", DBMaxConns: 10}, configured: 4, want: 2},
		{name: "a tiny shared pool still fires one at a time", cfg: config.Config{Mode: "all", DBMaxConns: 2}, configured: 4, want: 1},
		{name: "zero workers stays zero", cfg: config.Config{Mode: "all", DBMaxConns: 50}, configured: 0, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := tt.cfg
			got, limit := clampCronFireWorkers(&cfg, tt.configured)
			assert.Equal(t, tt.want, got)
			assert.LessOrEqual(t, got, max(limit, 1), "the workers never pass the limit")
		})
	}
}

// TestCronFireWorkersCapMatchesThePoolPlan guards the cap against drifting from
// the pools the process opens: the limit is half of what PlanPools gives the
// background class.
func TestCronFireWorkersCapMatchesThePoolPlan(t *testing.T) {
	for _, conns := range []int32{16, 30, 50, 70, 100, 200} {
		cfg := &config.Config{Mode: "all", DBMaxConns: conns}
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
