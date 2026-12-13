package store_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/store"
)

func splitConfig(mode string, maxConns int32) *config.Config {
	return &config.Config{
		DatabaseURL: "postgres://localhost:5432/strait",
		Mode:        mode,
		DBMaxConns:  maxConns,
		DBMinConns:  maxConns / 5,
	}
}

func poolSizes(plan store.PoolPlan) map[store.PoolClass]int32 {
	sizes := map[store.PoolClass]int32{}
	for _, spec := range plan.Pools {
		sizes[spec.Class] = spec.MaxConns
	}
	return sizes
}

func TestPlanPools(t *testing.T) {
	t.Parallel()

	t.Run("DB-092 every path of a process has a pool and the sizes add up to DB_MAX_CONNS", func(t *testing.T) {
		t.Parallel()
		plan := store.PlanPools(splitConfig(config.ModeAll, 50))
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolAPI: 23, store.PoolDispatch: 11, store.PoolBackground: 6,
			store.PoolAnalytics: 4, store.PoolLocks: 6,
		}, poolSizes(plan))
		assert.Equal(t, store.PoolAPI, plan.API)
		assert.Equal(t, store.PoolDispatch, plan.Dispatch)
		assert.Equal(t, store.PoolBackground, plan.Background)
		assert.Equal(t, store.PoolAnalytics, plan.Analytics)
		assert.Equal(t, store.PoolLocks, plan.Locks)
	})

	t.Run("DB-092 an api node runs no scheduler and opens no lock sessions", func(t *testing.T) {
		t.Parallel()
		plan := store.PlanPools(splitConfig(config.ModeAPI, 50))
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolAPI: 35, store.PoolBackground: 10, store.PoolAnalytics: 5,
		}, poolSizes(plan))
		assert.Equal(t, store.PoolBackground, plan.Dispatch, "it executes nothing")
		assert.Empty(t, plan.Locks)
	})

	t.Run("WRK-217 a gateway node opens the pools of its streams and no lock sessions", func(t *testing.T) {
		t.Parallel()
		plan := store.PlanPools(splitConfig(config.ModeGateway, 50))
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolDispatch: 35, store.PoolBackground: 15,
		}, poolSizes(plan))
		assert.Equal(t, store.PoolBackground, plan.API)
		assert.Equal(t, store.PoolBackground, plan.Analytics)
		assert.Empty(t, plan.Locks)
	})

	t.Run("DB-095 an api node gives most of its connections to requests", func(t *testing.T) {
		t.Parallel()
		for _, total := range []int32{config.DBMinConnsForPoolSplit, 30, 50, 100} {
			sizes := poolSizes(store.PlanPools(splitConfig(config.ModeAPI, total)))
			assert.GreaterOrEqual(t, sizes[store.PoolAPI]*100, total*70, "api pool of %d", total)
			for _, class := range []store.PoolClass{store.PoolBackground, store.PoolAnalytics} {
				assert.Positive(t, sizes[class], "%s of %d", class, total)
			}
		}
	})

	t.Run("DB-095 a mixed node with 70 connections gives the API pool about half of them", func(t *testing.T) {
		t.Parallel()
		sizes := poolSizes(store.PlanPools(splitConfig(config.ModeAll, 70)))
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolAPI: 32, store.PoolDispatch: 15, store.PoolBackground: 9,
			store.PoolAnalytics: 6, store.PoolLocks: 8,
		}, sizes)
	})

	t.Run("DB-092 an engine node gives the API shares to the paths it runs", func(t *testing.T) {
		t.Parallel()
		plan := store.PlanPools(splitConfig(config.ModeEngine, 50))
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolDispatch: 27, store.PoolBackground: 17, store.PoolLocks: 6,
		}, poolSizes(plan))
		assert.Equal(t, store.PoolBackground, plan.API)
		assert.Equal(t, store.PoolBackground, plan.Analytics)
	})

	t.Run("DB-092 minimum connections follow the shares", func(t *testing.T) {
		t.Parallel()
		var total int32
		for _, spec := range store.PlanPools(splitConfig(config.ModeAll, 50)).Pools {
			assert.LessOrEqual(t, spec.MinConns, spec.MaxConns, spec.Class)
			if spec.Class == store.PoolLocks {
				assert.Zero(t, spec.MinConns, "lock sessions open only while a pass runs")
			}
			total += spec.MinConns
		}
		assert.LessOrEqual(t, total, int32(10), "never more than DB_MIN_CONNS")
		assert.Positive(t, total)
	})

	t.Run("DB-092 the smallest split total leaves every path a connection", func(t *testing.T) {
		t.Parallel()
		plan := store.PlanPools(splitConfig(config.ModeAll, config.DBMinConnsForPoolSplit))
		var total int32
		for _, spec := range plan.Pools {
			assert.Positive(t, spec.MaxConns, spec.Class)
			total += spec.MaxConns
		}
		assert.Equal(t, int32(config.DBMinConnsForPoolSplit), total)
	})

	t.Run("DB-093 too few connections to split are shared by every path", func(t *testing.T) {
		t.Parallel()
		plan := store.PlanPools(splitConfig(config.ModeAll, config.DBMinConnsForPoolSplit-1))
		require.Len(t, plan.Pools, 1)
		assert.Equal(t, store.PoolSpec{
			Class: store.PoolShared, MaxConns: config.DBMinConnsForPoolSplit - 1, MinConns: 3,
		}, plan.Pools[0])
		for _, class := range []store.PoolClass{plan.API, plan.Dispatch, plan.Background, plan.Analytics} {
			assert.Equal(t, store.PoolShared, class)
		}
		assert.Empty(t, plan.Locks)
	})

	t.Run("DB-094 a configured size replaces that pool's share", func(t *testing.T) {
		t.Parallel()
		cfg := splitConfig(config.ModeAll, 50)
		cfg.DBAPIMaxConns = 40
		cfg.DBDispatchMaxConns = 30
		cfg.DBBackgroundMaxConns = 2
		cfg.DBAnalyticsMaxConns = 3
		cfg.DBLockMaxConns = 12
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolAPI: 40, store.PoolDispatch: 30, store.PoolBackground: 2,
			store.PoolAnalytics: 3, store.PoolLocks: 12,
		}, poolSizes(store.PlanPools(cfg)))
		for _, spec := range store.PlanPools(cfg).Pools {
			assert.LessOrEqual(t, spec.MinConns, spec.MaxConns, spec.Class)
		}
	})
}

func TestNewClassPoolConfig(t *testing.T) {
	t.Parallel()

	t.Run("DB-092 a class pool carries its size, its name and the pool timeouts", func(t *testing.T) {
		t.Parallel()
		cfg := splitConfig(config.ModeAll, 50)
		cfg.DBStatementTimeout = 30e9
		got, err := store.NewClassPoolConfig(cfg, store.PoolSpec{Class: store.PoolDispatch, MaxConns: 7, MinConns: 2})
		require.NoError(t, err)
		assert.Equal(t, int32(7), got.MaxConns)
		assert.Equal(t, int32(2), got.MinConns)
		assert.Equal(t, "strait-dispatch", got.ConnConfig.RuntimeParams["application_name"])
		assert.Equal(t, "30000", got.ConnConfig.RuntimeParams["statement_timeout"])
		assert.Equal(t, int32(50), cfg.DBMaxConns, "the process config is not changed")
	})

	t.Run("DB-092 an application name in the URL is kept", func(t *testing.T) {
		t.Parallel()
		cfg := splitConfig(config.ModeAll, 50)
		cfg.DatabaseURL += "?application_name=mine"
		got, err := store.NewClassPoolConfig(cfg, store.PoolSpec{Class: store.PoolAPI, MaxConns: 3})
		require.NoError(t, err)
		assert.Equal(t, "mine", got.ConnConfig.RuntimeParams["application_name"])
	})
	t.Run("DB-102 only the dispatch pool plans without table scans and keeps every plan, and not behind a pooler", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			class     store.PoolClass
			pgBouncer bool
			want      string
		}{
			{class: store.PoolDispatch, want: "off"},
			{class: store.PoolDispatch, pgBouncer: true},
			{class: store.PoolAPI},
			{class: store.PoolBackground},
			{class: store.PoolShared},
		} {
			cfg := splitConfig(config.ModeAll, 50)
			cfg.DBPgBouncerMode = tc.pgBouncer
			got, err := store.NewClassPoolConfig(cfg, store.PoolSpec{Class: tc.class, MaxConns: 3})
			require.NoError(t, err)
			for _, name := range []string{"enable_seqscan", "enable_hashjoin", "enable_mergejoin"} {
				assert.Equal(t, tc.want, got.ConnConfig.RuntimeParams[name], "%s on %s, pooler %t", name, tc.class, tc.pgBouncer)
			}
			wantPlans := ""
			if tc.want != "" {
				wantPlans = "force_generic_plan"
			}
			assert.Equal(t, wantPlans, got.ConnConfig.RuntimeParams["plan_cache_mode"], "%s, pooler %t", tc.class, tc.pgBouncer)
		}
	})
}
