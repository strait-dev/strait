package store_test

import (
	"testing"

	"strait/internal/config"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
		plan := store.PlanPools(splitConfig("all", 50))
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolAPI: 18, store.PoolDispatch: 14, store.PoolBackground: 8,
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
		plan := store.PlanPools(splitConfig("api", 50))
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolAPI: 20, store.PoolDispatch: 15, store.PoolBackground: 10, store.PoolAnalytics: 5,
		}, poolSizes(plan))
		assert.Empty(t, plan.Locks)
	})

	t.Run("DB-092 a worker node gives the API shares to the paths it runs", func(t *testing.T) {
		t.Parallel()
		plan := store.PlanPools(splitConfig("worker", 50))
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolDispatch: 27, store.PoolBackground: 17, store.PoolLocks: 6,
		}, poolSizes(plan))
		assert.Equal(t, store.PoolBackground, plan.API)
		assert.Equal(t, store.PoolBackground, plan.Analytics)
	})

	t.Run("DB-092 minimum connections follow the shares", func(t *testing.T) {
		t.Parallel()
		var total int32
		for _, spec := range store.PlanPools(splitConfig("all", 50)).Pools {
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
		plan := store.PlanPools(splitConfig("all", config.DBMinConnsForPoolSplit))
		var total int32
		for _, spec := range plan.Pools {
			assert.Positive(t, spec.MaxConns, spec.Class)
			total += spec.MaxConns
		}
		assert.Equal(t, int32(config.DBMinConnsForPoolSplit), total)
	})

	t.Run("DB-093 too few connections to split are shared by every path", func(t *testing.T) {
		t.Parallel()
		plan := store.PlanPools(splitConfig("all", config.DBMinConnsForPoolSplit-1))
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
		cfg := splitConfig("all", 50)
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
		cfg := splitConfig("all", 50)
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
		cfg := splitConfig("all", 50)
		cfg.DatabaseURL += "?application_name=mine"
		got, err := store.NewClassPoolConfig(cfg, store.PoolSpec{Class: store.PoolAPI, MaxConns: 3})
		require.NoError(t, err)
		assert.Equal(t, "mine", got.ConnConfig.RuntimeParams["application_name"])
	})
}
