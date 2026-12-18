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

// pathPools is the pool that serves each path of a plan.
func pathPools(plan store.PoolPlan) map[string]store.PoolClass {
	return map[string]store.PoolClass{
		"api": plan.API, "trigger": plan.Trigger, "dispatch": plan.Dispatch, "timer": plan.Timer,
		"background": plan.Background, "analytics": plan.Analytics, "locks": plan.Locks,
	}
}

func TestPlanPools(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, mode string
		total      int32
		sizes      map[store.PoolClass]int32
		// elsewhere names the paths the background pool serves, or that have none.
		elsewhere map[string]store.PoolClass
	}{
		{
			name: "DB-092 every path of a process has a pool", mode: config.ModeAll, total: 50,
			sizes: map[store.PoolClass]int32{
				store.PoolTrigger: 11, store.PoolAPI: 12, store.PoolDispatch: 10, store.PoolTimer: 5,
				store.PoolBackground: 3, store.PoolAnalytics: 3, store.PoolLocks: 6,
			},
		},
		{
			name: "DB-095 a mixed node with 70 connections gives requests about half of them", mode: config.ModeAll, total: 70,
			sizes: map[store.PoolClass]int32{
				store.PoolTrigger: 16, store.PoolAPI: 17, store.PoolDispatch: 14, store.PoolTimer: 7,
				store.PoolBackground: 4, store.PoolAnalytics: 4, store.PoolLocks: 8,
			},
		},
		{
			name: "DB-092 an api node runs no timers, no scheduler and no runs", mode: config.ModeAPI, total: 50,
			sizes: map[store.PoolClass]int32{
				store.PoolTrigger: 20, store.PoolAPI: 19, store.PoolBackground: 7, store.PoolAnalytics: 4,
			},
			elsewhere: map[string]store.PoolClass{"dispatch": store.PoolBackground, "timer": store.PoolBackground, "locks": ""},
		},
		{
			name: "DB-092 an engine node gives the request shares to the paths it runs", mode: config.ModeEngine, total: 50,
			sizes: map[store.PoolClass]int32{
				store.PoolDispatch: 27, store.PoolTimer: 9, store.PoolBackground: 8, store.PoolLocks: 6,
			},
			elsewhere: map[string]store.PoolClass{
				"api": store.PoolBackground, "trigger": store.PoolBackground, "analytics": store.PoolBackground,
			},
		},
		{
			name: "DB-092 a gateway only holds worker streams", mode: config.ModeGateway, total: 50,
			sizes: map[store.PoolClass]int32{store.PoolDispatch: 35, store.PoolBackground: 15},
			elsewhere: map[string]store.PoolClass{
				"api": store.PoolBackground, "trigger": store.PoolBackground, "analytics": store.PoolBackground,
				"timer": store.PoolBackground, "locks": "",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan := store.PlanPools(splitConfig(tc.mode, tc.total))
			assert.Equal(t, tc.sizes, poolSizes(plan))
			for path, pool := range pathPools(plan) {
				want, elsewhere := tc.elsewhere[path]
				if !elsewhere {
					want = store.PoolClass(path)
				}
				assert.Equal(t, want, pool, path)
			}
		})
	}

	t.Run("DB-092 in every mode no pool is empty and the sizes add up to DB_MAX_CONNS", func(t *testing.T) {
		t.Parallel()
		for _, mode := range config.Modes() {
			for total := int32(config.DBMinConnsForPoolSplit); total <= 200; total++ {
				var sum int32
				for _, spec := range store.PlanPools(splitConfig(mode, total)).Pools {
					assert.Positive(t, spec.MaxConns, "%s of %d in %s", spec.Class, total, mode)
					sum += spec.MaxConns
				}
				assert.Equal(t, total, sum, mode)
			}
		}
	})

	t.Run("DB-095 an api node gives most of its connections to requests", func(t *testing.T) {
		t.Parallel()
		for _, total := range []int32{config.DBMinConnsForPoolSplit, 30, 50, 100} {
			plan := store.PlanPools(splitConfig(config.ModeAPI, total))
			assert.GreaterOrEqual(t, (plan.Size(store.PoolAPI)+plan.Size(store.PoolTrigger))*100, total*70, "requests of %d", total)
		}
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

	t.Run("DB-093 too few connections to split are shared by every path", func(t *testing.T) {
		t.Parallel()
		for _, mode := range config.Modes() {
			for path, pool := range pathPools(store.PlanPools(splitConfig(mode, config.DBMinConnsForPoolSplit-1))) {
				if path != "locks" {
					assert.Equal(t, store.PoolShared, pool, "%s in %s", path, mode)
				}
			}
		}
	})

	// Passes that start together would otherwise hold every connection of the shared pool,
	// each waiting for a second one, and nothing in the process would move again.
	t.Run("DB-093 the lock sessions of a scheduler stay out of the shared pool", func(t *testing.T) {
		t.Parallel()
		const leastApart = 6
		for _, mode := range config.Modes() {
			scheduler := mode == config.ModeEngine || mode == config.ModeAll
			for total := int32(1); total < config.DBMinConnsForPoolSplit; total++ {
				plan := store.PlanPools(splitConfig(mode, total))
				shared, locks := plan.Size(store.PoolShared), plan.Size(store.PoolLocks)
				assert.Equal(t, total, shared+locks, "%d in %s", total, mode)
				for _, spec := range plan.Pools {
					assert.LessOrEqual(t, spec.MinConns, spec.MaxConns, "%s of %d in %s", spec.Class, total, mode)
				}
				if !scheduler || total < leastApart {
					assert.Empty(t, plan.Locks, "%d in %s", total, mode)
					continue
				}
				assert.Equal(t, store.PoolLocks, plan.Locks, "%d in %s", total, mode)
				assert.Greater(t, locks, config.DBResidentLockSessions, "%d in %s", total, mode)
				assert.GreaterOrEqual(t, shared, locks, "%d in %s", total, mode)
			}
		}
	})

	t.Run("DB-094 a configured size replaces that pool's share", func(t *testing.T) {
		t.Parallel()
		cfg := splitConfig(config.ModeAll, 50)
		cfg.DBAPIMaxConns = 40
		cfg.DBTriggerMaxConns = 20
		cfg.DBTimerMaxConns = 9
		cfg.DBDispatchMaxConns = 30
		cfg.DBBackgroundMaxConns = 2
		cfg.DBAnalyticsMaxConns = 3
		cfg.DBLockMaxConns = 12
		assert.Equal(t, map[store.PoolClass]int32{
			store.PoolAPI: 40, store.PoolTrigger: 20, store.PoolDispatch: 30, store.PoolTimer: 9,
			store.PoolBackground: 2, store.PoolAnalytics: 3, store.PoolLocks: 12,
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
