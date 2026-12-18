package config

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDBPoolSizeValidation(t *testing.T) {
	t.Parallel()

	setters := map[string]func(*Config, int32){
		"DB_API_MAX_CONNS":        func(c *Config, n int32) { c.DBAPIMaxConns = n },
		"DB_TRIGGER_MAX_CONNS":    func(c *Config, n int32) { c.DBTriggerMaxConns = n },
		"DB_TIMER_MAX_CONNS":      func(c *Config, n int32) { c.DBTimerMaxConns = n },
		"DB_DISPATCH_MAX_CONNS":   func(c *Config, n int32) { c.DBDispatchMaxConns = n },
		"DB_BACKGROUND_MAX_CONNS": func(c *Config, n int32) { c.DBBackgroundMaxConns = n },
		"DB_ANALYTICS_MAX_CONNS":  func(c *Config, n int32) { c.DBAnalyticsMaxConns = n },
		"DB_LOCK_MAX_CONNS":       func(c *Config, n int32) { c.DBLockMaxConns = n },
	}
	for name, set := range setters {
		t.Run("DB-094 "+name+" is refused when negative", func(t *testing.T) {
			t.Parallel()
			cfg := validConfig()
			set(cfg, -1)
			assert.ErrorContains(t, cfg.Validate(), name)
		})
		t.Run("DB-093 "+name+" is refused when DB_MAX_CONNS is too small to split", func(t *testing.T) {
			t.Parallel()
			cfg := validConfig()
			cfg.DBMaxConns, cfg.DBMinConns = DBMinConnsForPoolSplit-1, 0
			set(cfg, 2)
			assert.ErrorContains(t, cfg.Validate(), name)
		})
		t.Run("DB-094 "+name+" is accepted", func(t *testing.T) {
			t.Parallel()
			cfg := validConfig()
			set(cfg, 2)
			require.NoError(t, cfg.Validate())
		})
	}
}

// The schedule leader and the queue ticker keep a lock session each for as long as they lead.
func TestLockSessionsForTheOtherLoops(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		mode         string
		total, locks int32
		refused      string
	}{
		{name: "two lock sessions leave none to the reaper", mode: ModeAll, total: 50, locks: 2, refused: "DB_LOCK_MAX_CONNS must be 0 or >= 3"},
		{name: "three are enough", mode: ModeEngine, total: 50, locks: 3},
		{name: "two connections in all are too few for an engine", mode: ModeEngine, total: 2, refused: "DB_MAX_CONNS must be >= 6"},
		{name: "with five the locks share the connections of the work", mode: ModeAll, total: 5, refused: "DB_MAX_CONNS must be >= 6"},
		{name: "six connections in all are enough", mode: ModeAll, total: 6},
		{name: "a gateway runs no singleton", mode: ModeGateway, total: 50, locks: 1},
		{name: "an api runs no singleton", mode: ModeAPI, total: 2},
	} {
		t.Run("DB-165 "+tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := validConfig()
			cfg.Mode, cfg.DBMaxConns, cfg.DBMinConns, cfg.DBLockMaxConns = tc.mode, tc.total, 0, tc.locks
			err := errors.Join(capacityErrors(cfg)...)
			if tc.refused == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.refused)
		})
	}
}

func TestDBPoolSizeEnv(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("DB_API_MAX_CONNS", "11")
	t.Setenv("DB_DISPATCH_MAX_CONNS", "12")
	t.Setenv("DB_BACKGROUND_MAX_CONNS", "13")
	t.Setenv("DB_ANALYTICS_MAX_CONNS", "14")
	t.Setenv("DB_LOCK_MAX_CONNS", "15")
	t.Setenv("DB_TRIGGER_MAX_CONNS", "16")
	t.Setenv("DB_TIMER_MAX_CONNS", "17")

	cfg, err := LoadForMode("")
	require.NoError(t, err, "DB-094 every pool size is read from the environment")
	assert.Equal(t, []int32{11, 12, 13, 14, 15, 16, 17}, []int32{
		cfg.DBAPIMaxConns, cfg.DBDispatchMaxConns, cfg.DBBackgroundMaxConns,
		cfg.DBAnalyticsMaxConns, cfg.DBLockMaxConns, cfg.DBTriggerMaxConns, cfg.DBTimerMaxConns,
	})
}
