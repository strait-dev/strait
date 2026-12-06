package config

import (
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateUsageConfig(t *testing.T) {
	t.Parallel()

	t.Run("CFG-033 defaults and a project override load", func(t *testing.T) {
		t.Parallel()
		cfg := &Config{
			UsageEnforcement: "enforce",
			UsageLimits:      `{"default":{"concurrency":10,"run_retention_days":30,"runs_per_month":50000},"projects":{"p1":{"concurrency":50}}}`,
		}
		require.NoError(t, validateUsageConfig(cfg))
		limits, err := cfg.UsageLimitsConfig()
		require.NoError(t, err)
		v, _ := limits.Lookup("p1", "concurrency")
		assert.EqualValues(t, 50, v, "a project row overrides the default")
		v, _ = limits.Lookup("p2", "concurrency")
		assert.EqualValues(t, 10, v)
	})

	t.Run("CFG-033 empty config means no limits", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, validateUsageConfig(&Config{}))
	})

	t.Run("CFG-033 negative, zero, and non-numeric values fail start naming the key", func(t *testing.T) {
		t.Parallel()
		for name, raw := range map[string]string{
			"negative": `{"default":{"concurrency":-3}}`,
			"zero":     `{"default":{"concurrency":0}}`,
			"text":     `{"projects":{"p1":{"runs_per_day":"lots"}}}`,
			"unknown":  `{"default":{"bandwidth":5}}`,
		} {
			err := validateUsageConfig(&Config{UsageLimits: raw})
			require.Error(t, err, name)
			var cfgErr *domain.ConfigError
			require.ErrorAs(t, err, &cfgErr, name)
			assert.Equal(t, "USAGE_LIMITS", cfgErr.Field, name)
			assert.NotEmpty(t, cfgErr.Message, name)
		}
	})

	t.Run("CFG-033 zero is spelled unlimited", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, validateUsageConfig(&Config{UsageLimits: `{"projects":{"p1":{"concurrency":"unlimited"}}}`}))
	})

	t.Run("CFG-033 an unknown enforcement mode fails start", func(t *testing.T) {
		t.Parallel()
		err := validateUsageConfig(&Config{UsageEnforcement: "strict"})
		var cfgErr *domain.ConfigError
		require.ErrorAs(t, err, &cfgErr)
		assert.Equal(t, "USAGE_ENFORCEMENT", cfgErr.Field)
		for _, mode := range []string{"", "enforce", "warn", "disabled"} {
			require.NoError(t, validateUsageConfig(&Config{UsageEnforcement: mode}), mode)
		}
	})
}
