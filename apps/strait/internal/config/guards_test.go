package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCFG027ProfilingNeedsASecret(t *testing.T) {
	t.Run("CFG-027 profiling on without a secret is rejected", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("STRAIT_PROFILING_ENABLED", "true")
		_, err := Load()
		require.Error(t, err)
		assert.Equal(t, "STRAIT_PROFILING_SECRET", loadErrorField(t, err))
	})
	t.Run("CFG-027 profiling on with a 15 character secret is rejected", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("STRAIT_PROFILING_ENABLED", "true")
		t.Setenv("STRAIT_PROFILING_SECRET", strings.Repeat("s", 15))
		_, err := Load()
		require.Error(t, err)
		assert.Equal(t, "STRAIT_PROFILING_SECRET", loadErrorField(t, err))
	})
	t.Run("CFG-027 profiling on with a 16 character secret starts", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("STRAIT_PROFILING_ENABLED", "true")
		t.Setenv("STRAIT_PROFILING_SECRET", strings.Repeat("s", 16))
		cfg, err := Load()
		require.NoError(t, err)
		assert.True(t, cfg.ProfilingEnabled)
	})
	t.Run("CFG-027 profiling off needs no secret", func(t *testing.T) {
		setRequiredEnv(t)
		cfg, err := Load()
		require.NoError(t, err)
		assert.False(t, cfg.ProfilingEnabled)
		assert.Empty(t, cfg.ProfilingSecret)
	})
	t.Run("CFG-027 the error does not echo a short secret", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("STRAIT_PROFILING_ENABLED", "true")
		t.Setenv("STRAIT_PROFILING_SECRET", "short-pw-value")
		_, err := Load()
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "short-pw-value")
	})
}
