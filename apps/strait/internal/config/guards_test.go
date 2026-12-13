package config

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestCFG027ProfilingNeedsASecret(t *testing.T) {
	t.Run("CFG-027 profiling on without a secret is rejected", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("STRAIT_PROFILING_ENABLED", "true")
		_, err := LoadForMode("")
		require.Error(t, err)
		assert.Equal(t, "STRAIT_PROFILING_SECRET", loadErrorField(t, err))
	})
	t.Run("CFG-027 profiling on with a 15 character secret is rejected", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("STRAIT_PROFILING_ENABLED", "true")
		t.Setenv("STRAIT_PROFILING_SECRET", strings.Repeat("s", 15))
		_, err := LoadForMode("")
		require.Error(t, err)
		assert.Equal(t, "STRAIT_PROFILING_SECRET", loadErrorField(t, err))
	})
	t.Run("CFG-027 profiling on with a 16 character secret starts", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("STRAIT_PROFILING_ENABLED", "true")
		t.Setenv("STRAIT_PROFILING_SECRET", strings.Repeat("s", 16))
		cfg, err := LoadForMode("")
		require.NoError(t, err)
		assert.True(t, cfg.ProfilingEnabled)
	})
	t.Run("CFG-027 profiling off needs no secret", func(t *testing.T) {
		setRequiredEnv(t)
		cfg, err := LoadForMode("")
		require.NoError(t, err)
		assert.False(t, cfg.ProfilingEnabled)
		assert.Empty(t, cfg.ProfilingSecret)
	})
	t.Run("CFG-027 the error does not echo a short secret", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("STRAIT_PROFILING_ENABLED", "true")
		t.Setenv("STRAIT_PROFILING_SECRET", "short-pw-value")
		_, err := LoadForMode("")
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "short-pw-value")
	})
}

// CFG-024: the stage comes from STRAIT_ENV alone. SENTRY_ENVIRONMENT defaults to
// development, so reading the stage from a label would relax every deployment.
func TestCFG024ObservabilityLabelsDoNotRelaxTheStage(t *testing.T) {
	guards := []struct{ name, variable, value string }{
		{"database without TLS", "DATABASE_URL", "postgres://db.internal/test?sslmode=disable"},
		{"raised route rate limit", "ROUTE_RATE_LIMIT_MULTIPLIER", "2"},
	}
	labels := []struct{ variable, value string }{
		{"SENTRY_ENVIRONMENT", "development"},
		{"SENTRY_ENVIRONMENT", "dev"},
		{"SENTRY_ENVIRONMENT", "test"},
		{"OTEL_RESOURCE_ATTRIBUTES", "deployment.environment.name=development"},
	}
	for _, label := range labels {
		for _, guard := range guards {
			t.Run("CFG-024 "+label.variable+"="+label.value+" keeps the guard on "+guard.name, func(t *testing.T) {
				setRequiredEnv(t)
				require.NoError(t, os.Unsetenv("STRAIT_ENV"))
				t.Setenv(label.variable, label.value)

				cfg, err := LoadForMode("")
				require.NoError(t, err, "control: the baseline starts at the production stage")
				require.Equal(t, "production", cfg.DeploymentEnvironment)

				t.Setenv(guard.variable, guard.value)
				_, err = LoadForMode("")
				require.Error(t, err)
				assert.Equal(t, guard.variable, loadErrorField(t, err))
			})
		}
	}
}
