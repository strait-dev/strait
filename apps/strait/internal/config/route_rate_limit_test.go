package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// The route limit multiplier exists for a test backend. A deployment that sets it is refused at
// startup, so the product's limits cannot be loosened by configuration.
func TestRouteRateLimitMultiplierIsRefusedOutsideTestEnvironments(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		environment string
		multiplier  int
		wantErr     bool
	}{
		{name: "CFG-045 the default multiplier is accepted in production", environment: "production", multiplier: 1},
		{name: "CFG-045 a multiplier of one is accepted in staging", environment: "staging", multiplier: 1},
		{name: "CFG-045 a larger multiplier is refused in production", environment: "production", multiplier: 50, wantErr: true},
		{name: "CFG-045 a larger multiplier is refused in staging", environment: "staging", multiplier: 2, wantErr: true},
		{name: "CFG-045 a larger multiplier is refused when the environment is empty", environment: "", multiplier: 2, wantErr: true},
		{name: "CFG-045 a larger multiplier is accepted in development", environment: "development", multiplier: 50},
		{name: "CFG-045 a larger multiplier is accepted in dev", environment: "dev", multiplier: 50},
		{name: "CFG-045 a larger multiplier is accepted in test", environment: "Test", multiplier: 50},
		{name: "CFG-045 a negative multiplier is refused everywhere", environment: "development", multiplier: -1, wantErr: true},
		{name: "CFG-045 a multiplier past the cap is refused everywhere", environment: "development", multiplier: maxRouteRateLimitMultiplier + 1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := validConfig()
			cfg.DeploymentEnvironment = tt.environment
			cfg.RouteRateLimitMultiplier = tt.multiplier

			err := validateRouteRateLimitConfig(cfg)
			if !tt.wantErr {
				require.NoError(t, err)
				return
			}
			var configErr *domain.ConfigError
			require.ErrorAs(t, err, &configErr)
			assert.Equal(t, "ROUTE_RATE_LIMIT_MULTIPLIER", configErr.Field)
		})
	}

	t.Run("CFG-045 a production config that sets it does not load", func(t *testing.T) {
		t.Parallel()

		cfg := validConfig()
		cfg.DeploymentEnvironment = "production"
		cfg.RouteRateLimitMultiplier = 100
		require.Error(t, validateLoaded(cfg))
	})
}
