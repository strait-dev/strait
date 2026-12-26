package config

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestWRK217_ParseMode(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"api", "engine", "gateway", "all"} {
		got, err := ParseMode(mode)
		require.NoError(t, err)
		assert.Equal(t, mode, got)
	}
	for _, tc := range []struct{ mode, says string }{
		{mode: "worker", says: `renamed to "engine"`},
		{mode: "", says: "must be api, engine, gateway, or all"},
		{mode: "API", says: "must be api, engine, gateway, or all"},
		{mode: "scheduler", says: `unknown mode "scheduler"`},
	} {
		_, err := ParseMode(tc.mode)
		configErr, ok := errors.AsType[*domain.ConfigError](err)
		require.True(t, ok, "mode %q: %v", tc.mode, err)
		assert.Equal(t, "MODE", configErr.Field)
		assert.Contains(t, err.Error(), tc.says)
	}
}

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestWRK217_LoadForMode(t *testing.T) {
	t.Run("the default is all", func(t *testing.T) {
		setRequiredEnv(t)
		cfg, err := LoadForMode("")
		require.NoError(t, err)
		assert.Equal(t, ModeAll, cfg.Mode)
		assert.Equal(t, "0.0.0.0:8081", OpsAddr(cfg))
	})
	t.Run("the flag wins over MODE, also over one that is refused", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("MODE", "worker")
		cfg, err := LoadForMode(ModeGateway)
		require.NoError(t, err)
		assert.Equal(t, ModeGateway, cfg.Mode)
	})
	t.Run("worker is refused from the environment and from the flag", func(t *testing.T) {
		setRequiredEnv(t)
		_, err := LoadForMode("worker")
		require.ErrorContains(t, err, `renamed to "engine"`)
		t.Setenv("MODE", "worker")
		_, err = LoadForMode("")
		require.ErrorContains(t, err, `renamed to "engine"`)
	})

	for _, tc := range []struct {
		name, mode string
		env        map[string]string
		refused    string
	}{
		{name: "an engine needs a usable ops port", mode: ModeEngine, env: map[string]string{"OPS_PORT": "0"}, refused: "OPS_PORT"},
		{name: "an ops port past the last one", mode: ModeGateway, env: map[string]string{"OPS_PORT": "65536"}, refused: "OPS_PORT"},
		{name: "an api process opens no ops listener", mode: ModeAPI, env: map[string]string{"OPS_PORT": "0"}},
		{name: "a gateway cannot share the gRPC port", mode: ModeGateway, env: map[string]string{"OPS_PORT": "50051"}, refused: "GRPC_PORT"},
		{name: "an engine listens on no gRPC port", mode: ModeEngine, env: map[string]string{"OPS_PORT": "50051"}},
		{name: "a gateway without gRPC serves nothing", mode: ModeGateway, env: map[string]string{"GRPC_ENABLED": "false"}, refused: "GRPC_ENABLED"},
		{name: "an engine without gRPC", mode: ModeEngine, env: map[string]string{"GRPC_ENABLED": "false"}},
		{
			name: "an engine cannot share the profiling port", mode: ModeEngine, refused: "STRAIT_PROFILING_MANAGEMENT_PORT",
			env: map[string]string{
				"OPS_PORT": "18080", "STRAIT_PROFILING_ENABLED": "true", "STRAIT_PROFILING_MANAGEMENT_ENABLED": "true",
				"STRAIT_PROFILING_SECRET": "0123456789abcdef",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setRequiredEnv(t)
			for name, value := range tc.env {
				t.Setenv(name, value)
			}
			_, err := LoadForMode(tc.mode)
			if tc.refused == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.refused)
		})
	}
}

// A container's health check runs in the environment of its server and has to
// ask the listener that server opened.
func TestWRK218_LocalReadinessURL(t *testing.T) {
	for _, tc := range []struct {
		name, override, want string
		env                  map[string]string
	}{
		{name: "nothing set", want: "http://localhost:8080/health/ready"},
		{name: "api on another port", env: map[string]string{"MODE": "api", "PORT": "9090"}, want: "http://localhost:9090/health/ready"},
		{name: "engine", env: map[string]string{"MODE": "engine"}, want: "http://localhost:8081/readyz"},
		{name: "gateway on another port", env: map[string]string{"MODE": "gateway", "OPS_PORT": "9091"}, want: "http://localhost:9091/readyz"},
		{name: "a server started with the flag", override: "engine", env: map[string]string{"MODE": "all"}, want: "http://localhost:8081/readyz"},
		{name: "bound to one address", env: map[string]string{"MODE": "engine", "OPS_BIND_ADDR": "10.0.0.5"}, want: "http://10.0.0.5:8081/readyz"},
		{name: "bound to every IPv6 address", env: map[string]string{"MODE": "engine", "OPS_BIND_ADDR": "::"}, want: "http://localhost:8081/readyz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range []string{"MODE", "PORT", "OPS_PORT", "OPS_BIND_ADDR"} {
				t.Setenv(name, tc.env[name])
			}
			got, err := LocalReadinessURL(tc.override)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
	t.Run("a refused mode", func(t *testing.T) {
		t.Setenv("MODE", "worker")
		_, err := LocalReadinessURL("")
		require.ErrorContains(t, err, `renamed to "engine"`)
	})
}
