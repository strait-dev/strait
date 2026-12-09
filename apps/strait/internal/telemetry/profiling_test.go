package telemetry

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPyroscopeConfig_AuthToken(t *testing.T) {
	t.Run("a token is sent as a bearer Authorization header", func(t *testing.T) {
		cfg := pyroscopeConfig(ProfilingConfig{
			Endpoint:    "https://pyroscope.example.com",
			AuthToken:   "s3cret",
			ServiceName: "strait",
			Environment: "prd",
		})

		assert.Equal(t, "Bearer s3cret", cfg.HTTPHeaders["Authorization"])
		assert.Empty(t, cfg.AuthToken, "the deprecated field is not used")
		assert.Equal(t, "https://pyroscope.example.com", cfg.ServerAddress)
		assert.Equal(t, "strait", cfg.ApplicationName)
		assert.Equal(t, map[string]string{"environment": "prd"}, cfg.Tags)
	})

	t.Run("no token sends no Authorization header", func(t *testing.T) {
		cfg := pyroscopeConfig(ProfilingConfig{Endpoint: "http://localhost:4040", ServiceName: "strait"})

		assert.NotContains(t, cfg.HTTPHeaders, "Authorization")
	})
}

func TestInitProfiling_EmptyEndpoint(t *testing.T) {
	shutdown, err := InitProfiling(ProfilingConfig{})
	require.NoError(t,
		err)
	require.NotNil(t, shutdown)

	// Calling shutdown should not panic.
	shutdown()
}

func TestInitProfiling_ShutdownNoPanic(t *testing.T) {
	shutdown, err := InitProfiling(ProfilingConfig{})
	require.NoError(t,
		err)

	// Calling shutdown multiple times should not panic.
	shutdown()
	shutdown()
	shutdown()
}

func TestInitProfiling_ConfigFields(t *testing.T) {
	// Verify that all config fields are accepted without error when endpoint
	// is empty (no actual connection is made).
	shutdown, err := InitProfiling(ProfilingConfig{
		Endpoint:    "",
		AuthToken:   "test-token",
		ServiceName: "test-service",
		Environment: "test",
	})
	require.NoError(t,
		err)

	shutdown()
}

func TestInitProfiling_NonEmptyEndpoint_SetsProfileRates(t *testing.T) {
	runtime.SetMutexProfileFraction(0)
	runtime.SetBlockProfileRate(0)

	shutdown, err := InitProfiling(ProfilingConfig{
		Endpoint:    "http://localhost:4040",
		ServiceName: "test-service",
		Environment: "test",
	})
	require.NoError(t,
		err)

	defer shutdown()

	prevMutex := runtime.SetMutexProfileFraction(0)
	assert.Equal(t, 100,
		prevMutex,
	)

	runtime.SetMutexProfileFraction(100)
}

func TestInitProfiling_NonEmptyEndpoint_ReturnsStopFunc(t *testing.T) {
	shutdown, err := InitProfiling(ProfilingConfig{
		Endpoint:    "http://localhost:4040",
		ServiceName: "test-service",
		Environment: "test",
	})
	require.NoError(t,
		err)
	require.NotNil(t, shutdown)

	shutdown()
}
