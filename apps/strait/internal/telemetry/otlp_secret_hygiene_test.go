package telemetry

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An OTLP endpoint can carry credentials in its userinfo or query. Neither the
// startup logs nor the errors for an unusable endpoint may repeat them.
//
//nolint:paralleltest,tparallel // replaces the process default logger
func TestEVT248_OTLPEndpointCredentialsStayOutOfLogsAndErrors(t *testing.T) {
	// Not parallel: the test swaps the default logger.
	const (
		password = "otlp-password-6d1f3c"
		token    = "otlp-token-b40e92"
	)

	var logBuf bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(previous) })

	malformed := "http://collector:" + password + "@host:notaport/v1?token=" + token
	valid := "http://collector:" + password + "@127.0.0.1:4318?token=" + token

	t.Run("EVT-248 a malformed trace endpoint is rejected without echoing its credentials", func(t *testing.T) {
		_, err := Init(context.Background(), "svc", malformed, "test")
		require.Error(t, err)
		assert.NotContains(t, err.Error(), password)
		assert.NotContains(t, err.Error(), token)
	})

	t.Run("EVT-248 a malformed log endpoint is rejected without echoing its credentials", func(t *testing.T) {
		_, _, err := InitLogBridge(context.Background(), "svc", malformed, "test")
		require.Error(t, err)
		assert.NotContains(t, err.Error(), password)
		assert.NotContains(t, err.Error(), token)
	})

	t.Run("EVT-248 a working endpoint is logged without its credentials", func(t *testing.T) {
		shutdown, err := Init(context.Background(), "svc", valid, "test")
		require.NoError(t, err)
		t.Cleanup(func() { _ = shutdown(context.Background()) })
		_, stop, err := InitLogBridge(context.Background(), "svc", valid, "test")
		require.NoError(t, err)
		t.Cleanup(func() { _ = stop(context.Background()) })

		assert.Contains(t, logBuf.String(), "otel tracing enabled")
		assert.NotContains(t, logBuf.String(), password)
		assert.NotContains(t, logBuf.String(), token)
	})
}
