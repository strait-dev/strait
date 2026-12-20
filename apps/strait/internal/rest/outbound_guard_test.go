package rest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/config"
)

// ALLOW_PRIVATE_ENDPOINTS opens private addresses to a rotation webhook, not
// every text the strict guard cannot read as an address.
func TestAPIKeyRotationWebhookURLAsksTheGuardOfItsDeployment(t *testing.T) {
	t.Parallel()
	open := (&Server{config: &config.Config{AllowPrivateEndpoints: true}}).outboundGuard()
	strict := (&Server{config: &config.Config{}}).outboundGuard()

	t.Run("REST-230 a private address is allowed only by the switch", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, open.ValidateHTTPS(context.Background(), "https://10.0.0.1/hook"))
		require.Error(t, strict.ValidateHTTPS(context.Background(), "https://10.0.0.1/hook"))
		require.Error(t, open.ValidateHTTPS(context.Background(), "http://10.0.0.1/hook"), "a rotation webhook is https")
	})

	t.Run("REST-230 an address in a non standard notation is refused either way", func(t *testing.T) {
		t.Parallel()
		require.Error(t, open.ValidateHTTPS(context.Background(), "https://2130706433/hook"))
		require.Error(t, open.ValidateHTTPS(context.Background(), "https://0177.0.0.1/hook"))
	})
}

// A log drain URL is judged by the configuration of the server that takes it,
// not by what another server built in the process was told.
func TestLogDrainURLFollowsItsServersSwitch(t *testing.T) {
	t.Parallel()
	strict := &Server{config: &config.Config{}}
	open := &Server{config: &config.Config{AllowPrivateEndpoints: true}}

	t.Run("REST-229 a server without the switch refuses a private drain", func(t *testing.T) {
		t.Parallel()
		require.Error(t, strict.validateLogDrainURL(t.Context(), "http://10.0.0.1/ingest"))
	})
	t.Run("REST-229 a server with the switch takes it", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, open.validateLogDrainURL(t.Context(), "http://10.0.0.1/ingest"))
	})
}
