package api

import (
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/config"
)

// ALLOW_PRIVATE_ENDPOINTS opens private addresses to a rotation webhook, not
// every text the strict guard cannot read as an address.
func TestAPIKeyRotationWebhookURLAsksTheGuardOfItsDeployment(t *testing.T) {
	t.Parallel()

	t.Run("REST-230 a private address is allowed only by the switch", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, validateAPIKeyRotationWebhookURL("https://10.0.0.1/hook", true))
		require.Error(t, validateAPIKeyRotationWebhookURL("https://10.0.0.1/hook", false))
		require.Error(t, validateAPIKeyRotationWebhookURL("http://10.0.0.1/hook", true), "a rotation webhook is https")
	})

	t.Run("REST-230 an address in a non standard notation is refused either way", func(t *testing.T) {
		t.Parallel()
		require.Error(t, validateAPIKeyRotationWebhookURL("https://2130706433/hook", true))
		require.Error(t, validateAPIKeyRotationWebhookURL("https://0177.0.0.1/hook", true))
	})
}

// A log drain URL is judged by the configuration of the server that takes it,
// not by what the last server built in the process was told.
func TestLogDrainURLFollowsItsServersSwitch(t *testing.T) {
	// Not parallel: sets the package-level flag another NewServer would set.
	globalAllowPrivateEndpoints.Store(true)
	t.Cleanup(func() { globalAllowPrivateEndpoints.Store(false) })

	strict := &Server{config: &config.Config{}}
	open := &Server{config: &config.Config{AllowPrivateEndpoints: true}}

	t.Run("REST-229 a server without the switch refuses a private drain", func(t *testing.T) {
		require.Error(t, strict.validateLogDrainURL("http://10.0.0.1/ingest"))
	})
	t.Run("REST-229 a server with the switch takes it", func(t *testing.T) {
		globalAllowPrivateEndpoints.Store(false)
		require.NoError(t, open.validateLogDrainURL("http://10.0.0.1/ingest"))
	})
}
