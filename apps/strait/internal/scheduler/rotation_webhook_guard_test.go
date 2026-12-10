package scheduler

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// ALLOW_PRIVATE_ENDPOINTS opens private addresses to a rotation webhook, not
// every text the strict guard cannot read as an address.
func TestRotationWebhookURLAsksTheGuardOfItsDeployment(t *testing.T) {
	t.Parallel()

	t.Run("REST-230 a private address is allowed only by the switch", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, validateRotationWebhookURL("https://10.0.0.1/hook", true))
		require.Error(t, validateRotationWebhookURL("https://10.0.0.1/hook", false))
		require.Error(t, validateRotationWebhookURL("http://10.0.0.1/hook", true), "a rotation webhook is https")
	})

	t.Run("REST-230 an address in a non standard notation is refused either way", func(t *testing.T) {
		t.Parallel()
		require.Error(t, validateRotationWebhookURL("https://2130706433/hook", true))
		require.Error(t, validateRotationWebhookURL("https://0177.0.0.1/hook", true))
	})
}
