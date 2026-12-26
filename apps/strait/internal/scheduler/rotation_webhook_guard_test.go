package scheduler

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
)

// ALLOW_PRIVATE_ENDPOINTS opens private addresses to a rotation webhook, not
// every text the strict guard cannot read as an address.
func TestRotationWebhookURLAsksTheGuardOfItsDeployment(t *testing.T) {
	t.Parallel()
	open := &Reaper{allowPrivateEndpoints: true, logger: slog.Default()}
	strict := &Reaper{logger: slog.Default()}

	t.Run("REST-230 a private address is allowed only by the switch", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, open.outboundGuard().ValidateHTTPS(context.Background(), "https://10.0.0.1/hook"))
		require.Error(t, strict.outboundGuard().ValidateHTTPS(context.Background(), "https://10.0.0.1/hook"))
		require.Error(t, open.outboundGuard().ValidateHTTPS(context.Background(), "http://10.0.0.1/hook"), "a rotation webhook is https")
	})

	t.Run("REST-263 a send to a non standard notation is refused either way", func(t *testing.T) {
		t.Parallel()
		for _, r := range []*Reaper{open, strict} {
			for _, host := range []string{"2130706433", "0177.0.0.1", "127.1", "0x7f.0.0.1"} {
				err := r.notifyRotationWebhookRequest(context.Background(), apiKeyRotationWebhook{URL: "https://" + host + "/hook"})
				require.ErrorContains(t, err, "non-standard IP notation", host)
			}
		}
	})
}
