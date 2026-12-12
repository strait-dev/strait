package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

// The list lets log drains reach private destinations. It is read once at startup, and a bad
// entry stops the start with the setting named, like a bad CORS origin, so no consumer has to
// choose what to do with a list it cannot read.
func TestParseLogDrainAllowlist(t *testing.T) {
	t.Parallel()

	t.Run("CFG-046 no entries is no list", func(t *testing.T) {
		t.Parallel()

		for _, entries := range [][]string{nil, {}, {"", "  "}} {
			allow, err := parseLogDrainAllowlist(&config.Config{LogDrainAllowedPrivateHosts: entries})
			require.NoError(t, err)
			assert.Nil(t, allow)
		}
	})

	t.Run("CFG-046 hosts, addresses, and ranges parse into one list", func(t *testing.T) {
		t.Parallel()

		allow, err := parseLogDrainAllowlist(&config.Config{
			LogDrainAllowedPrivateHosts: []string{"10.20.0.0/16", "loki.internal", "192.168.1.9", "fd12::/64"},
		})
		require.NoError(t, err)
		require.NotNil(t, allow)
		assert.False(t, allow.IsEmpty())
	})

	t.Run("CFG-046 an entry that is no host name, address, or range refuses startup and names the field", func(t *testing.T) {
		t.Parallel()

		for _, entry := range []string{"10.0.0.0/33", "*", "*.internal", "http://loki.internal", "loki.internal:3100", "loki internal", "2130706433"} {
			allow, err := parseLogDrainAllowlist(&config.Config{LogDrainAllowedPrivateHosts: []string{"10.0.0.0/8", entry}})
			assert.Nil(t, allow, entry)
			var configErr *domain.ConfigError
			require.ErrorAs(t, err, &configErr, entry)
			assert.Equal(t, "LOG_DRAIN_ALLOWED_PRIVATE_HOSTS", configErr.Field, entry)
			assert.Contains(t, configErr.Message, entry, "the message names the entry")
		}
	})
}
