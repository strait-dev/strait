package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//nolint:paralleltest // t.Setenv cannot run in a parallel test
func TestCFG030ClickHouseSettings(t *testing.T) {
	t.Run("CFG-030 unset is accepted: ClickHouse is optional", func(t *testing.T) {
		setRequiredEnv(t)
		cfg, err := LoadForMode("")
		require.NoError(t, err)
		assert.Empty(t, cfg.ClickHouseURL)
		assert.False(t, cfg.ClickHouseEnabled)
	})
	for _, u := range []string{"clickhouse://ch:9000", "tcp://ch:9000", "http://ch:8123", "https://ch:8443"} {
		t.Run("CFG-030 accepts "+u, func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("CLICKHOUSE_URL", u)
			t.Setenv("CLICKHOUSE_ENABLED", "true")
			_, err := LoadForMode("")
			require.NoError(t, err)
		})
	}
	t.Run("CFG-030 enabled without a URL is rejected", func(t *testing.T) {
		setRequiredEnv(t)
		t.Setenv("CLICKHOUSE_ENABLED", "true")
		_, err := LoadForMode("")
		require.Error(t, err)
		assert.Equal(t, "CLICKHOUSE_URL", loadErrorField(t, err))
	})
	bad := map[string]string{
		"unknown scheme": "ftp://u:chpw-secret@ch:9000",
		"no host":        "clickhouse://",
		"not a URL":      "chpw-secret ch 9000",
		"no scheme":      "u:chpw-secret@ch:9000",
	}
	for name, u := range bad {
		t.Run("CFG-030 rejects "+name+" even while disabled, without echoing credentials", func(t *testing.T) {
			setRequiredEnv(t)
			t.Setenv("CLICKHOUSE_URL", u)
			_, err := LoadForMode("")
			require.Error(t, err)
			assert.Equal(t, "CLICKHOUSE_URL", loadErrorField(t, err))
			assert.NotContains(t, err.Error(), "chpw-secret")
		})
	}
}
