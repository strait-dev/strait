package api

import (
	"testing"

	"strait/internal/httputil"

	"github.com/stretchr/testify/require"
)

// parseTestAllowlist builds the list a server is handed at startup from the entries of
// LOG_DRAIN_ALLOWED_PRIVATE_HOSTS. No entries is no list.
func parseTestAllowlist(t *testing.T, entries []string) *httputil.PrivateAllowlist {
	t.Helper()
	allow, err := httputil.ParsePrivateAllowlist(entries)
	require.NoError(t, err)
	return allow
}
