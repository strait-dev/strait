package httputil

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ValidateWritten judges a URL without a lookup, for a sender whose dial judges
// the answers. A failed or slow name server must not change which URL it picks.
//
//nolint:paralleltest // changes the package variable lookupHost
func TestSEC098_ValidateWrittenResolvesNothing(t *testing.T) {
	restore := SetLookupHostForTest(func(host string) ([]string, error) {
		assert.Failf(t, "resolved a name", "%s", host)
		return nil, nil
	})
	defer restore()

	for _, allowed := range []string{"https://override.example.com/jobs", "http://93.184.216.34/override"} {
		require.NoError(t, Strict().ValidateWritten(allowed), allowed)
	}
	for _, refused := range []string{
		"ftp://example.com", "http://", "http://localhost:8080", "http://127.0.0.1", "http://10.1.2.3",
		"http://[::1]", "http://2130706433", "http://metadata.google.internal", "http://169.254.169.254",
	} {
		require.Error(t, Strict().ValidateWritten(refused), refused)
	}
	for _, allowed := range []string{"http://localhost:8080", "http://127.0.0.1", "http://[::1]", "http://10.1.2.3"} {
		require.NoError(t, AllowPrivate(true).ValidateWritten(allowed), allowed)
	}
	for _, refused := range []string{"http://metadata.google.internal", "http://169.254.169.254", "http://2130706433"} {
		require.Error(t, AllowPrivate(true).ValidateWritten(refused), refused)
	}
}

// The written port check matches the API write path for public destinations
// while a deployment that allows private endpoints keeps its own ports.
//
//nolint:paralleltest // changes the package variable lookupHost
func TestValidateWrittenWithPortList(t *testing.T) {
	restore := SetLookupHostForTest(func(host string) ([]string, error) {
		assert.Failf(t, "resolved a name", "%s", host)
		return nil, nil
	})
	defer restore()

	require.NoError(t, Strict().ValidateWrittenWithPortList("https://example.com/jobs"))
	require.NoError(t, Strict().ValidateWrittenWithPortList("https://example.com:8443/jobs"))
	require.Error(t, Strict().ValidateWrittenWithPortList("https://example.com:22/jobs"))
	require.NoError(t, AllowPrivate(true).ValidateWrittenWithPortList("http://localhost:22/jobs"))
}

func TestGuardWithRequireTLSRefusesPlaintextDestinations(t *testing.T) {
	t.Parallel()
	require.NoError(t, Strict().WithRequireTLS(true).ValidateWritten("https://example.com/jobs"))
	require.Error(t, Strict().WithRequireTLS(true).ValidateWritten("http://93.184.216.34/jobs"))
	require.NoError(t, Strict().ValidateWritten("http://93.184.216.34/jobs"))
	require.True(t, URLIsHTTPS("https://example.com/hook"))
	require.False(t, URLIsHTTPS("http://example.com/hook"))
	require.False(t, URLIsHTTPS("https:///missing-host"))
}
