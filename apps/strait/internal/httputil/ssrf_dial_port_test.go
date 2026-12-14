package httputil

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A listed name skips the port list when it is registered with a private answer.
// The answer can change before the dial, so the dial holds a public destination
// to the port list itself.
//
//nolint:paralleltest // changes the package variable lookupHost
func TestEVT282_DialHoldsAPublicAnswerToThePortList(t *testing.T) {
	const public, private = "93.184.216.34", "10.20.4.5"
	const host = "collector.corp.example"
	guard := Allowing(mustAllowlist(t, host))

	register := func(t *testing.T, port string) {
		t.Helper()
		setLookup(t, func(string) ([]string, error) { return []string{private}, nil })
		viaList, err := guard.ValidateViaList(context.Background(), "http://"+host+":"+port+"/push")
		require.NoError(t, err)
		require.True(t, viaList, "registered through the list, so no port rule applied")
	}
	dial := func(t *testing.T, answer, address string) []string {
		t.Helper()
		setLookup(t, func(string) ([]string, error) { return []string{answer}, nil })
		rec := &dialRecorder{}
		_, err := safeDialContext(guard.allow, rec.dial)(context.Background(), "tcp", address)
		require.Error(t, err)
		return rec.addrs()
	}

	t.Run("EVT-282 a name that rebinds to a public address cannot reach an unlisted port", func(t *testing.T) {
		register(t, "6379")
		assert.Empty(t, dial(t, public, host+":6379"))
	})
	t.Run("EVT-282 a listed port of a public answer is dialed", func(t *testing.T) {
		register(t, "443")
		assert.Equal(t, []string{public + ":443"}, dial(t, public, host+":443"))
	})
	t.Run("EVT-282 a private answer keeps its own port", func(t *testing.T) {
		register(t, "3100")
		assert.Equal(t, []string{private + ":3100"}, dial(t, private, host+":3100"))
	})
	t.Run("EVT-282 a public literal under a list keeps the port list at dial", func(t *testing.T) {
		assert.Empty(t, dial(t, public, public+":6379"))
	})
}

//nolint:paralleltest // changes the package variable lookupHost
func TestEVT282_StrictDialAndHTTPSValidationEnforceThePublicPortList(t *testing.T) {
	const public = "93.184.216.34"
	setLookup(t, func(string) ([]string, error) { return []string{public}, nil })

	t.Run("EVT-282 a strict guard refuses an unlisted public port at dial", func(t *testing.T) {
		for _, address := range []string{public + ":6379", "public.example:6379"} {
			rec := &dialRecorder{}
			_, err := safeDialContext(nil, rec.dial)(context.Background(), "tcp", address)
			require.Error(t, err, address)
			assert.Empty(t, rec.addrs(), address)
		}
	})

	t.Run("EVT-282 a strict guard dials an allowed public port", func(t *testing.T) {
		rec := &dialRecorder{}
		_, err := safeDialContext(nil, rec.dial)(context.Background(), "tcp", public+":8443")
		require.Error(t, err)
		assert.Equal(t, []string{public + ":8443"}, rec.addrs())
	})

	t.Run("EVT-282 ValidateHTTPS refuses an unlisted public port", func(t *testing.T) {
		require.Error(t, Strict().ValidateHTTPS(context.Background(), "https://"+public+":6379/hook"))
		require.NoError(t, Strict().ValidateHTTPS(context.Background(), "https://"+public+":8443/hook"))
	})
}
