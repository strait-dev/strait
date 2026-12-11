package httputil

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A deployment that allows private endpoints registers a service before its name
// exists. The strict guard still refuses what it cannot resolve.
//
//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestEVT281_UnresolvedNameIsAcceptedOnlyWithPrivateEndpointsAllowed(t *testing.T) {
	setLookup(t, func(string) ([]string, error) { return nil, errors.New("no such host") })
	const url = "https://not-yet.corp.example/hook"

	t.Run("EVT-281 with the switch the name is accepted", func(t *testing.T) {
		require.NoError(t, AllowPrivate(true).Validate(context.Background(), url))
		require.NoError(t, AllowPrivate(true).ValidateHTTPS(context.Background(), url))
	})
	t.Run("EVT-281 without the switch it is refused", func(t *testing.T) {
		require.Error(t, Strict().Validate(context.Background(), url))
		require.Error(t, Allowing(mustAllowlist(t, "10.0.0.0/8")).Validate(context.Background(), url))
	})
	t.Run("EVT-281 a non standard IPv4 form is refused with the switch too", func(t *testing.T) {
		for _, host := range []string{"2130706433", "0177.0.0.1", "127.1", "0x7f.0.0.1", "0x7f000001"} {
			assert.ErrorContains(t, AllowPrivate(true).Validate(context.Background(), "http://"+host+"/x"), "non-standard IP notation", host)
		}
	})
}
