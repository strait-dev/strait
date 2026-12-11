package httputil

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A stateless translator turns ::ffff:0:a.b.c.d into a.b.c.d, so the
// IPv4-translated form reaches what the embedded address reaches.
//
//nolint:paralleltest,tparallel // changes the package variable lookupHost
func TestEVT283_IPv4TranslatedFormNeverReachesTheEmbeddedAddress(t *testing.T) {
	const metadata = "::ffff:0:a9fe:a9fe"

	for name, guard := range map[string]Guard{
		"strict":             Strict(),
		"a list of the form": Allowing(mustAllowlist(t, "::ffff:0:0:0/96")),
		"a listed name":      Allowing(mustAllowlist(t, "collector.corp.example")),
	} {
		t.Run("EVT-283 "+name+" refuses the metadata address at validation and at dial", func(t *testing.T) {
			setLookup(t, func(string) ([]string, error) { return []string{metadata}, nil })
			require.Error(t, guard.Validate(context.Background(), "http://["+metadata+"]/"))
			require.Error(t, guard.Validate(context.Background(), "http://collector.corp.example/"))

			rec := &dialRecorder{}
			for _, address := range []string{"[" + metadata + "]:80", "collector.corp.example:80"} {
				_, err := safeDialContext(guard.allow, rec.dial)(context.Background(), "tcp", address)
				require.Error(t, err)
			}
			assert.Empty(t, rec.addrs())
		})
	}
}
