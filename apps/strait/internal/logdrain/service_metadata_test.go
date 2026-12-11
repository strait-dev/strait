package logdrain

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/httputil"
)

//nolint:paralleltest,tparallel // swaps process state through httputil.SetLookupHostForTest
func TestSEC092_LogDrainNeverReachesMetadata(t *testing.T) {
	// Each of these was open to a list before it joined the metadata set.
	answers := map[string]string{
		"oracle.corp.test":   "192.0.0.192",
		"akamai.corp.test":   "fd00:a9fe:a9fe::1",
		"scaleway.corp.test": "fd00:42::42",
	}
	t.Cleanup(httputil.SetLookupHostForTest(func(host string) ([]string, error) { return []string{answers[host]}, nil }))
	list := listAllowed(t, "192.0.0.0/24", "fd00::/8", "oracle.corp.test", "akamai.corp.test", "scaleway.corp.test")

	for host := range answers {
		t.Run("SEC-092 a listed drain that resolves to metadata is refused at send: "+host, func(t *testing.T) {
			err := sendOne(NewService(httputil.Allowing(list)), "http://"+host+":1/drain")
			assert.ErrorContains(t, err, "drain endpoint rejected")
		})
	}
}
