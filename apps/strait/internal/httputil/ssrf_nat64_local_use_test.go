package httputil

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//nolint:paralleltest // changes the package variable lookupHost
func TestEVT278_LocalUseNAT64EmbeddingsCannotReachLoopbackOrUnlistableTargets(t *testing.T) {
	named := mustAllowlist(t, "collector.internal")
	targets := []string{"127.0.0.1", "0.0.0.0", "224.0.0.1"}
	embeddings := []struct {
		name    string
		subnet  []byte
		offsets [4]int
	}{
		{name: "RFC 6052 /48", offsets: nat64LocalUseOffsets[0]},
		{name: "RFC 6052 /56", subnet: []byte{0xab}, offsets: nat64LocalUseOffsets[1]},
		{name: "RFC 6052 /64", subnet: []byte{0xab, 0xcd}, offsets: nat64LocalUseOffsets[2]},
	}

	for _, target := range targets {
		v4 := net.ParseIP(target).To4()
		require.NotNil(t, v4)
		for _, embedding := range embeddings {
			answer := rfc6052(v4, embedding.subnet, embedding.offsets)
			t.Run(target+" "+embedding.name, func(t *testing.T) {
				setLookup(t, func(string) ([]string, error) { return []string{answer}, nil })
				require.Error(t, Allowing(named).Validate(context.Background(), "http://collector.internal/push"), answer)

				rec := &dialRecorder{}
				_, err := safeDialContext(named, rec.dial)(context.Background(), "tcp", "collector.internal:3100")
				require.Error(t, err, answer)
				assert.Empty(t, rec.addrs(), answer)
			})
		}
	}
}
