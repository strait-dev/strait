package testutil

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Ports that are picked before any server binds them must all differ. 2,000 picks from 12,000 ports
// repeat one almost surely when earlier picks are forgotten.
func TestFreePort_GivesAPortOutOnce(t *testing.T) {
	t.Parallel()
	seen := make(map[int]bool)
	for range 2000 {
		port := FreePort(t)
		require.False(t, seen[port], "port %d was given out twice", port)
		seen[port] = true
	}
}
