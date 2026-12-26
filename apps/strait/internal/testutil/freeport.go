package testutil

import (
	"math/rand/v2"
	"net"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// handedOutPorts holds every port FreePort gave out, so two servers of one test binary that have not
// bound their ports yet never get the same one.
var handedOutPorts sync.Map

// FreePort returns an unused loopback port below the range the system hands to outgoing connections
// and containers, so nothing takes it before the server under test does. It gives a port out once.
func FreePort(t *testing.T) int {
	t.Helper()
	for range 100 {
		port := 20000 + rand.IntN(12000)
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err == nil {
			require.NoError(t, l.Close())
			if _, taken := handedOutPorts.LoadOrStore(port, struct{}{}); taken {
				continue
			}
			return port
		}
	}
	require.FailNow(t, "no free port")
	return 0
}
