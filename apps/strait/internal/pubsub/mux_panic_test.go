package pubsub

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEVT270_ASubscriptionThatPanicsIsMadeAgain(t *testing.T) {
	t.Parallel()
	server := miniredis.RunT(t)
	var dials atomic.Int64
	client := redis.NewClient(&redis.Options{
		Addr: server.Addr(),
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if dials.Add(1) == 1 {
				panic("dialer is broken")
			}
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
	})
	m := newMux(client, redisOptions{healthInterval: testHealthInterval})
	t.Cleanup(func() { _ = client.Close() })

	conn := m.newPatternConn("data", dataPatterns, nil)

	select {
	case <-conn.readyCh():
	case <-time.After(5 * time.Second):
		t.Fatal("no subscription after the one that panicked")
	}
	conn.stop()
	conn.stop()
	require.Error(t, conn.loops.Context().Err())
	assert.GreaterOrEqual(t, dials.Load(), int64(2))
}
