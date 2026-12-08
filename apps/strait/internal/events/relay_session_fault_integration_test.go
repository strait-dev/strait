//go:build integration

package events_test

import (
	"context"
	"net"
	"net/url"
	"testing"
	"time"

	"strait/internal/store"
	"strait/internal/testutil/netfault"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fastRelayLiveness keeps the proportions of the real settings in a fraction of
// the time: the relay stops within 500ms and the server frees its lock between
// 1.8s and 2s after the network dies.
var fastRelayLiveness = store.LockSessionLiveness{
	PingInterval: 200 * time.Millisecond,
	PingTimeout:  300 * time.Millisecond,
	Lease:        2 * time.Second,
}

// The relay's leader lock lives in its own session, not in a RunWithAdvisoryLock
// section, so it follows the same liveness through its own pings: a relay whose
// session goes silent stops leading, and another takes the lock when the server
// ends the dead session.
func TestTRIG034_OutboxRelayOnASilentSessionStopsAndIsReplaced(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	dsn, err := url.Parse(eventsDB.ConnStr)
	require.NoError(t, err)
	proxy, err := netfault.New(dsn.Host)
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	proxied := *dsn
	proxied.Host = proxy.Addr()
	_, _, err = net.SplitHostPort(proxied.Host)
	require.NoError(t, err)

	leader, err := store.DialOutboxListenerWith(ctx, proxied.String(), fastRelayLiveness)
	require.NoError(t, err)
	t.Cleanup(proxy.Refuse)
	t.Cleanup(func() { _ = leader.Close(context.Background()) })
	standby, err := store.DialOutboxListenerWith(ctx, eventsDB.ConnStr, fastRelayLiveness)
	require.NoError(t, err)
	t.Cleanup(func() { _ = standby.Close(context.Background()) })

	leads, err := leader.TryLead(ctx)
	require.NoError(t, err)
	require.True(t, leads)
	require.NoError(t, leader.Listen(ctx))
	leads, err = standby.TryLead(ctx)
	require.NoError(t, err)
	require.False(t, leads, "the lock is held while the relay's session is healthy")

	waited := make(chan error, 1)
	go func() { waited <- leader.Wait(ctx, 20*time.Second) }()
	time.Sleep(300 * time.Millisecond)
	cutAt := time.Now()
	proxy.Blackhole()

	select {
	case err := <-waited:
		require.Error(t, err, "the relay learns its session is dead")
		assert.Less(t, time.Since(cutAt), fastRelayLiveness.LeaderNoticesWithin()+time.Second)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the relay kept leading on a session nothing answers")
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		leads, err = standby.TryLead(ctx)
		require.NoError(t, err)
		if leads {
			break
		}
		require.True(t, time.Now().Before(deadline), "the standby never took the lock")
		time.Sleep(100 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, time.Since(cutAt), fastRelayLiveness.ServerFreesNoEarlierThan()-200*time.Millisecond,
		"the server frees the lock only when the lease runs out")
	assert.Less(t, time.Since(cutAt), fastRelayLiveness.Lease+2*time.Second)
}
