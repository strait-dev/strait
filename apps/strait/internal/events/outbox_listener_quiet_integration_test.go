//go:build integration

package events_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// The relay waits a few times a second while idle. A wait shorter than the ping interval must not
// send anything, because each round trip is a transaction the database counts, and a wait that
// outlasts the interval must still ping so a dead session is found.
func TestOutboxListenerQuietWaitSendsNothingBeforePingInterval(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	live := store.LockSessionLiveness{PingInterval: time.Second, PingTimeout: time.Second, Lease: 10 * time.Second}
	listener, err := store.DialOutboxListenerWith(ctx, eventsDB.ConnStr, live)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close(context.Background()) })
	leads, err := listener.TryLead(ctx)
	require.NoError(t, err)
	require.True(t, leads)
	require.NoError(t, listener.Listen(ctx))

	lastStatement := func() time.Time {
		var at time.Time
		require.NoError(t, eventsDB.Pool.QueryRow(ctx,
			`SELECT max(state_change) FROM pg_stat_activity WHERE application_name = 'strait-outbox-relay'`).Scan(&at))
		return at
	}
	settled := lastStatement()

	require.NoError(t, listener.Wait(ctx, 300*time.Millisecond))
	assert.Equal(t, settled, lastStatement(), "a wait shorter than the ping interval sent a statement")

	require.NoError(t, listener.Wait(ctx, 1500*time.Millisecond))
	assert.True(t, lastStatement().After(settled), "a wait past the ping interval sent no ping")
}
