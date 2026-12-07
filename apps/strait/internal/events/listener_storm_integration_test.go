//go:build integration

package events_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A wake must end while commits keep notifying: the relay starts its pass only
// after Wait returns. Not parallel, so the notifications wake no other test.
func TestOutboxListenerWaitReturnsUnderSteadyNotifications(t *testing.T) {
	const (
		notifiers = 4
		window    = 3 * time.Second
		// A wake drains for about a millisecond, so even a slow machine
		// completes far more than this many in the window.
		wantWakes = 300
	)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	listener, err := store.DialOutboxListener(ctx, eventsDB.ConnStr)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close(context.Background())) })
	require.NoError(t, listener.Listen(ctx))

	stormCtx, stopStorm := context.WithCancel(ctx)
	var storm conc.WaitGroup
	defer storm.Wait()
	defer stopStorm()
	for range notifiers {
		conn, err := pgx.Connect(ctx, eventsDB.ConnStr)
		require.NoError(t, err)
		storm.Go(func() {
			defer func() { _ = conn.Close(context.Background()) }()
			for stormCtx.Err() == nil {
				// Each commit sends its own notification.
				_, err := conn.Exec(stormCtx, `DO $$ BEGIN
					FOR i IN 1..2000 LOOP
						PERFORM pg_notify('strait_outbox', '');
						COMMIT;
					END LOOP;
				END $$`)
				if err != nil {
					return
				}
			}
		})
	}

	t.Run("EVT-022 a steady stream of notifications does not hold the relay in its wait", func(t *testing.T) {
		wakes := 0
		for started := time.Now(); time.Since(started) < window; wakes++ {
			require.NoError(t, listener.Wait(ctx, time.Second))
		}
		assert.Greater(t, wakes, wantWakes)
	})
}
