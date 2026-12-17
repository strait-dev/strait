//go:build integration

package workflows

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// WFL-003: a key is kept for 24 hours after its run was made. Just inside the window a repeat answers with the
// first run, just outside it a new run is created.
func TestWFL003_AKeyIsKeptForTwentyFourHours(t *testing.T) {
	t.Parallel()
	w := newRegisterWorld(t)
	w.register(t, registration("v1"))

	first, _ := w.trigger(t, &TriggerRequest{Slug: "order", IdempotencyKey: "order-42"})
	w.end(t, first.ID, domain.RunStateCanceled)

	var window time.Duration
	require.NoError(t, w.pool.QueryRow(context.Background(),
		`SELECT expires_at - created_at FROM trigger_keys WHERE run_id = $1`, first.ID).Scan(&window))
	assert.Equal(t, store.TriggerKeyTTL, window, "the key is kept for 24 hours")
	assert.Equal(t, 24*time.Hour, store.TriggerKeyTTL)

	_, err := w.pool.Exec(context.Background(), `UPDATE trigger_keys SET expires_at = now() + interval '1 minute' WHERE run_id = $1`, first.ID)
	require.NoError(t, err)
	again, fresh := w.trigger(t, &TriggerRequest{Slug: "order", IdempotencyKey: "order-42"})
	assert.False(t, fresh, "just inside the window")
	assert.Equal(t, first.ID, again.ID)

	_, err = w.pool.Exec(context.Background(), `UPDATE trigger_keys SET expires_at = now() - interval '1 second' WHERE run_id = $1`, first.ID)
	require.NoError(t, err)
	next, fresh := w.trigger(t, &TriggerRequest{Slug: "order", IdempotencyKey: "order-42"})
	assert.True(t, fresh, "just outside the window")
	assert.NotEqual(t, first.ID, next.ID)
}
