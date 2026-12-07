//go:build integration

package access_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"strait/internal/access"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stepClock is a clock a test moves by hand.
type stepClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *stepClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestIssuerKeyRotation(t *testing.T) {
	ctx := context.Background()

	t.Run("ACC-083 a new key is accepted after a refresh and the removed one is refused", func(t *testing.T) {
		issuer := newTestIssuer(t)
		clock := &stepClock{now: time.Now()}
		keys := issuer.keySet(clock.Now)
		_, err := keys.Key(ctx, "key-1")
		require.NoError(t, err)

		issuer.publish(t, "key-2")
		clock.advance(10 * time.Second)
		_, err = keys.Key(ctx, "key-2")

		require.NoError(t, err)
		_, err = keys.Key(ctx, "key-1")
		assert.ErrorIs(t, err, access.ErrTokenInvalid)
	})

	t.Run("ACC-083 a removed key stops within the cache age with no unknown key in sight", func(t *testing.T) {
		issuer := newTestIssuer(t)
		clock := &stepClock{now: time.Now()}
		keys := issuer.keySet(clock.Now)
		_, err := keys.Key(ctx, "key-1")
		require.NoError(t, err)

		issuer.publish(t, "key-2")
		clock.advance(5 * time.Minute)
		_, err = keys.Key(ctx, "key-1")

		assert.ErrorIs(t, err, access.ErrTokenInvalid)
	})

	t.Run("ACC-083 an unreachable issuer keeps its last keys for an hour and no longer", func(t *testing.T) {
		issuer := newTestIssuer(t)
		clock := &stepClock{now: time.Now()}
		keys := issuer.keySet(clock.Now)
		_, err := keys.Key(ctx, "key-1")
		require.NoError(t, err)
		issuer.setDown(true)

		clock.advance(30 * time.Minute)
		_, err = keys.Key(ctx, "key-1")
		require.NoError(t, err)

		clock.advance(31 * time.Minute)
		_, err = keys.Key(ctx, "key-1")
		assert.ErrorIs(t, err, access.ErrUnavailable)
	})
}
