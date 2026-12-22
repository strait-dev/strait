package store

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

func TestREST382_CooldownCoalescesRepeatedWrites(t *testing.T) {
	t.Parallel()

	t.Run("one claim per id and value in a window", func(t *testing.T) {
		t.Parallel()
		c := newCooldown(time.Hour)

		assert.True(t, c.Claim("user-1", "a@b.com"))
		assert.False(t, c.Claim("user-1", "a@b.com"))
		assert.True(t, c.Claim("user-2", "a@b.com"), "another id has its own window")
		assert.True(t, c.Claim("user-1", "new@b.com"), "a changed value is written at once")
		assert.True(t, c.Claim("user-1", "a@b.com"), "and so is the change back")
	})

	t.Run("a forgotten id is claimed again", func(t *testing.T) {
		t.Parallel()
		c := newCooldown(time.Hour)
		require.True(t, c.Claim("key-1", ""))

		c.Forget("key-1")
		c.Forget("key-1")

		assert.Zero(t, c.size.Load())
		assert.True(t, c.Claim("key-1", ""))
	})

	t.Run("a window that has passed is claimed again", func(t *testing.T) {
		t.Parallel()
		c := newCooldown(time.Hour)
		c.entries.Store("key-1", cooldownEntry{at: time.Now().Add(-2 * time.Hour).UnixNano()})

		assert.True(t, c.Claim("key-1", ""))
		assert.False(t, c.Claim("key-1", ""))
	})

	t.Run("a held claim is seen without claiming", func(t *testing.T) {
		t.Parallel()
		c := newCooldown(time.Hour)

		assert.False(t, c.Held("key-1", ""))
		assert.False(t, c.Held("key-1", ""), "a look claims nothing")
		require.True(t, c.Claim("key-1", ""))
		assert.True(t, c.Held("key-1", ""))
		assert.False(t, c.Held("key-1", "changed"), "a changed value is written at once")

		c.entries.Store("key-1", cooldownEntry{at: time.Now().Add(-2 * time.Hour).UnixNano()})
		assert.False(t, c.Held("key-1", ""), "a window that has passed holds nothing")
		var open Cooldown
		assert.False(t, open.Held("key-1", ""))
	})

	t.Run("the zero value lets every write through", func(t *testing.T) {
		t.Parallel()
		var c Cooldown

		assert.True(t, c.Claim("key-1", ""))
		assert.True(t, c.Claim("key-1", ""))
	})

	t.Run("concurrent first claims have one winner per id", func(t *testing.T) {
		t.Parallel()
		c := newCooldown(time.Hour)
		var won atomic.Int64
		wg := tasks.New(t)
		for i := range 200 {
			wg.Go(func() {
				if c.Claim(fmt.Sprintf("key-%d", i%16), "") {
					won.Add(1)
				}
			})
		}
		wg.Wait()

		assert.EqualValues(t, 16, won.Load())
		assert.EqualValues(t, 16, c.size.Load())
	})

	t.Run("past the high water mark the stale entries are dropped", func(t *testing.T) {
		t.Parallel()
		c := newCooldown(time.Hour)
		stale := cooldownEntry{at: time.Now().Add(-3 * time.Hour).UnixNano()}
		for i := range cooldownSweepHighWater {
			c.entries.Store(fmt.Sprintf("stale-%d", i), stale)
		}
		c.size.Store(cooldownSweepHighWater)

		require.True(t, c.Claim("fresh", ""))

		assert.EqualValues(t, 1, c.size.Load())
		assert.False(t, c.Claim("fresh", ""))
	})
}
