package ratelimit

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestREST165_TheLocalLimiterCountsAFixedWindow(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	t.Run("REST-165 requests over the limit are refused until the window ends", func(t *testing.T) {
		t.Parallel()
		at := now
		l := newLocalLimiter(func() time.Time { return at })

		assert.Equal(t, RateLimitResult{Allowed: true, Remaining: 1}, l.allow("k", 2, time.Minute))
		assert.Equal(t, RateLimitResult{Allowed: true, Remaining: 0}, l.allow("k", 2, time.Minute))
		at = at.Add(59 * time.Second)
		assert.Equal(t, RateLimitResult{Allowed: false, Remaining: 0}, l.allow("k", 2, time.Minute))
		at = at.Add(time.Second)
		assert.Equal(t, RateLimitResult{Allowed: true, Remaining: 1}, l.allow("k", 2, time.Minute))
	})

	t.Run("REST-165 each key has its own window", func(t *testing.T) {
		t.Parallel()
		l := newLocalLimiter(func() time.Time { return now })

		require.True(t, l.allow("a", 1, time.Minute).Allowed)
		assert.True(t, l.allow("b", 1, time.Minute).Allowed)
		assert.False(t, l.allow("a", 1, time.Minute).Allowed)
	})

	t.Run("REST-165 the number of keys held is bounded", func(t *testing.T) {
		t.Parallel()
		l := newLocalLimiter(func() time.Time { return now })
		l.maxKeys = 10

		for i := range 100 {
			l.allow("k"+strconv.Itoa(i), 1, time.Minute)
		}

		assert.LessOrEqual(t, len(l.windows), 10)
	})
}
