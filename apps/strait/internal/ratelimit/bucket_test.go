package ratelimit

import (
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTakeToken(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	backends := map[string]func(t *testing.T) (limiter *RedisRateLimiter, moveTo func(time.Time)){
		"redis": func(t *testing.T) (*RedisRateLimiter, func(time.Time)) {
			t.Helper()
			mr := miniredis.RunT(t)
			mr.SetTime(start)
			client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
			t.Cleanup(func() { _ = client.Close() })
			return NewRedisRateLimiter(client, true), mr.SetTime
		},
		"process": func(*testing.T) (*RedisRateLimiter, func(time.Time)) {
			limiter, now := NewRedisRateLimiter(nil, true), start
			limiter.buckets.now = func() time.Time { return now }
			return limiter, func(at time.Time) { now = at }
		},
	}
	for name, backend := range backends {
		for _, rate := range []int64{1, 3, 200, 7000} {
			t.Run("USE-054 "+name+" bucket of "+strconv.FormatInt(rate, 10)+" a second", func(t *testing.T) {
				t.Parallel()
				limiter, moveTo := backend(t)
				for left := 2*rate - 1; left >= 0; left-- {
					remaining, wait := limiter.TakeToken(t.Context(), "p1", rate, 2*rate)
					require.Zero(t, wait)
					require.Equal(t, left, remaining)
				}
				_, wait := limiter.TakeToken(t.Context(), "p1", rate, 2*rate)
				assert.InDelta(t, time.Second/time.Duration(rate), wait, float64(2*time.Microsecond), "the next token is one interval away")
				_, wait = limiter.TakeToken(t.Context(), "p2", rate, 2*rate)
				assert.Zero(t, wait, "another key has its own bucket")

				moveTo(start.Add(time.Second))
				admitted := int64(0)
				for range 3 * rate {
					if _, wait := limiter.TakeToken(t.Context(), "p1", rate, 2*rate); wait == 0 {
						admitted++
					}
				}
				assert.Equal(t, rate, admitted, "a second refills one second of the rate")

				moveTo(start.Add(time.Hour))
				remaining, _ := limiter.TakeToken(t.Context(), "p1", rate, 2*rate)
				assert.Equal(t, 2*rate-1, remaining, "a bucket never holds more than its burst")
			})
		}
	}

	t.Run("USE-054 a Redis that does not answer leaves each process its own bucket", func(t *testing.T) {
		t.Parallel()
		mr := miniredis.RunT(t)
		client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		limiter := NewRedisRateLimiter(client, true)
		limiter.buckets.now = func() time.Time { return start }
		mr.SetError("LOADING")
		for range 2 {
			_, wait := limiter.TakeToken(t.Context(), "p1", 1, 2)
			require.Zero(t, wait)
		}
		_, wait := limiter.TakeToken(t.Context(), "p1", 1, 2)
		assert.Equal(t, time.Second, wait, "an outage is never unlimited")
	})

	t.Run("USE-054 the buckets of one process are bounded", func(t *testing.T) {
		t.Parallel()
		buckets := &localBuckets{now: func() time.Time { return start }, maxKeys: 10, full: map[string]time.Time{}}
		for i := range 100 {
			buckets.take(strconv.Itoa(i), 1, 2)
		}
		assert.LessOrEqual(t, len(buckets.full), 10)
	})
}
