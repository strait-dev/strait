package ratelimit

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"strait/internal/redisadapter"
)

// bucketScript takes one token of a bucket. The key holds the tokens there were at a time, in
// microseconds of the Redis clock, and is gone once the bucket would be full. It returns the
// tokens left, and the microseconds until there is one when none was.
var bucketScript = redis.NewScript(`
local clock = redis.call("TIME")
local now = clock[1] * 1000000 + clock[2]
local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local held = redis.call("HMGET", KEYS[1], "tokens", "at")
local tokens = tonumber(held[1] or burst)
local elapsed = math.max(0, now - tonumber(held[2] or now))
tokens = math.min(burst, tokens + elapsed * rate / 1000000)
if tokens < 1 then
  return {0, math.ceil((1 - tokens) * 1000000 / rate)}
end
tokens = tokens - 1
redis.call("HSET", KEYS[1], "tokens", string.format("%.17g", tokens), "at", string.format("%.0f", now))
redis.call("PEXPIRE", KEYS[1], math.ceil((burst - tokens) * 1000 / rate))
return {math.floor(tokens), 0}
`)

const (
	// bucketSlackNanos and bucketSlackShare absorb rounding, in time and as a share of a token.
	bucketSlackNanos = 0.5
	bucketSlackShare = 0.001
)

// localBuckets are the buckets of this process, for when Redis does not answer.
type localBuckets struct {
	now     func() time.Time
	maxKeys int

	mu sync.Mutex
	// full is when each bucket is full again.
	full map[string]time.Time
}

func (l *localBuckets) take(key string, perSecond, burst int64) (remaining int64, wait time.Duration) {
	now := l.now()
	token := float64(time.Second) / float64(perSecond)
	size := token * float64(burst)
	l.mu.Lock()
	defer l.mu.Unlock()
	until, held := l.full[key]
	if !held {
		makeRoom(l.full, l.maxKeys, func(full time.Time) bool { return !now.Before(full) })
	}
	used := max(0, float64(until.Sub(now))) + token
	if over := used - size; over > bucketSlackNanos {
		return 0, time.Duration(math.Ceil(over))
	}
	l.full[key] = now.Add(time.Duration(used))
	return int64((size-used)/token + bucketSlackShare), 0
}

// TakeToken takes one token from the bucket of key, which fills at perSecond and holds burst.
// It returns how many are left, or how long until there is one. Every call asks Redis. While
// Redis does not answer, or without one, the bucket is this process's own.
func (r *RedisRateLimiter) TakeToken(ctx context.Context, key string, perSecond, burst int64) (remaining int64, wait time.Duration) {
	if r.client == nil {
		return r.buckets.take(key, perSecond, burst)
	}
	remaining, wait, err := r.takeShared(redisadapter.With(ctx, redisadapter.RateLimit), key, perSecond, burst)
	if err != nil {
		return r.buckets.take(key, perSecond, burst)
	}
	return remaining, wait
}

func (r *RedisRateLimiter) takeShared(ctx context.Context, key string, perSecond, burst int64) (remaining int64, wait time.Duration, err error) {
	reply, err := bucketScript.Run(ctx, r.client, []string{key}, perSecond, burst).Int64Slice()
	if err != nil {
		return 0, 0, fmt.Errorf("take a token: %w", err)
	}
	if len(reply) != 2 {
		return 0, 0, fmt.Errorf("take a token: unexpected script response length %d", len(reply))
	}
	return reply[0], time.Duration(reply[1]) * time.Microsecond, nil
}
