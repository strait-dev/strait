package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"strait/internal/redisadapter"
)

// leaseReplyFields is the number of values the lease script returns.
const leaseReplyFields = 5

// countScript counts one request in a fixed window.
var countScript = redis.NewScript(`
local current = redis.call("INCR", KEYS[1])
redis.call("PEXPIRE", KEYS[1], ARGV[1], "NX")
local limit = tonumber(ARGV[2])
if current > limit then
  return {0, 0}
end
return {1, limit - current}
`)

// leaseScript counts a slice of a window for one node: at most what it asked
// for, and no more than a tenth of what is left, so slices shrink to single
// requests near the limit. A node that names the window of a slice it still
// holds is leased nothing while that window is the open one. A window is named
// by the time its key expires, which a key keeps for its whole life.
//
// It returns the slice, what is left, the window's remaining milliseconds, the
// window's name, and whether the held slice was kept.
var leaseScript = redis.NewScript(`
local limit = tonumber(ARGV[2])
local holding = tonumber(ARGV[4])
local left = math.max(0, limit - tonumber(redis.call("GET", KEYS[1]) or "0"))
if holding > 0 and redis.call("PEXPIRETIME", KEYS[1]) == holding then
  return {0, left, redis.call("PTTL", KEYS[1]), holding, 1}
end
local grant = 0
if left > 0 then
  grant = math.min(tonumber(ARGV[3]), math.max(1, math.floor(left / 10)))
  redis.call("INCRBY", KEYS[1], grant)
  redis.call("PEXPIRE", KEYS[1], ARGV[1], "NX")
  left = left - grant
end
return {grant, left, redis.call("PTTL", KEYS[1]), redis.call("PEXPIRETIME", KEYS[1]), 0}
`)

const effectivelyUnlimitedRequests = 1_000_000

// RateLimitResult contains the outcome of a rate limit check.
type RateLimitResult struct {
	Allowed bool
	// Remaining is exact from AllowStrict and Allow. From AllowOrLocal it is
	// this node's view: its unspent slice plus what no node had leased at its
	// last call to Redis.
	Remaining int
}

type RedisRateLimiter struct {
	client  *redis.Client
	enabled bool
	local   *localLimiter
	leased  *leases
	buckets *localBuckets
}

func NewRedisRateLimiter(client *redis.Client, enabled bool) *RedisRateLimiter {
	return &RedisRateLimiter{
		client: client, enabled: enabled, local: newLocalLimiter(time.Now), leased: newLeases(time.Now),
		buckets: &localBuckets{now: time.Now, maxKeys: maxLocalKeys, full: map[string]time.Time{}},
	}
}

// Allow checks whether the request is within the rate limit. Returns the result
// with remaining quota. Fails open: returns allowed=true when Redis is unavailable.
func (r *RedisRateLimiter) Allow(ctx context.Context, key string, limit int, window time.Duration) (RateLimitResult, error) {
	if !r.enabled || r.client == nil {
		return RateLimitResult{Allowed: true, Remaining: limit}, nil
	}
	if limit <= 0 || window <= 0 {
		return RateLimitResult{Allowed: true, Remaining: limit}, nil
	}
	if isEffectivelyUnlimited(limit, window) {
		return RateLimitResult{Allowed: true, Remaining: limit}, nil
	}

	result, err := r.count(redisadapter.With(ctx, redisadapter.RateLimit), key, limit, window)
	if err != nil {
		return RateLimitResult{Allowed: true, Remaining: limit}, nil //nolint:nilerr // fail open: Redis rate limiting is advisory on this path
	}
	return result, nil
}

func isEffectivelyUnlimited(limit int, window time.Duration) bool {
	return limit >= effectivelyUnlimitedRequests && window <= time.Hour
}

// AllowOrLocal is the general request limit. Most requests are answered from a
// slice of the window this node already leased. While Redis does not answer, the
// limit is counted in this process instead, so each node admits up to limit per
// window and the API stays up.
//
// When Redis answers again, its window knows nothing of what this node admitted alone. Until the node's own
// window ends a request must pass both, so the return of Redis does not give every key its limit a second time,
// and a key that used it up asks Redis nothing.
func (r *RedisRateLimiter) AllowOrLocal(ctx context.Context, key string, limit int, window time.Duration) RateLimitResult {
	if !r.enabled || r.client == nil || limit <= 0 || window <= 0 {
		return RateLimitResult{Allowed: true, Remaining: limit}
	}
	alone, live := r.local.allowLive(key, limit)
	if live && !alone.Allowed {
		return alone
	}
	result, err := r.leased.take(ctx, key, limit, window,
		func(ctx context.Context, want int, holding int64) (leaseReply, error) {
			return r.askLease(ctx, key, limit, window, want, holding)
		})
	switch {
	case err != nil && live:
		return alone
	case err != nil:
		return r.local.allow(key, limit, window)
	case live:
		result.Remaining = min(result.Remaining, alone.Remaining)
	}
	return result
}

// AllowStrict checks whether the request is within the rate limit. Unlike
// Allow, it fails closed: if Redis is unavailable, an error is returned so
// the caller can deny the request rather than silently pass it through.
// Use this for security-sensitive rate limits (e.g. audit log export) where
// a compromised or down Redis must not open the floodgates.
//
// When the limiter is disabled or has no client, AllowStrict returns
// allowed=true (no rate limit). Callers that require rate limiting even
// in degraded deployments must guard against a nil/disabled limiter
// separately.
func (r *RedisRateLimiter) AllowStrict(ctx context.Context, key string, limit int, window time.Duration) (RateLimitResult, error) {
	if !r.enabled || r.client == nil {
		return RateLimitResult{Allowed: true, Remaining: limit}, nil
	}
	if limit <= 0 || window <= 0 {
		return RateLimitResult{Allowed: true, Remaining: limit}, nil
	}
	return r.count(redisadapter.With(ctx, redisadapter.SensitiveRateLimit), key, limit, window)
}

func (r *RedisRateLimiter) count(ctx context.Context, key string, limit int, window time.Duration) (RateLimitResult, error) {
	vals, err := countScript.Run(ctx, r.client, []string{key}, window.Milliseconds(), limit).Int64Slice()
	if err != nil {
		return RateLimitResult{}, err
	}
	if len(vals) < 2 {
		return RateLimitResult{}, fmt.Errorf("rate limit: unexpected script response length %d", len(vals))
	}
	return RateLimitResult{
		Allowed:   vals[0] == 1,
		Remaining: int(vals[1]),
	}, nil
}

func (r *RedisRateLimiter) askLease(
	ctx context.Context, key string, limit int, window time.Duration, want int, holding int64,
) (leaseReply, error) {
	ctx = redisadapter.With(ctx, redisadapter.RateLimit)
	vals, err := leaseScript.Run(ctx, r.client, []string{key}, window.Milliseconds(), limit, want, holding).Int64Slice()
	if err != nil {
		recordLease(ctx, leaseFailed, 0)
		return leaseReply{}, fmt.Errorf("rate limit lease: %w", err)
	}
	if len(vals) < leaseReplyFields {
		recordLease(ctx, leaseFailed, 0)
		return leaseReply{}, fmt.Errorf("rate limit lease: unexpected script response length %d", len(vals))
	}
	reply := leaseReply{
		granted: int(vals[0]),
		left:    int(vals[1]),
		ttl:     time.Duration(vals[2]) * time.Millisecond,
		window:  vals[3],
		kept:    vals[4] == 1,
	}
	outcome := leaseGranted
	switch {
	case reply.kept:
		outcome = leaseConfirmed
	case reply.granted == 0:
		outcome = leaseExhausted
	}
	recordLease(ctx, outcome, reply.granted)
	return reply, nil
}
