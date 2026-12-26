package ratelimit

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"strait/internal/redisadapter"
)

const defaultAuthLockout = 15 * time.Minute

const (
	authFailKeyPrefix  = "auth:fail:"
	authBlockKeyPrefix = "auth:block:"
)

const (
	AuthScopeAPIKey         = "api_key"
	AuthScopeOIDC           = "oidc"
	AuthScopeSession        = "session"
	AuthScopeInternalSecret = "internal_secret"
	AuthScopeProfiling      = "profiling"
	AuthScopeGRPCWorker     = "grpc_worker"
	AuthScopeSupportKey     = "support_key"
)

// AuthLimiterThreshold defines a lockout level triggered at a given failure count.
type AuthLimiterThreshold struct {
	Failures int
	Lockout  time.Duration
}

func authFailWindow() time.Duration {
	return defaultAuthLockout
}

func defaultAuthThresholds() []AuthLimiterThreshold {
	return []AuthLimiterThreshold{
		{Failures: 50, Lockout: 15 * time.Minute},
		{Failures: 25, Lockout: 5 * time.Minute},
		{Failures: 10, Lockout: 1 * time.Minute},
	}
}

// DefaultAuthThresholds are the progressive lockout levels.
var DefaultAuthThresholds = defaultAuthThresholds()

// AuthLimiter tracks failed authentication attempts per IP in Redis
// and enforces progressive lockout.
//
// When Redis cannot be reached the limiter keeps counting in process (see
// authFallback), so a Redis fault does not switch the lockout off.
type AuthLimiter struct {
	client     *redis.Client
	enabled    bool
	thresholds []AuthLimiterThreshold
	fallback   *authFallback
	// mergeNow is the clock of the merge interval, and lastMerge the time of the
	// last attempt in nanoseconds.
	mergeNow  func() time.Time
	lastMerge atomic.Int64
}

// NewAuthLimiter creates an AuthLimiter. If client is nil or enabled is false,
// all operations are no-ops. Configuration validation requires Redis, so a nil
// client is a test or tool wiring, not a deployment.
func NewAuthLimiter(client *redis.Client, enabled bool) *AuthLimiter {
	return &AuthLimiter{
		client:     client,
		enabled:    enabled,
		thresholds: DefaultAuthThresholds,
		fallback:   newAuthFallback(),
		mergeNow:   time.Now,
	}
}

// RecordFailure increments the failure count for the given IP.
//
// We use TxPipelined (MULTI/EXEC) so the INCR and PExpire either both
// succeed or both fail. With a plain Pipeline a race could leave the
// key incremented but without a TTL, meaning a single failed login
// from a client at the right moment could permanently lock that IP
// out, since the counter would never expire on its own.
func (a *AuthLimiter) RecordFailure(ctx context.Context, ip string) {
	a.RecordFailureScoped(ctx, ip, AuthScopeAPIKey)
}

func (a *AuthLimiter) RecordFailureScoped(ctx context.Context, ip, scope string) {
	if !a.isActive() {
		return
	}
	ctx = redisadapter.With(ctx, redisadapter.AuthLockout)
	failKey := authFailKey(scope, ip)
	var incr *redis.IntCmd
	_, txErr := a.client.TxPipelined(ctx, func(p redis.Pipeliner) error {
		incr = p.Incr(ctx, failKey)
		p.PExpire(ctx, failKey, authFailWindow())
		return nil
	})
	if txErr != nil || incr == nil || incr.Err() != nil {
		a.recordLocal(ctx, scope, ip)
		return
	}
	if threshold, ok := a.thresholdForCount(int(incr.Val())); ok {
		if err := a.client.Set(ctx, authBlockKey(scope, ip), "1", threshold.Lockout).Err(); err != nil {
			// The count reached the threshold but the lockout was not stored:
			// hold it here so the address is not let through.
			recordAuthLockoutFallback(ctx, authFallbackRecord)
			a.fallback.record(authFailKey(scope, ip), authFailWindow())
			a.fallback.block(authFailKey(scope, ip), threshold.Lockout)
			return
		}
	}
	a.mergeIfDue(ctx)
}

// IsBlocked checks whether the IP is currently locked out due to excessive
// failed auth attempts. Returns the lockout duration if blocked.
func (a *AuthLimiter) IsBlocked(ctx context.Context, ip string) (bool, time.Duration) {
	return a.IsBlockedScoped(ctx, ip, AuthScopeAPIKey)
}

func (a *AuthLimiter) IsBlockedScoped(ctx context.Context, ip, scope string) (bool, time.Duration) {
	if !a.isActive() {
		return false, 0
	}
	ttl, err := a.client.PTTL(redisadapter.With(ctx, redisadapter.AuthLockout), authBlockKey(scope, ip)).Result()
	if err != nil {
		// A missing key is not an error (PTTL answers -2), so this is a Redis
		// fault: answer from what this replica has seen instead of allowing.
		recordAuthLockoutFallback(ctx, authFallbackCheck)
		if left := a.fallback.blockedFor(authFailKey(scope, ip)); left > 0 {
			return true, left
		}
		return false, 0
	}
	a.mergeIfDue(ctx)
	if ttl > 0 {
		return true, ttl
	}
	// A lockout set here that Redis does not hold yet, because the merge is not
	// due or failed, still applies.
	if left := a.fallback.blockedFor(authFailKey(scope, ip)); left > 0 {
		return true, left
	}
	return false, 0
}

// Reset clears the failure count for the given IP. Useful after successful auth
// or for testing.
func (a *AuthLimiter) Reset(ctx context.Context, ip string) {
	a.ResetScoped(ctx, ip, AuthScopeAPIKey)
}

func (a *AuthLimiter) ResetScoped(ctx context.Context, ip, scope string) {
	if !a.isActive() {
		return
	}
	a.fallback.clear(authFailKey(scope, ip))
	a.client.Del(redisadapter.With(ctx, redisadapter.AuthLockout), authFailKey(scope, ip), authBlockKey(scope, ip))
}

// recordLocal counts a failure in process because Redis could not take it.
func (a *AuthLimiter) recordLocal(ctx context.Context, scope, ip string) {
	recordAuthLockoutFallback(ctx, authFallbackRecord)
	key := authFailKey(scope, ip)
	count := a.fallback.record(key, authFailWindow())
	if threshold, ok := a.thresholdForCount(count); ok {
		a.fallback.block(key, threshold.Lockout)
	}
}

func (a *AuthLimiter) isActive() bool {
	return a != nil && a.enabled && a.client != nil
}

func (a *AuthLimiter) thresholdForCount(count int) (AuthLimiterThreshold, bool) {
	for _, t := range a.thresholds {
		if count >= t.Failures {
			return t, true
		}
	}
	return AuthLimiterThreshold{}, false
}

func authFailKey(scope, ip string) string {
	return authFailKeyPrefix + normalizeAuthScope(scope) + ":" + ip
}

func authBlockKey(scope, ip string) string {
	return authBlockKeyPrefix + normalizeAuthScope(scope) + ":" + ip
}

func normalizeAuthScope(scope string) string {
	if scope == "" {
		return AuthScopeAPIKey
	}
	return scope
}

// BlockedError returns a formatted error message for locked-out IPs.
func BlockedError(retryAfter time.Duration) string {
	return fmt.Sprintf("too many failed authentication attempts; retry after %s", retryAfter.Truncate(time.Second))
}

// authMergeBatch is the most entries one merge sends, and authMergeInterval the
// least time between two attempts.
const (
	authMergeBatch    = 100
	authMergeInterval = time.Second
	authMergeTimeout  = 250 * time.Millisecond
)

// authMergeScript raises a count and a lockout in Redis to what a replica holds
// and never lowers either, so merging the same entry again, or after another
// replica merged its own, changes nothing: it takes the larger value and the
// longer remaining time.
var authMergeScript = redis.NewScript(`
local failures = tonumber(redis.call('GET', KEYS[1]) or '0')
local n = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
if window > 0 and failures < n then
  redis.call('SET', KEYS[1], n, 'PX', window)
end
local block = tonumber(ARGV[3])
if block > 0 and redis.call('PTTL', KEYS[2]) < block then
  redis.call('SET', KEYS[2], '1', 'PX', block)
end
return 1
`)

// mergeIfDue sends what this replica counted and locked out during an outage to
// Redis, so a lockout set here holds on every replica. It runs after a command
// that Redis answered, at most once an interval, sends at most authMergeBatch
// entries with the lockouts first, and leaves an entry unsent when the merge
// fails, so the next one tries again. With nothing to send it costs one atomic
// load.
func (a *AuthLimiter) mergeIfDue(ctx context.Context) {
	if !a.fallback.unsynced.Load() {
		return
	}
	now := a.mergeNow().UnixNano()
	last := a.lastMerge.Load()
	if now-last < int64(authMergeInterval) || !a.lastMerge.CompareAndSwap(last, now) {
		return
	}
	items := a.fallback.mergeableEntries(authMergeBatch)
	if len(items) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(redisadapter.With(ctx, redisadapter.AuthLockout), authMergeTimeout)
	defer cancel()
	_, err := a.client.Pipelined(ctx, func(p redis.Pipeliner) error {
		for _, item := range items {
			failKey := item.key
			blockKey := authBlockKeyPrefix + strings.TrimPrefix(failKey, authFailKeyPrefix)
			authMergeScript.Eval(ctx, p, []string{failKey, blockKey},
				item.failures, item.windowLeft.Milliseconds(), item.blockedLeft.Milliseconds())
		}
		return nil
	})
	if err != nil {
		recordAuthLockoutMerge(ctx, authMergeFailed)
		return
	}
	a.fallback.markMerged(items)
	recordAuthLockoutMerge(ctx, authMergeSent)
}
