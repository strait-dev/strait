package ratelimit

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"strait/internal/redisadapter"
)

// AuthCheck is what one look at a client address found: whether it is locked
// out, and whether any failure is on record for it. A request that goes on to
// authenticate hands it back to Succeed, which clears the counter only when
// there was something to clear.
type AuthCheck struct {
	Blocked    bool
	RetryAfter time.Duration
	// failures is set when a count may be on record: one that Redis holds, one
	// held in process, or one Redis could not be asked about.
	failures bool
}

// Guard is the lockout calls a request makes.
type Guard interface {
	IsBlockedScoped(ctx context.Context, ip, scope string) (bool, time.Duration)
	RecordFailureScoped(ctx context.Context, ip, scope string)
	ResetScoped(ctx context.Context, ip, scope string)
}

// checkingGuard is a Guard that reads the lockout and the failure counter
// together and clears only what is on record.
type checkingGuard interface {
	Guard
	CheckScoped(ctx context.Context, ip, scope string) AuthCheck
	SucceedScoped(ctx context.Context, ip, scope string, check AuthCheck)
}

var _ checkingGuard = (*AuthLimiter)(nil)

// Check looks at an address before its credential is checked. A Guard that can
// read the failure counter with the lockout does so in one round trip; any other
// Guard answers from IsBlockedScoped and reports a counter that may be on record,
// so Succeed clears it as it always did.
func Check(ctx context.Context, g Guard, ip, scope string) AuthCheck {
	if c, ok := g.(checkingGuard); ok {
		return c.CheckScoped(ctx, ip, scope)
	}
	blocked, retryAfter := g.IsBlockedScoped(ctx, ip, scope)
	return AuthCheck{Blocked: blocked, RetryAfter: retryAfter, failures: true}
}

// Succeed records that the address presented a valid credential. It clears the
// failure counter when the check found one, and sends nothing when it did not.
func Succeed(ctx context.Context, g Guard, ip, scope string, check AuthCheck) {
	if c, ok := g.(checkingGuard); ok {
		c.SucceedScoped(ctx, ip, scope, check)
		return
	}
	g.ResetScoped(ctx, ip, scope)
}

// CheckScoped reads the lockout and the failure counter of an address in one
// round trip.
func (a *AuthLimiter) CheckScoped(ctx context.Context, ip, scope string) AuthCheck {
	pipe, rctx := a.Pipeline(ctx)
	if pipe == nil {
		return AuthCheck{}
	}
	queued := a.QueueCheck(rctx, pipe, ip, scope)
	_, err := pipe.Exec(rctx)
	return queued.Resolve(ctx, err)
}

// Pipeline starts a pipeline on the limiter's client, with the context to send it
// with. The context names the lockout's use, so every command in the pipeline
// has the lockout's deadline and breaker whatever else rides with it: a read that
// guards the address is never given a shorter deadline than it had alone. It
// returns a nil pipeline when the limiter is off.
func (a *AuthLimiter) Pipeline(ctx context.Context) (redis.Pipeliner, context.Context) {
	if !a.isActive() {
		return nil, ctx
	}
	return a.client.Pipeline(), redisadapter.With(ctx, redisadapter.AuthLockout)
}

// QueuedCheck is the lockout read of an address, queued on a pipeline that has
// not been sent yet.
type QueuedCheck struct {
	limiter *AuthLimiter
	failKey string
	ttl     *redis.DurationCmd
	count   *redis.StringCmd
}

// QueueCheck adds the reads CheckScoped makes to pipe. It returns nil when the
// limiter is off or pipe is nil; Resolve of nil answers as CheckScoped does for
// a limiter that is off.
func (a *AuthLimiter) QueueCheck(ctx context.Context, pipe redis.Pipeliner, ip, scope string) *QueuedCheck {
	if !a.isActive() || pipe == nil {
		return nil
	}
	return &QueuedCheck{
		limiter: a,
		failKey: authFailKey(scope, ip),
		ttl:     pipe.PTTL(ctx, authBlockKey(scope, ip)),
		count:   pipe.Get(ctx, authFailKey(scope, ip)),
	}
}

// Resolve reads the answer once the pipeline was sent. execErr is what the send
// returned.
func (q *QueuedCheck) Resolve(ctx context.Context, execErr error) AuthCheck {
	if q == nil {
		return AuthCheck{}
	}
	a := q.limiter
	// A missing counter answers redis.Nil, which is not a fault. Anything else,
	// or a lockout read that failed, is one: answer from what this replica has
	// seen instead of allowing.
	if (execErr != nil && !errors.Is(execErr, redis.Nil)) || q.ttl.Err() != nil {
		recordAuthLockoutFallback(ctx, authFallbackCheck)
		left := a.fallback.blockedFor(q.failKey)
		return AuthCheck{Blocked: left > 0, RetryAfter: left, failures: true}
	}
	a.mergeIfDue(ctx)

	check := AuthCheck{failures: a.fallback.has(q.failKey)}
	if n, countErr := q.count.Int64(); countErr == nil {
		check.failures = check.failures || n > 0
	} else if !errors.Is(countErr, redis.Nil) {
		check.failures = true
	}
	if left := q.ttl.Val(); left > 0 {
		check.Blocked, check.RetryAfter = true, left
		return check
	}
	// A lockout set here that Redis does not hold yet, because the merge is not
	// due or failed, still applies.
	if left := a.fallback.blockedFor(q.failKey); left > 0 {
		check.Blocked, check.RetryAfter = true, left
	}
	return check
}

// SucceedScoped clears the failure counter of an address that presented a valid
// credential, so a few typos before it do not leave the caller locked out. It
// sends nothing when the check found no counter. A failure recorded after the
// check stays: it belongs to a request that has not succeeded, and it lapses
// with the window.
func (a *AuthLimiter) SucceedScoped(ctx context.Context, ip, scope string, check AuthCheck) {
	if !a.isActive() || !check.failures {
		recordAuthLockoutReset(ctx, authResetSkipped)
		return
	}
	recordAuthLockoutReset(ctx, authResetSent)
	a.ResetScoped(ctx, ip, scope)
}
