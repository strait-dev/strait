package worker

import (
	"math/rand/v2"
	"time"

	"strait/internal/domain"
)

// Retry strategies.
const (
	RetryExponential = "exponential" // default: base * 2^(attempt-1) with jitter
	RetryLinear      = "linear"      // base * attempt with jitter
	RetryFixed       = "fixed"       // constant delay with jitter
	RetryCustom      = "custom"      // user-supplied per-attempt delays
)

// NextRetryDelay computes the delay before the next retry attempt.
// Uses exponential backoff with +-20% jitter to prevent thundering herd.
//
// Formula: min(base * 2^(attempt-1), maxDelay) +- 20% jitter
//
// attempt 1 -> ~1s
// attempt 2 -> ~2s
// attempt 3 -> ~4s
// attempt 4 -> ~8s
// ...capped at maxDelay (default 1 hour).
func NextRetryDelay(attempt int) time.Duration {
	return NextRetryDelayWithStrategy(attempt, "", nil)
}

// retryDelay is the wait the policy gives after attempt, with its jitter drawn.
func retryDelay(policy domain.RetryPolicy, attempt int) time.Duration {
	return policy.Delay(attempt, rand.Float64()) //nolint:gosec // jitter does not need a secure source
}

// NextRetryDelayWithStrategy computes the delay of a job retry strategy: "exponential"
// (default), "linear", "fixed", or "custom" with its per-attempt delays in seconds.
func NextRetryDelayWithStrategy(attempt int, strategy string, customDelays []int) time.Duration {
	return retryDelay(domain.RetryPolicy{Backoff: domain.RetryBackoffPolicy(strategy), DelaysSecs: customDelays}, attempt)
}

// NextRetryAt returns the absolute time for the next retry.
func NextRetryAt(attempt int) time.Time {
	return time.Now().Add(NextRetryDelay(attempt))
}

// NextRetryDelayWithPolicy computes the delay of a workflow step backoff.
func NextRetryDelayWithPolicy(attempt int, backoff domain.RetryBackoffPolicy, initialDelaySecs, maxDelaySecs int) time.Duration {
	return retryDelay(domain.RetryPolicy{
		Backoff: backoff, InitialDelaySecs: initialDelaySecs, MaxDelaySecs: max(maxDelaySecs, 0),
	}, attempt)
}
