//nolint:gosec // random test inputs need no cryptographic source and stay in range
package worker

import (
	"crypto/sha256"
	"encoding/hex"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestProperty_RetryDelay_Bounded verifies that for any attempt number and any
// strategy, the returned delay stays within its bounds: at least 800ms (base 1s
// less 20% jitter), at most 1h12m, or the largest listed delay plus 20% for custom.
func TestProperty_RetryDelay_Bounded(t *testing.T) {
	t.Parallel()

	strategies := []string{"", RetryExponential, RetryLinear, RetryFixed, RetryCustom}

	// With +/-20% jitter: minimum is 0.8*1s = 800ms, maximum is 1.2*1h.
	lowerBound := 800 * time.Millisecond
	upperBound := time.Duration(float64(time.Hour) * 1.2)

	for range 2000 {
		attempt := rand.IntN(100) + 1
		strategy := strategies[rand.IntN(len(strategies))]

		var customDelays []int
		if strategy == RetryCustom {
			n := rand.IntN(10) + 1
			customDelays = make([]int, n)
			for j := range customDelays {
				customDelays[j] = rand.IntN(7200) // 0 to 2h in seconds.
			}
		}

		delay := NextRetryDelayWithStrategy(attempt, strategy, customDelays)
		require.GreaterOrEqual(t, delay, lowerBound)
		limit := upperBound
		if strategy == RetryCustom {
			longest := max(time.Duration(slices.Max(customDelays))*time.Second, time.Second)
			limit = time.Duration(float64(longest) * 1.2)
		}
		require.LessOrEqual(t, delay, limit)
	}
}

// TestProperty_Backoff_MonotonicallyNonDecreasing verifies that for exponential
// backoff the delay before jitter never shrinks as attempts grow.
func TestProperty_Backoff_MonotonicallyNonDecreasing(t *testing.T) {
	t.Parallel()

	policy := domain.RetryPolicy{}
	for range 1000 {
		startAttempt := rand.IntN(50) + 1
		prev := policy.Delay(startAttempt, 0.5)

		for attempt := startAttempt + 1; attempt <= startAttempt+20; attempt++ {
			curr := policy.Delay(attempt, 0.5)
			require.GreaterOrEqual(t, curr, prev)

			prev = curr
		}
	}
}

// TestProperty_Concurrency_NeverExceedsMax verifies that random sequences of
// TryAcquire and Release calls on a ShardedBulkhead never allow ActiveCount
// to exceed the configured concurrency limit.
func TestProperty_Concurrency_NeverExceedsMax(t *testing.T) {
	t.Parallel()

	for range 500 {
		maxConc := rand.IntN(20) + 1
		bh := NewShardedBulkhead(0)
		jobID := "test-job"

		acquired := 0
		ops := rand.IntN(200) + 50

		for range ops {
			if rand.IntN(3) < 2 && acquired < maxConc+10 {
				// Try to acquire.
				ok := bh.TryAcquire(jobID, maxConc)
				if ok {
					acquired++
				}
			} else if acquired > 0 {
				// Release.
				bh.Release(jobID, maxConc)
				acquired--
			}

			count := bh.ActiveCount(jobID)
			require.LessOrEqual(t,
				count, maxConc)
			require.GreaterOrEqual(t, count, 0)
		}
	}
}

// TestProperty_ErrorHash_Deterministic verifies that errorHash produces the
// same output when called twice with the same input.
func TestProperty_ErrorHash_Deterministic(t *testing.T) {
	t.Parallel()

	charset := []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 !@#$%^&*()")
	for range 2000 {
		length := rand.IntN(500)
		buf := make([]byte, length)
		for j := range buf {
			buf[j] = charset[rand.IntN(len(charset))]
		}
		msg := string(buf)

		h1 := errorHash(msg)
		h2 := errorHash(msg)
		require.Equal(t, h2, h1)
		require.Len(t, h1, 16)

		// Verify it is a valid 16-char hex string.

		if _, err := hex.DecodeString(h1); err != nil {
			require.Failf(t, "test failure",

				"errorHash returned non-hex: %q", h1)
		}
	}
}

// TestProperty_ErrorHash_MatchesReference verifies the hash output against a
// direct sha256 computation for inputs under 200 characters.
func TestProperty_ErrorHash_MatchesReference(t *testing.T) {
	t.Parallel()

	for range 1000 {
		length := rand.IntN(200)
		buf := make([]byte, length)
		for j := range buf {
			buf[j] = byte(rand.IntN(128))
		}
		msg := string(buf)

		got := errorHash(msg)
		h := sha256.Sum256([]byte(msg))
		want := hex.EncodeToString(h[:8])
		require.Equal(t, want,
			got)
	}
}
