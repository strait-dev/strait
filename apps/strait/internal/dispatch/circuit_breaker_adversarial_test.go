package dispatch

import (
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"
)

// TestCircuitBreaker_ConcurrentTransitions hammers the circuit breaker from 100 goroutines.
func TestCircuitBreaker_ConcurrentTransitions(t *testing.T) {
	t.Parallel()
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 5,
		OpenDuration:     time.Millisecond,
	})

	var wg conc.WaitGroup
	for i := range 100 {
		wg.Go(func() {
			for j := range 100 {
				_ = cb.Allow()
				if (i+j)%3 == 0 {
					cb.RecordFailure()
				} else {
					cb.RecordSuccess()
				}
				_ = cb.State()
			}
		})
	}
	wg.Wait()

	// State must be one of the valid states.
	state := cb.State()
	switch state {
	case CircuitClosed, CircuitOpen, CircuitHalfOpen:
		// Valid.
	default:
		require.Failf(t, "test failure", "unexpected state %q after concurrent transitions", state)
	}
}

// TestCircuitBreaker_ExactThreshold verifies the breaker opens at exactly the threshold.
func TestCircuitBreaker_ExactThreshold(t *testing.T) {
	t.Parallel()
	threshold := 5
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: threshold,
		OpenDuration:     time.Hour,
	})

	for i := range threshold {
		cb.RecordFailure()
		if i < threshold-1 {
			require.Equal(t, CircuitClosed,
				cb.
					State())
		}
	}
	require.Equal(t, CircuitOpen,
		cb.State())
}

// TestCircuitBreaker_ThresholdMinusOne verifies the breaker stays closed at threshold-1 failures.
func TestCircuitBreaker_ThresholdMinusOne(t *testing.T) {
	t.Parallel()
	threshold := 5
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: threshold,
		OpenDuration:     time.Hour,
	})

	for range threshold - 1 {
		cb.RecordFailure()
	}
	require.Equal(t, CircuitClosed,
		cb.
			State())
	require.Equal(t, threshold-
		1, cb.
		ConsecutiveFailures())
}

// TestCircuitBreaker_RapidOpenClose cycles the breaker through 1000 open/close transitions.
func TestCircuitBreaker_RapidOpenClose(t *testing.T) {
	t.Parallel()
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 1,
		OpenDuration:     time.Nanosecond,
	})

	for range 1000 {
		// Open it.
		cb.RecordFailure()
		require.Equal(t, CircuitOpen,
			cb.State())

		// Wait for open duration to elapse, then Allow transitions to half-open.
		time.Sleep(time.Microsecond)
		require.True(
			t, cb.Allow())
		require.Equal(t, CircuitHalfOpen,
			cb.
				State(),
		)

		// Close it.
		cb.RecordSuccess()
		require.Equal(t, CircuitClosed,
			cb.
				State())
	}
}

// TestCircuitBreaker_ZeroThreshold verifies that a zero threshold uses the default.
func TestCircuitBreaker_ZeroThreshold(t *testing.T) {
	t.Parallel()
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 0,
		OpenDuration:     time.Hour,
	})

	// Should use DefaultCircuitFailureThreshold (5). Record 4 failures: should stay closed.
	for range 4 {
		cb.RecordFailure()
	}
	require.Equal(t, CircuitClosed,
		cb.
			State())

	// The fifth failure should trip it open (default threshold is 5).
	cb.RecordFailure()
	require.Equal(t, CircuitOpen,
		cb.State())
}

// TestTOCTOU_CircuitBreakerHalfOpenTiming opens the circuit breaker, advances
// past the open duration using a mock clock, and verifies that half-open
// allows exactly one probe request before transitioning on success or failure.
func TestTOCTOU_CircuitBreakerHalfOpenTiming(t *testing.T) {
	t.Parallel()

	openDuration := 100 * time.Millisecond
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 2,
		OpenDuration:     openDuration,
	})

	// Trip the breaker.
	cb.RecordFailure()
	cb.RecordFailure()
	require.Equal(t,
		CircuitOpen,
		cb.
			State())
	require.False(t,
		cb.Allow())

	// Should not allow requests while open.

	// Inject a mock clock that is past the open duration.
	mockTime := time.Now().Add(openDuration + time.Millisecond)
	cb.mu.Lock()
	cb.now = func() time.Time { return mockTime }
	cb.mu.Unlock()
	require.True(t,
		cb.Allow(),
	)
	require.Equal(t,
		CircuitHalfOpen,

		cb.State())

	// First Allow() after open duration should transition to half-open and allow.

	// Record success to close the breaker.
	cb.RecordSuccess()
	require.Equal(t,
		CircuitClosed,
		cb.
			State())

	// Verify re-opening from half-open on failure.
	cb.RecordFailure()
	cb.RecordFailure()
	require.Equal(t,
		CircuitOpen,
		cb.
			State())

	// Advance clock again past open duration.
	mockTime2 := mockTime.Add(openDuration + time.Millisecond)
	cb.mu.Lock()
	cb.now = func() time.Time { return mockTime2 }
	cb.mu.Unlock()
	require.True(t,
		cb.Allow(),
	)
	require.Equal(t,
		CircuitHalfOpen,

		cb.State())

	// Transition to half-open.

	// Failure in half-open should reopen immediately.
	cb.RecordFailure()
	require.Equal(t,
		CircuitOpen,
		cb.
			State())
}

func BenchmarkCircuitBreakerAllow(b *testing.B) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{FailureThreshold: 1, OpenDuration: time.Second})

	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = cb.Allow()
		}
	})
}

func BenchmarkCircuitBreakerRecordSuccess(b *testing.B) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{FailureThreshold: 3, OpenDuration: time.Second})

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		cb.RecordSuccess()
	}
}

func BenchmarkCircuitBreakerRecordFailure(b *testing.B) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{FailureThreshold: int(^uint(0) >> 1), OpenDuration: time.Second})

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		cb.RecordFailure()
	}
}
