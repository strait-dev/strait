package dispatch

import (
	"sync"
	"time"
)

// CircuitBreaker is a thread-safe in-memory circuit breaker.
//
// State machine:
//
//	Closed → Open:     consecutive failures >= threshold
//	Open → HalfOpen:   after openDuration elapses
//	HalfOpen → Closed: a single success
//	HalfOpen → Open:   any failure
type CircuitBreaker struct {
	mu                  sync.RWMutex
	state               string
	consecutiveFailures int
	threshold           int
	openDuration        time.Duration
	openedAt            time.Time
	now                 func() time.Time
}

// Defaults for a breaker, and for the endpoint circuit that follows the same
// thresholds.
const (
	DefaultCircuitFailureThreshold = 5
	DefaultCircuitOpenDuration     = time.Minute
)

// The states State returns.
const (
	CircuitClosed   = "closed"
	CircuitOpen     = "open"
	CircuitHalfOpen = "half_open"
)

// CircuitBreakerConfig configures a breaker; zero fields use the defaults.
type CircuitBreakerConfig struct {
	FailureThreshold int
	OpenDuration     time.Duration
}

func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	threshold := cfg.FailureThreshold
	if threshold <= 0 {
		threshold = DefaultCircuitFailureThreshold
	}
	openDuration := cfg.OpenDuration
	if openDuration <= 0 {
		openDuration = DefaultCircuitOpenDuration
	}
	return &CircuitBreaker{
		state:        CircuitClosed,
		threshold:    threshold,
		openDuration: openDuration,
		now:          time.Now,
	}
}

func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case CircuitClosed:
		return true
	case CircuitOpen:
		if cb.now().Sub(cb.openedAt) >= cb.openDuration {
			cb.state = CircuitHalfOpen
			return true
		}
		return false
	case CircuitHalfOpen:
		return true
	default:
		return true
	}
}

func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.consecutiveFailures = 0
	if cb.state == CircuitHalfOpen {
		cb.state = CircuitClosed
	}
}

func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.consecutiveFailures++

	if cb.state == CircuitHalfOpen {
		cb.state = CircuitOpen
		cb.openedAt = cb.now()
		return
	}

	if cb.consecutiveFailures >= cb.threshold {
		cb.state = CircuitOpen
		cb.openedAt = cb.now()
	}
}

func (cb *CircuitBreaker) State() string {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state
}

func (cb *CircuitBreaker) ConsecutiveFailures() int {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.consecutiveFailures
}

func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.state = CircuitClosed
	cb.consecutiveFailures = 0
	cb.openedAt = time.Time{}
}
