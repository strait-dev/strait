package health

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// CriticalChecker wraps a Checker and marks it as critical or non-critical.
// When a non-critical checker fails, the registry reports "degraded" instead of "down".
type CriticalChecker struct {
	Checker

	Critical bool
}

// IsCritical returns whether the checker is critical (causes "down" on failure).
func IsCritical(c Checker) bool {
	if cc, ok := c.(*CriticalChecker); ok {
		return cc.Critical
	}
	return true // default: all checkers are critical
}

// NewCriticalChecker wraps a check function with a criticality flag.
func NewCriticalChecker(name string, critical bool, fn func(ctx context.Context) error) Checker {
	return &CriticalChecker{
		Checker:  NewChecker(name, fn),
		Critical: critical,
	}
}

type PoolStats interface {
	Available() int
	ActiveCount() int
}

// NewPoolChecker reports degraded while every executor slot is busy. A busy
// node still serves the API, so it stays in rotation.
func NewPoolChecker(pool PoolStats) Checker {
	return NewCriticalChecker("worker_pool", false, func(_ context.Context) error {
		if pool.Available() <= 0 && pool.ActiveCount() > 0 {
			return fmt.Errorf("worker pool exhausted: %d active, 0 available", pool.ActiveCount())
		}
		return nil
	})
}

func NewMigrationChecker(current uint, dirty bool, err error) Checker {
	return NewChecker("migrations", func(_ context.Context) error {
		if err != nil {
			return fmt.Errorf("migration status unknown: %w", err)
		}
		if dirty {
			return fmt.Errorf("migration %d is dirty", current)
		}
		return nil
	})
}

func NewSchedulerChecker(lastTickFn func() time.Time, maxAge time.Duration) Checker {
	return newSchedulerChecker(lastTickFn, maxAge, time.Now)
}

func newSchedulerChecker(lastTickFn func() time.Time, maxAge time.Duration, nowFn func() time.Time) Checker {
	return NewChecker("scheduler", func(_ context.Context) error {
		lastTick := lastTickFn()
		if lastTick.IsZero() {
			return errors.New("scheduler tick unavailable")
		}
		if nowFn().Sub(lastTick) > maxAge {
			return fmt.Errorf("scheduler stale: last tick at %s exceeds max age %s", lastTick.UTC().Format(time.RFC3339), maxAge)
		}
		return nil
	})
}

// RedisPinger is the subset of redis.Client needed for the health check.
type RedisPinger interface {
	Ping(ctx context.Context) error
}

// NewRedisChecker reports degraded when Redis does not answer. Every node
// shares one Redis and serves without it, so a failure here must not take the
// nodes out of rotation together.
func NewRedisChecker(pinger RedisPinger) Checker {
	return NewCriticalChecker("redis", false, func(ctx context.Context) error {
		if err := pinger.Ping(ctx); err != nil {
			return fmt.Errorf("redis ping failed: %w", err)
		}
		return nil
	})
}

// NewQueueDepthChecker reports degraded while the backlog is over threshold.
// The backlog is the same for every node, so it never decides readiness.
// depthFn may stop counting past threshold.
func NewQueueDepthChecker(depthFn func(ctx context.Context) (int64, error), threshold int64) Checker {
	return NewCriticalChecker("queue_depth", false, func(ctx context.Context) error {
		depth, err := depthFn(ctx)
		if err != nil {
			return fmt.Errorf("queue depth check failed: %w", err)
		}
		if depth > threshold {
			return fmt.Errorf("queue depth exceeds threshold %d", threshold)
		}
		return nil
	})
}
