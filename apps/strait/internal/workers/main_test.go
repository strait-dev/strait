//go:build !integration

package workers

import (
	"testing"

	"go.uber.org/goleak"

	"strait/internal/testutil/leakcheck"
)

// TestMain fails the package when a goroutine it started outlives its tests.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m, leakcheck.Options(
		// Tests that build a go-redis client against a fake do not close it; the
		// client's maintenance loop lives until it is closed.
		goleak.IgnoreAnyFunction("github.com/redis/go-redis/v9/maintnotifications.(*CircuitBreakerManager).cleanupLoop"),
	)...)
}
