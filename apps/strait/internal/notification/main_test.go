//go:build !integration

package notification

import (
	"testing"

	"strait/internal/testutil/leakcheck"

	"go.uber.org/goleak"
)

// TestMain fails the package when a goroutine it started outlives its tests.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m, leakcheck.Options()...)
}
