//go:build !integration

package projects_test

import (
	"testing"

	"go.uber.org/goleak"

	"strait/internal/testutil/leakcheck"
)

// TestMain fails the package when a goroutine it started outlives its tests.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m, leakcheck.Options()...)
}
