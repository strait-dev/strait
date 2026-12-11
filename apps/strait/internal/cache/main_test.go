//go:build !integration

package cache

import (
	"testing"

	"go.uber.org/goleak"

	"strait/internal/testutil/leakcheck"
)

// TestMain fails the package when a goroutine it started outlives its tests.
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m, leakcheck.Options(
		// Many tests build a Tier and let it go without Stop; Stop is what ends
		// the otter cleanup goroutine, and the tests of Stop cover that.
		goleak.IgnoreAnyFunction("github.com/maypok86/otter/v2.periodicCleanUp[...]"),
	)...)
}
