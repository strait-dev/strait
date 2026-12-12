//go:build crash

package crash

import (
	"os"
	"testing"
)

// strictEnv makes known misses fail instead of only being logged.
const strictEnv = "STRAIT_CRASH_STRICT"

// strictMode reports whether known misses are asserted.
func strictMode() bool { return os.Getenv(strictEnv) == "1" }

// knownMiss reports whether a bar that the engine misses because of a filed
// bug should be asserted, which is only under STRAIT_CRASH_STRICT=1. Outside
// strict mode it logs the miss with its issue and returns false, so the caller
// skips that one assertion and every assertion after it still runs. It never
// skips the test: a met bar passes, and a missed known bar passes with the
// finding in the log. The release pull request and runs by hand are strict, so every
// known miss stays visible; remove the call in the pull request that fixes it.
func knownMiss(t *testing.T, bug string) bool {
	t.Helper()
	if strictMode() {
		return true
	}
	t.Logf("known miss against the engine (%s); set %s=1 to assert it", bug, strictEnv)
	return false
}
