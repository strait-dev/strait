//go:build crash

package crash

import (
	"os"
	"testing"
)

// strictEnv makes known failures run and fail instead of skipping.
const strictEnv = "STRAIT_CRASH_STRICT"

// knownFailure skips a crash test that fails against today's engine because of
// a filed bug, unless STRAIT_CRASH_STRICT=1. Pull request runs skip them so an
// unrelated engine change is not red; pushes to v2 and the nightly run are
// strict, so every known miss stays visible until its bug is fixed. Remove the
// call in the pull request that fixes the bug.
func knownFailure(t *testing.T, bug string) {
	t.Helper()
	if os.Getenv(strictEnv) == "1" {
		return
	}
	t.Skipf("known failure against today's engine (%s); set %s=1 to run it", bug, strictEnv)
}
