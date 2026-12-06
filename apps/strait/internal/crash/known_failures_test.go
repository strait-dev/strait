//go:build crash

package crash

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
)

// strictEnv makes known failures run and fail instead of skipping.
const strictEnv = "STRAIT_CRASH_STRICT"

// strictMode reports whether known failures are asserted.
func strictMode() bool { return os.Getenv(strictEnv) == "1" }

// knownFailure skips a crash test that fails against the engine because of a
// filed bug, unless STRAIT_CRASH_STRICT=1. Pull request runs skip them so an
// unrelated engine change is not red; pushes to v2 and the nightly run are
// strict, so every known miss stays visible until its bug is fixed. Remove the
// call in the pull request that fixes the bug.
//
// Call it first in a test or subtest whose every assertion depends on the bug.
// A test with other assertions after the one that misses uses knownMiss, which
// never skips.
func knownFailure(t *testing.T, bug string) {
	t.Helper()
	if strictMode() {
		return
	}
	t.Skipf("known failure against the engine (%s); set %s=1 to run it", bug, strictEnv)
}

// knownMiss reports whether a bar that the engine misses because of a filed
// bug should be asserted, which is only under STRAIT_CRASH_STRICT=1. Outside
// strict mode it logs the miss with its issue and returns false, so the caller
// skips that one assertion and every assertion after it still runs. It never
// skips the test: a met bar passes, and a missed known bar passes with the
// finding in the log.
func knownMiss(t *testing.T, bug string) bool {
	t.Helper()
	if strictMode() {
		return true
	}
	t.Logf("known miss against the engine (%s); set %s=1 to assert it", bug, strictEnv)
	return false
}

// crashedWithAttemptsLeft names the unfiled bug behind runs that end crashed
// at attempt 1 after their worker process is killed, although the job allows
// ten attempts: the reaper requeues a stale run only when its retry decision
// succeeds and crashes it otherwise.
const crashedWithAttemptsLeft = "unfiled: stale runs with attempts left end crashed"

// assertNoProblems asserts rep.Problems() is empty. Runs that finished without
// completing are the one problem a known bug may explain: when there are any
// and bug is not asserted (outside strict mode), they are logged with the bug
// and every other problem is still asserted.
func assertNoProblems(t *testing.T, rep Report, bug string) {
	t.Helper()
	if len(rep.NotCompleted) > 0 && !knownMiss(t, bug) {
		t.Logf("%d runs finished without completing (%s): %v", len(rep.NotCompleted), bug, rep.NotCompleted)
		rep.NotCompleted = nil
	}
	assert.Empty(t, rep.Problems(), rep.String())
}
