//go:build crash

package crash

import (
	"fmt"
	"os"
	"testing"

	"strait/internal/testutil/stack"
)

// containerScopeEnv names the scope the shared Postgres and Redis containers
// are keyed by (see internal/testutil).
const containerScopeEnv = "STRAIT_TEST_CONTAINER_SCOPE"

// prebuildEnv set to "1" makes the test binary build the clock binary and run
// no test, so that the crash cache job of CI keeps its compile.
const prebuildEnv = "STRAIT_CRASH_PREBUILD"

// TestMain gives this test binary its own Postgres and Redis containers and
// removes the binaries the harness built into temporary directories once
// every test ran, so repeated runs do not fill the disk.
//
// The shared containers are keyed by the module path, so every go test process
// in a checkout reuses one pair, and the process that created them owns them:
// when it exits, its cleanup removes the containers under any process still
// using them, and a stack then loses its database mid-test. Two crash runs
// also share one Redis database and flush it when a stack stops. A scope
// per process avoids both. A scope set by the caller is kept.
func TestMain(m *testing.M) {
	if os.Getenv(prebuildEnv) == "1" {
		_, err := stack.BuildClockBinary("strait/cmd/strait")
		removeBuiltBinaries()
		if err != nil {
			fmt.Fprintf(os.Stderr, "crash harness: %v\n", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	if os.Getenv(containerScopeEnv) == "" {
		if err := os.Setenv(containerScopeEnv, fmt.Sprintf("crash-%d-%s", os.Getpid(), randomHex(4))); err != nil {
			fmt.Fprintf(os.Stderr, "crash harness: set %s: %v\n", containerScopeEnv, err)
			os.Exit(1)
		}
	}
	code := m.Run()
	removeBuiltBinaries()
	os.Exit(code)
}
