//go:build integration

package journey

import (
	"fmt"
	"os"
	"testing"

	"strait/internal/testutil/stack"
)

// containerScopeEnv names the scope the shared Postgres and Redis containers
// are keyed by (see internal/testutil).
const containerScopeEnv = "STRAIT_TEST_CONTAINER_SCOPE"

// TestMain gives this test binary its own Postgres and Redis containers, as the
// crash harness does: the shared containers are keyed by the module path, and a
// stack whose containers another go test process removes loses its database. It
// removes the binary the stack built once every journey ran.
func TestMain(m *testing.M) {
	if os.Getenv(containerScopeEnv) == "" {
		if err := os.Setenv(containerScopeEnv, fmt.Sprintf("journey-%d-%s", os.Getpid(), stack.RandomHex(4))); err != nil {
			fmt.Fprintf(os.Stderr, "journey: set %s: %v\n", containerScopeEnv, err)
			os.Exit(1)
		}
	}
	code := m.Run()
	stack.RemoveBuiltBinaries()
	os.Exit(code)
}
