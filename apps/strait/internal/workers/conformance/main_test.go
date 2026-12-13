package conformance

import (
	"net/http"
	"os"
	"testing"

	"strait/internal/testutil/leakcheck"
)

// TestMain fails the package when a goroutine of a session outlives its test.
func TestMain(m *testing.M) {
	code := m.Run()
	http.DefaultClient.CloseIdleConnections()
	os.Exit(leakcheck.Verify(code))
}
