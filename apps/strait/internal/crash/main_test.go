//go:build crash

package crash

import (
	"os"
	"testing"
)

// TestMain removes the binaries the harness built into temporary directories
// once every test ran, so repeated runs do not fill the disk.
func TestMain(m *testing.M) {
	code := m.Run()
	removeBuiltBinaries()
	os.Exit(code)
}
