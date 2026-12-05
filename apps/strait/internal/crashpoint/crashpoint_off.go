//go:build !crash

package crashpoint

// Enabled reports whether this binary was built with -tags crash.
const Enabled = false

// Hit does nothing in a normal build.
func Hit(string) {}
