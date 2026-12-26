//go:build !crash

package crashpoint

// Hit does nothing in a normal build.
func Hit(Point) {}
