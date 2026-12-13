//go:build !crash

package crashpoint

import (
	"testing"
)

// A normal build must never kill itself, even with kill points armed in the
// environment.
func TestHitIsANoOpInNormalBuilds(t *testing.T) {
	t.Setenv(EnvVar, "*=1")
	for _, name := range Names() {
		Hit(name)
	}
	Hit(Point("not-a-kill-point"))
}
