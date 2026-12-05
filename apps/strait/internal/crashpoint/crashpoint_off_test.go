//go:build !crash

package crashpoint

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A normal build must never kill itself, even with kill points armed in the
// environment.
func TestHitIsANoOpInNormalBuilds(t *testing.T) {
	t.Setenv(EnvVar, "*=1")
	assert.False(t, Enabled)
	for _, name := range Names() {
		Hit(name)
	}
	Hit("not-a-kill-point")
}
