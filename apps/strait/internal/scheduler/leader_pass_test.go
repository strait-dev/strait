package scheduler

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type grantingLocker struct{}

func (grantingLocker) TryAdvisoryLock(context.Context, int64) (bool, error) { return true, nil }
func (grantingLocker) ReleaseAdvisoryLock(context.Context, int64) error     { return nil }

// A locker without pinned sessions, such as a fake, is held to the same rule, so a test of
// a loop catches a pass that nests its lock.
func TestLeaderPassOfAnyLockerTakesNoSecondLock(t *testing.T) {
	t.Parallel()
	t.Run("DB-101 a second lock inside a pass panics in a test", func(t *testing.T) {
		t.Parallel()
		_, err := runWithOptionalAdvisoryLock(t.Context(), grantingLocker{}, 1, func(pass context.Context) error {
			assert.Panics(t, func() {
				_, _ = runWithOptionalAdvisoryLock(pass, grantingLocker{}, 2, func(context.Context) error { return nil })
			})
			return nil
		})
		require.NoError(t, err)
	})
}
