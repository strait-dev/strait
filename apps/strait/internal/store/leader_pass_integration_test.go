//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A pass holds the session of its leader lock until it returns. Asking for a second one
// while holding the first can fill the lock pool with passes that all wait for each other
// (specs/lock-sessions), so it is refused: loudly in a test, with an error in production.
func TestLeaderPassTakesNoSecondLock(t *testing.T) {
	ctx := context.Background()
	q := store.New(testDB.Pool)
	const first, second int64 = 7_100_001, 7_100_002

	unreached := func(context.Context) error {
		assert.Fail(t, "the nested pass ran")
		return nil
	}

	t.Run("DB-101 a second lock panics in a test", func(t *testing.T) {
		_, err := q.RunWithAdvisoryLock(ctx, first, func(pass context.Context) error {
			assert.Panics(t, func() { _, _ = q.RunWithAdvisoryLock(pass, second, unreached) })
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("DB-101 a second lock is an error in production", func(t *testing.T) {
		store.RefuseNestedLeaderLockQuietly(t)
		for name, lockID := range map[string]int64{"another lock": second, "the same lock": first} {
			acquired, err := q.RunWithAdvisoryLock(ctx, first, func(pass context.Context) error {
				// A context derived from the pass's is still the pass.
				derived := context.WithoutCancel(pass)
				acquired, err := q.RunWithAdvisoryLock(derived, lockID, unreached)
				assert.False(t, acquired, name)
				assert.ErrorIs(t, err, store.ErrNestedLeaderLock, name)
				return nil
			})
			require.NoError(t, err, name)
			require.True(t, acquired, name)
		}
	})

	t.Run("DB-101 work that outlives its pass may take a lock", func(t *testing.T) {
		escaped := make(chan context.Context, 1)
		_, err := q.RunWithAdvisoryLock(ctx, first, func(pass context.Context) error {
			escaped <- context.WithoutCancel(pass)
			return nil
		})
		require.NoError(t, err)
		outlived := <-escaped

		acquired, err := q.RunWithAdvisoryLock(outlived, second, func(context.Context) error { return nil })
		require.NoError(t, err)
		assert.True(t, acquired)
	})
}
