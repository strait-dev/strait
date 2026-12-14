package cache

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

// A caller that gives up must not fail the callers that joined its load.
func TestAbandonedLoadIsStartedAgain_EVT342(t *testing.T) {
	t.Parallel()

	read := func(ctx context.Context) (string, error) {
		select {
		case <-time.After(time.Second):
			return "loaded", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	for name, get := range map[string]func(*Tier[string, string], context.Context) (string, error){
		"a consistent read": func(tier *Tier[string, string], ctx context.Context) (string, error) {
			return tier.GetConsistent(ctx, "k", 0, func(ctx context.Context, _ string) (string, error) { return read(ctx) })
		},
		"a versioned read": func(tier *Tier[string, string], ctx context.Context) (string, error) {
			got, err := tier.GetConsistentVersioned(ctx, "k", 0, func(ctx context.Context, _ string) (Versioned[string], error) {
				value, err := read(ctx)
				return Versioned[string]{Value: value, Version: 1}, err
			})
			return got.Value, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				tier := NewTier[string, string](TierConfig[string, string]{Name: "abandoned", L2: newFakeL2[string, string](), DisableL1: true, TTL: time.Minute})
				leaving, leave := context.WithCancel(t.Context())
				wg := tasks.New(t)
				var leaderErr error
				wg.Go(func() { _, leaderErr = get(tier, leaving) })
				synctest.Wait()
				const followers = 8
				errs, values := make([]error, followers), make([]string, followers)
				for i := range followers {
					wg.Go(func() { values[i], errs[i] = get(tier, t.Context()) })
				}
				synctest.Wait()

				leave()
				wg.Wait()

				require.ErrorIs(t, leaderErr, context.Canceled)
				for i := range followers {
					require.NoError(t, errs[i], "a caller that did not give up")
					assert.Equal(t, "loaded", values[i])
				}
			})
		})
	}

	t.Run("a load that fails by itself fails every caller once", func(t *testing.T) {
		t.Parallel()
		tier := NewTier[string, string](TierConfig[string, string]{Name: "failing", L2: newFakeL2[string, string](), DisableL1: true, TTL: time.Minute})
		loads := 0
		_, err := tier.GetConsistent(t.Context(), "k", 0, func(context.Context, string) (string, error) {
			loads++
			return "", errors.New("the source is down")
		})
		require.ErrorContains(t, err, "the source is down")
		assert.Equal(t, 1, loads)
	})
}
