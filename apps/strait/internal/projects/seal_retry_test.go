package projects_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/projects"
)

// timedKeys fails every call with one error, or hangs, and records when it was asked.
type timedKeys struct {
	crypto.KeyProvider

	cause error
	hang  bool
	asked []time.Time
}

func (k *timedKeys) NewDataKey(ctx context.Context, _ crypto.KeyScope) (crypto.DataKey, error) {
	k.asked = append(k.asked, time.Now())
	if k.hang {
		<-ctx.Done()
		return crypto.DataKey{}, ctx.Err()
	}
	return crypto.DataKey{}, k.cause
}

// TestPROJ061_WhenAKeyStoreIsAskedAgain holds the attempts of the default policy, the bounds of the
// waits between them, and which failures are worth another one.
func TestPROJ061_WhenAKeyStoreIsAskedAgain(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		cause    error
		attempts int
	}{
		{"a throttled key store is asked four times", crypto.ErrKeyStoreThrottled, 4},
		{"an unavailable one too", crypto.ErrKeyStoreUnavailable, 4},
		{"a timeout is final", crypto.ErrKeyStoreTimeout, 1},
		{"a disabled key is final", crypto.ErrKeyDisabled, 1},
		{"any other error is final", errors.New("denied"), 1},
	} {
		t.Run("PROJ-061 "+test.name, func(t *testing.T) {
			t.Parallel()
			local := newLocalKeys(t)
			for range 50 {
				synctest.Test(t, func(t *testing.T) {
					keys := &timedKeys{KeyProvider: local, cause: test.cause}
					_, err := projects.NewSealer(keys).Seal(t.Context(), sealScope, []byte("v"))
					require.ErrorIs(t, err, projects.ErrSealUnavailable)
					require.ErrorIs(t, err, test.cause)
					require.Len(t, keys.asked, test.attempts)
					// 100, 200 and 400 ms, each with a fifth more or less.
					for i, wait := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond}[:test.attempts-1] {
						took := keys.asked[i+1].Sub(keys.asked[i])
						require.GreaterOrEqual(t, took, wait*8/10)
						require.LessOrEqual(t, took, wait*12/10)
					}
				})
			}
		})
	}

	t.Run("PROJ-061 the wait stops growing at its maximum", func(t *testing.T) {
		t.Parallel()
		local := newLocalKeys(t)
		synctest.Test(t, func(t *testing.T) {
			keys := &timedKeys{KeyProvider: local, cause: crypto.ErrKeyStoreThrottled}
			_, err := projects.NewSealer(keys, projects.WithKeyRetry(6, 100*time.Millisecond, 300*time.Millisecond)).
				Seal(t.Context(), sealScope, []byte("v"))
			require.Error(t, err)
			require.Len(t, keys.asked, 6)
			for i := 2; i < 5; i++ {
				took := keys.asked[i+1].Sub(keys.asked[i])
				assert.GreaterOrEqual(t, took, 240*time.Millisecond)
				assert.LessOrEqual(t, took, 360*time.Millisecond)
			}
		})
	})

	t.Run("PROJ-061 each attempt has three seconds", func(t *testing.T) {
		t.Parallel()
		local := newLocalKeys(t)
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			_, err := projects.NewSealer(&timedKeys{KeyProvider: local, hang: true}).Seal(t.Context(), sealScope, []byte("v"))
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Equal(t, 3*time.Second, time.Since(start))
		})
	})
}
