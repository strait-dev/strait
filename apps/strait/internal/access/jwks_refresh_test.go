package access_test

import (
	"context"
	"crypto/rsa"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/testutil/tasks"
)

// slowIssuer answers for a testIssuer without a network, after latency. It runs
// on the clock of the test's bubble.
type slowIssuer struct {
	*testIssuer

	latency time.Duration

	mu      sync.Mutex
	started []time.Time
	// panics is how many of the next fetches panic.
	panics int
}

func newSlowIssuer(t *testing.T, latency time.Duration) *slowIssuer {
	t.Helper()
	issuer := &testIssuer{keys: map[string]*rsa.PrivateKey{}}
	issuer.publish(t, "key-1")
	return &slowIssuer{testIssuer: issuer, latency: latency}
}

func (i *slowIssuer) RoundTrip(r *http.Request) (*http.Response, error) {
	i.mu.Lock()
	i.started = append(i.started, time.Now())
	panics := i.panics > 0
	i.panics = max(i.panics-1, 0)
	i.mu.Unlock()
	if panics {
		panic("transport is broken")
	}
	select {
	case <-time.After(i.latency):
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}
	answer := httptest.NewRecorder()
	i.serve(answer, r)
	return answer.Result(), nil
}

// starts is when each fetch began.
func (i *slowIssuer) starts() []time.Time {
	i.mu.Lock()
	defer i.mu.Unlock()
	return append([]time.Time(nil), i.started...)
}

func (i *slowIssuer) failNext(panics int) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.panics = panics
}

func (i *slowIssuer) slowKeySet() *access.KeySet {
	return access.NewKeySet("https://issuer.test/jwks", &http.Client{Transport: i}, nil)
}

// requireFirstKeys fetches the keys, which a new key set waits for.
func requireFirstKeys(t *testing.T, keys *access.KeySet) {
	t.Helper()
	_, err := keys.Key(t.Context(), "key-1")
	require.NoError(t, err)
}

func TestKeySet_RefreshBeforeTheKeysAreTooOld(t *testing.T) {
	t.Parallel()

	t.Run("ACC-201 a busy server never waits for the keys again", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			issuer := newSlowIssuer(t, 3*time.Second)
			keys := issuer.slowKeySet()
			requireFirstKeys(t, keys)

			for range 20 * 60 {
				time.Sleep(time.Second)
				asked := time.Now()
				_, err := keys.Key(t.Context(), "key-1")
				require.NoError(t, err)
				require.Zero(t, time.Since(asked), "a request waited for the issuer")
			}
			assert.Len(t, issuer.starts(), 5, "one fetch at the start and one for each time the keys aged")
		})
	})

	t.Run("ACC-201 a removed key stops when the refresh ends", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			issuer := newSlowIssuer(t, time.Second)
			keys := issuer.slowKeySet()
			requireFirstKeys(t, keys)
			issuer.publish(t, "key-2")

			time.Sleep(4 * time.Minute)
			_, err := keys.Key(t.Context(), "key-1")
			require.NoError(t, err, "the key is inside its age, and starts the refresh")
			time.Sleep(2 * time.Second)

			_, err = keys.Key(t.Context(), "key-1")
			require.ErrorIs(t, err, access.ErrTokenInvalid)
			_, err = keys.Key(t.Context(), "key-2")
			assert.NoError(t, err)
		})
	})
}

func TestKeySet_WaitEndsWithTheRequest(t *testing.T) {
	t.Parallel()

	t.Run("ACC-202 a request stops waiting when its context ends and the fetch goes on", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			issuer := newSlowIssuer(t, 3*time.Second)
			keys := issuer.slowKeySet()
			requireFirstKeys(t, keys)
			time.Sleep(10 * time.Minute)
			idle := time.Now()

			var gaveUp, waited error
			var gaveUpAfter, waitedFor time.Duration
			wg := tasks.New(t)
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				_, gaveUp = keys.Key(ctx, "key-1")
				gaveUpAfter = time.Since(idle)
			})
			wg.Go(func() {
				_, waited = keys.Key(t.Context(), "key-1")
				waitedFor = time.Since(idle)
			})
			wg.Wait()

			require.ErrorIs(t, gaveUp, access.ErrUnavailable)
			require.ErrorIs(t, gaveUp, context.DeadlineExceeded)
			assert.Equal(t, time.Second, gaveUpAfter)
			require.NoError(t, waited)
			assert.Equal(t, 3*time.Second, waitedFor, "keys past their age are not used while the issuer answers")
			assert.Len(t, issuer.starts(), 2, "both requests wait for one fetch")
		})
	})
}

func TestKeySet_RefreshFails(t *testing.T) {
	t.Parallel()

	t.Run("ACC-203 failed refreshes are spaced and do not put off the fetch that is due", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			issuer := newSlowIssuer(t, 0)
			keys := issuer.slowKeySet()
			requireFirstKeys(t, keys)
			issuer.setDown(true)
			issuer.publish(t, "key-2")
			for range 299 {
				time.Sleep(time.Second)
				_, err := keys.Key(t.Context(), "key-1")
				require.NoError(t, err)
			}
			synctest.Wait()
			starts := issuer.starts()
			require.Len(t, starts, 6, "one fetch at the start and five refreshes that failed")
			for i := 2; i < len(starts); i++ {
				assert.GreaterOrEqual(t, starts[i].Sub(starts[i-1]), 10*time.Second)
			}

			// The issuer is back when the keys reach their age.
			issuer.setDown(false)
			time.Sleep(time.Second)
			_, err := keys.Key(t.Context(), "key-1")
			assert.ErrorIs(t, err, access.ErrTokenInvalid, "a key the issuer removed is used past its age")
		})
	})

	t.Run("ACC-203 a refresh that panics leaves the keys in use and the next one works", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			issuer := newSlowIssuer(t, 0)
			keys := issuer.slowKeySet()
			requireFirstKeys(t, keys)
			issuer.failNext(1)

			time.Sleep(4 * time.Minute)
			_, err := keys.Key(t.Context(), "key-1")
			require.NoError(t, err)
			synctest.Wait()
			time.Sleep(10 * time.Second)
			_, err = keys.Key(t.Context(), "key-1")
			require.NoError(t, err)
			synctest.Wait()

			time.Sleep(4*time.Minute - time.Second)
			_, err = keys.Key(t.Context(), "key-1")
			require.NoError(t, err)
			assert.Len(t, issuer.starts(), 3, "the third fetch filled the keys again")
		})
	})

	t.Run("ACC-203 a panic reaches no request that waits", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			issuer := newSlowIssuer(t, 0)
			issuer.failNext(1)

			_, err := issuer.slowKeySet().Key(t.Context(), "key-1")

			assert.ErrorIs(t, err, access.ErrUnavailable)
		})
	})
}
