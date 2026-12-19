package access_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
)

// ACC-242: while the issuer's keys cannot be fetched, a key id that is not held yet says nothing about the token. It
// is the issuer's outage, which the caller is not counted for.
func TestACC242_AKeyPublishedDuringAnOutageIsUnavailable(t *testing.T) {
	t.Parallel()

	issuer := newTestIssuer(t)
	var mu sync.Mutex
	now := time.Now()
	keys := issuer.keySet(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	})
	_, err := keys.Key(t.Context(), "key-1")
	require.NoError(t, err)

	issuer.publish(t, "key-2")
	issuer.setDown(true)
	mu.Lock()
	now = now.Add(time.Minute)
	mu.Unlock()
	fetches := issuer.fetched()
	_, err = keys.Key(t.Context(), "key-2")
	require.Greater(t, issuer.fetched(), fetches, "the key set was asked for")
	require.ErrorIs(t, err, access.ErrUnavailable)
	require.NotErrorIs(t, err, access.ErrTokenInvalid)

	// The next request comes before the keys may be asked for again.
	fetches = issuer.fetched()
	_, err = keys.Key(t.Context(), "key-2")
	require.Equal(t, fetches, issuer.fetched(), "the key set was not asked for")
	require.ErrorIs(t, err, access.ErrUnavailable)

	_, err = keys.Key(t.Context(), "key-1")
	require.NoError(t, err, "a key that is held still answers")

	issuer.setDown(false)
	mu.Lock()
	now = now.Add(time.Minute)
	mu.Unlock()
	_, err = keys.Key(t.Context(), "key-2")
	require.NoError(t, err, "the issuer is back")
	_, err = keys.Key(t.Context(), "key-3")
	assert.ErrorIs(t, err, access.ErrTokenInvalid, "an id that the issuer does not publish")
}
