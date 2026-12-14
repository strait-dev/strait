package access_test

import (
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/testutil/tasks"
)

func TestKeySet_Close(t *testing.T) {
	t.Parallel()

	t.Run("ACC-204 a closed key set fetches no more and keeps its keys until they are too old", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			issuer := newSlowIssuer(t, 0)
			keys := issuer.slowKeySet()
			requireFirstKeys(t, keys)

			keys.Close()
			keys.Close()

			_, err := keys.Key(t.Context(), "key-1")
			require.NoError(t, err)
			time.Sleep(2 * time.Hour)
			_, err = keys.Key(t.Context(), "key-1")
			require.ErrorIs(t, err, access.ErrUnavailable, "the caller gets an answer and does not wait")
			assert.Len(t, issuer.starts(), 1)
		})
	})

	t.Run("ACC-204 a fetch that ignores its cancel does not hold up Close for good", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			client := &http.Client{Transport: hangingTransport{release: release}}
			keys := access.NewKeySet("https://issuer.test/jwks", client, nil)
			var err error
			request := tasks.New(t)
			request.Go(func() { _, err = keys.Key(t.Context(), "key-1") })
			synctest.Wait()
			start := time.Now()

			keys.Close()

			assert.Equal(t, 6*time.Second, time.Since(start))
			close(release)
			request.Wait()
			assert.ErrorIs(t, err, access.ErrUnavailable)
		})
	})
}

// hangingTransport answers no request before release closes, whatever its context says.
type hangingTransport struct{ release <-chan struct{} }

func (h hangingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	<-h.release
	return nil, http.ErrHandlerTimeout
}
