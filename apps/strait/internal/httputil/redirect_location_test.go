package httputil

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWithoutRedirectLocation(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "https://elsewhere.example/?token=secret")
		w.Header().Set("X-Other", "kept")
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusCreated)
		case "/bad":
			w.WriteHeader(http.StatusBadRequest)
		default:
			w.WriteHeader(http.StatusFound)
		}
	}))
	t.Cleanup(srv.Close)

	client := &http.Client{
		Transport:     WithoutRedirectLocation(NewExternalTransport(AllowPrivate(true))),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	get := func(t *testing.T, path string) *http.Response {
		t.Helper()
		resp, err := client.Get(srv.URL + path) //nolint:noctx // test against a local server
		require.NoError(t, err)
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}

	t.Run("SEC-016 a redirect answers without its destination", func(t *testing.T) {
		t.Parallel()

		resp := get(t, "/redirect")

		assert.Equal(t, http.StatusFound, resp.StatusCode)
		assert.Empty(t, resp.Header.Get("Location"))
		assert.Equal(t, "kept", resp.Header.Get("X-Other"))
	})

	t.Run("SEC-016 a Location that does not parse never reaches an error", func(t *testing.T) {
		t.Parallel()

		bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "http://[redirect-secret")
			w.WriteHeader(http.StatusFound)
		}))
		t.Cleanup(bad.Close)

		resp, err := client.Get(bad.URL) //nolint:noctx // test against a local server
		require.NoError(t, err)
		_ = resp.Body.Close()
	})

	t.Run("SEC-016 an answer that is not a redirect keeps its headers", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, "https://elsewhere.example/?token=secret", get(t, "/ok").Header.Get("Location"))
		assert.Equal(t, "https://elsewhere.example/?token=secret", get(t, "/bad").Header.Get("Location"))
	})

	t.Run("SEC-016 the wrapper hands back the guarded transport", func(t *testing.T) {
		t.Parallel()

		base := NewExternalTransport(Strict())

		unwrapper, ok := WithoutRedirectLocation(base).(interface{ Unwrap() http.RoundTripper })

		require.True(t, ok)
		assert.Same(t, base, unwrapper.Unwrap())
	})
}
