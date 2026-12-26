package dispatch

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// callBody calls an endpoint that answers 200 with body.
func callBody(t *testing.T, body string, opts Options) (Result, error) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return Call(context.Background(), testHTTPTarget(srv.Client(), srv.URL), []byte(`{}`), opts)
}

// jsonStringOf returns a JSON string value exactly size bytes long.
func jsonStringOf(size int) string {
	return `"` + strings.Repeat("a", size-2) + `"`
}

func TestHTTPTargetResponseLimit(t *testing.T) {
	t.Parallel()

	t.Run("DISP-089 a body exactly at the limit is returned complete", func(t *testing.T) {
		t.Parallel()
		body := jsonStringOf(1_048_576)

		result, err := callBody(t, body, testOptions())

		require.NoError(t, err)
		assert.Len(t, result.Output, 1_048_576)
		assert.Equal(t, body, string(result.Output))
	})

	t.Run("DISP-090 one byte over the limit fails the call and returns nothing", func(t *testing.T) {
		t.Parallel()
		result, err := callBody(t, jsonStringOf(1_048_577), testOptions())

		require.ErrorIs(t, err, ErrResponseTooLarge)
		rejected := requireRejected(t, err)
		assert.Equal(t, http.StatusOK, rejected.Status)
		assert.False(t, rejected.Retryable())
		assert.Empty(t, result.Output)
	})
}

func TestHTTPTargetResultSchema(t *testing.T) {
	t.Parallel()

	schema := json.RawMessage(`{"type":"object","required":["total"],"properties":{"total":{"type":"integer"}}}`)

	t.Run("DISP-118 a 200 whose body the schema rejects is a bad result and is not returned", func(t *testing.T) {
		t.Parallel()
		opts := testOptions()
		opts.ResultSchema = schema

		result, err := callBody(t, `{"total":"body-value"}`, opts)

		require.ErrorIs(t, err, ErrBadResult)
		assert.Empty(t, result.Output)
		assert.Equal(t, http.StatusOK, result.StatusCode)
	})

	t.Run("DISP-118 a body the schema accepts is returned", func(t *testing.T) {
		t.Parallel()
		opts := testOptions()
		opts.ResultSchema = schema

		result, err := callBody(t, `{"total":3}`, opts)

		require.NoError(t, err)
		assert.JSONEq(t, `{"total":3}`, string(result.Output))
	})

	t.Run("DISP-118 an empty body has no result to check", func(t *testing.T) {
		t.Parallel()
		opts := testOptions()
		opts.ResultSchema = schema

		result, err := callBody(t, "", opts)

		require.NoError(t, err)
		assert.Empty(t, result.Output)
	})
}

// A client without a transport would send through net/http's default transport,
// which has no SSRF guard, so the target refuses it before a request is built.
//
//nolint:paralleltest,tparallel // the parent asserts after the subtests, so each must have finished
func TestHTTPTargetRefusesAClientWithoutATransport(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits.Add(1)
	}))
	t.Cleanup(srv.Close)

	for name, client := range map[string]*http.Client{
		"SEC-016 a nil client":               nil,
		"SEC-016 a client with no transport": {},
		"SEC-016 the default client":         http.DefaultClient,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Call(context.Background(), testHTTPTarget(client, srv.URL), []byte(`{}`), testOptions())

			var setup *SetupError
			require.ErrorAs(t, err, &setup)
			assert.True(t, setup.Permanent)
			require.ErrorIs(t, err, ErrNoHTTPTransport)
		})
	}
	assert.Zero(t, hits.Load(), "no request was sent")
}

// The guarded client removes the Location of a redirect itself, so a call made
// through it never needs a per-call copy of the client.
func TestNewHTTPClientRemovesRedirectLocation(t *testing.T) {
	t.Parallel()

	client := NewHTTPClient(HTTPClientConfig{AllowPrivateEndpoints: true})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "https://elsewhere.example/?token=redirect-secret")
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	resp, err := client.Get(srv.URL) //nolint:noctx // test against a local server
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })

	assert.Equal(t, http.StatusFound, resp.StatusCode)
	assert.Empty(t, resp.Header.Get("Location"))
}
