//go:build integration

package telemetry

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newSentryAgainst(t *testing.T, handler http.HandlerFunc) (*sentry.Client, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		handler(w, r)
	}))
	t.Cleanup(srv.Close)

	dsn := "http://publickey@" + strings.TrimPrefix(srv.URL, "http://") + "/1"
	opts := SentryClientOptions(SentryConfig{DSN: dsn, Environment: "test"}, 0)
	client, err := sentry.NewClient(opts)
	require.NoError(t, err)
	return client, &hits
}

func TestOBS039_SentryRateLimitedOrHangingNeverBlocksCapture(t *testing.T) {
	t.Run("OBS-039 429 from sentry does not slow capture and later events are held back", func(t *testing.T) {
		client, hits := newSentryAgainst(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", "60")
			w.WriteHeader(http.StatusTooManyRequests)
		})

		started := time.Now()
		for range 200 {
			client.CaptureException(errors.New("boom"), nil, nil)
		}
		assert.Less(t, time.Since(started), time.Second, "captures return without waiting for the network")
		client.Flush(2 * time.Second)
		assert.LessOrEqual(t, hits.Load(), int64(5), "after a 429 the SDK stops sending until Retry-After passes")
	})

	t.Run("OBS-039 a hanging sentry is abandoned at the flush limit", func(t *testing.T) {
		release := make(chan struct{})
		client, _ := newSentryAgainst(t, func(http.ResponseWriter, *http.Request) {
			select {
			case <-release:
			case <-time.After(30 * time.Second):
			}
		})
		t.Cleanup(func() { close(release) })

		started := time.Now()
		for range 100 {
			client.CaptureException(errors.New("boom"), nil, nil)
		}
		captured := time.Since(started)
		assert.Less(t, captured, time.Second, "captures never wait for sentry")

		flushStarted := time.Now()
		ok := client.Flush(500 * time.Millisecond)
		assert.False(t, ok, "the flush gives up instead of waiting for the hung request")
		assert.Less(t, time.Since(flushStarted), 3*time.Second)
	})

	t.Run("OBS-039 the upload has its own timeout", func(t *testing.T) {
		opts := SentryClientOptions(SentryConfig{DSN: "https://k@o0.ingest.sentry.io/0"}, 0)
		require.NotNil(t, opts.HTTPClient)
		assert.Equal(t, sentryHTTPTimeout, opts.HTTPClient.Timeout)
		assert.LessOrEqual(t, sentryFlushTimeout, 5*time.Second, "shutdown flush is bounded")
	})
}
