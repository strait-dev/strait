package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type shutdownRecorder struct {
	calls       []string
	shutdownErr error
}

func (r *shutdownRecorder) EndStreams() { r.calls = append(r.calls, "end_streams") }
func (r *shutdownRecorder) Close()      { r.calls = append(r.calls, "close") }
func (r *shutdownRecorder) Shutdown(context.Context) error {
	r.calls = append(r.calls, "http_shutdown")
	return r.shutdownErr
}

// DUR-301: requests in flight finish before the API handler stops the audit
// drainer, the caches and the background pool they use.
func TestDUR301_APIShutdownDrainsRequestsBeforeClosingTheHandler(t *testing.T) {
	t.Parallel()

	t.Run("DUR-301 streams end, the HTTP server drains, then the handler closes", func(t *testing.T) {
		t.Parallel()
		rec := &shutdownRecorder{}

		require.NoError(t, shutdownAPIServer(rec, rec, time.Second))

		assert.Equal(t, []string{"end_streams", "http_shutdown", "close"}, rec.calls)
	})

	t.Run("DUR-301 the handler stays open when the drain times out with requests in flight", func(t *testing.T) {
		t.Parallel()
		rec := &shutdownRecorder{shutdownErr: context.DeadlineExceeded}

		err := shutdownAPIServer(rec, rec, time.Second)

		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, []string{"end_streams", "http_shutdown"}, rec.calls)
	})
}
