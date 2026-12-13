package notification

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// The worker already went on after a panic, but its log line named only the
// panic, so nobody could tell which delivery code raised it.
//
//nolint:paralleltest // changes the default logger and looks for every goroutine
func TestDUR400_ANotificationPanicIsLoggedWithItsStack(t *testing.T) {
	t.Run("DUR-400 the log names where the pass panicked, and Stop leaves no goroutine", func(t *testing.T) {
		var logs bytes.Buffer
		orig := slog.Default()
		t.Cleanup(func() { slog.SetDefault(orig) })
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
		before := goleak.IgnoreCurrent()

		st := &shutdownStore{panicOn: 1, finished: make(chan domain.NotificationDelivery, 1)}
		w := NewWorker(st, http.DefaultClient, httputil.Strict())
		w.interval = time.Millisecond
		w.Start(context.Background())
		require.Eventually(t, func() bool { return st.claims.Load() >= 2 }, 2*time.Second, time.Millisecond,
			"the loop polls after the pass that panicked")
		w.Stop()

		goleak.VerifyNone(t, before)
		// Stop waited for the loop, so nothing writes to the buffer now.
		assert.Contains(t, logs.String(), "claim panicked")
		assert.Contains(t, logs.String(), "worker_shutdown_test.go", "the stack names the code that panicked")
	})
}
