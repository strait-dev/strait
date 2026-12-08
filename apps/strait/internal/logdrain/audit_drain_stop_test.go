package logdrain

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hangingSIEM answers no request until the test ends.
func hangingSIEM(t *testing.T) (url string, requested <-chan struct{}) {
	t.Helper()
	got := make(chan struct{}, 8)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case got <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})
	return srv.URL, got
}

func TestDUR313_AuditDrainStopIsBoundedByItsBudget(t *testing.T) {
	t.Parallel()

	t.Run("DUR-313 a stop whose budget ends cuts the in-flight forward and ends the loop", func(t *testing.T) {
		t.Parallel()
		url, requested := hangingSIEM(t)
		drain := NewAuditSIEMDrain(url, "tok", 1, time.Hour)
		drain.Start(context.WithoutCancel(context.Background()))

		drain.Enqueue(domain.AuditEvent{ID: "ev-inflight"})
		select {
		case <-requested:
		case <-time.After(5 * time.Second):
			t.Fatal("the drain never sent the batch")
		}

		budget, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		drain.Stop(budget)

		assert.Less(t, time.Since(start), 2*time.Second, "Stop returns near its budget")
		select {
		case <-drain.done:
		default:
			t.Fatal("the run loop was still alive when Stop returned")
		}
		assert.Equal(t, 1, drain.DrainedFailureCount(), "the event that could not be sent is kept in the sub-DLQ")
	})

	t.Run("DUR-313 a stop with an already ended budget does not wait for the endpoint", func(t *testing.T) {
		t.Parallel()
		url, requested := hangingSIEM(t)
		drain := NewAuditSIEMDrain(url, "tok", 1, time.Hour)
		drain.Start(context.WithoutCancel(context.Background()))
		drain.Enqueue(domain.AuditEvent{ID: "ev-1"})
		<-requested

		budget, cancel := context.WithCancel(context.Background())
		cancel()
		start := time.Now()
		drain.Stop(budget)

		assert.Less(t, time.Since(start), 2*time.Second)
		select {
		case <-drain.done:
		default:
			t.Fatal("the run loop was still alive when Stop returned")
		}
	})

	t.Run("DUR-313 a stop on a healthy drain still delivers what is queued", func(t *testing.T) {
		t.Parallel()
		var got int
		recv := make(chan struct{}, 8)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			recv <- struct{}{}
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()
		drain := NewAuditSIEMDrain(srv.URL, "tok", 100, time.Hour)
		drain.Start(context.WithoutCancel(context.Background()))
		drain.Enqueue(domain.AuditEvent{ID: "ev-1"})

		drain.Stop(context.Background())

		select {
		case <-recv:
			got++
		default:
		}
		require.Equal(t, 1, got, "the queued event is sent before Stop returns")
		assert.Zero(t, drain.DrainedFailureCount())
	})
}
