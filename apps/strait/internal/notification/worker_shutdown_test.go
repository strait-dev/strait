package notification

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// shutdownStore serves one claimed delivery and records how it was finished.
type shutdownStore struct {
	stubNotificationStore

	mu       sync.Mutex
	pending  []domain.NotificationDelivery
	claims   atomic.Int32
	panicOn  int32
	finished chan domain.NotificationDelivery
	finishOK atomic.Bool // the context of the update had not ended
}

func (s *shutdownStore) ClaimPendingNotificationDeliveries(ctx context.Context, _ store.NotificationRoom, _ time.Duration) ([]domain.NotificationDelivery, error) {
	n := s.claims.Add(1)
	if s.panicOn > 0 && n == s.panicOn {
		panic("claim panicked")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.pending
	s.pending = nil
	return out, nil
}

func (s *shutdownStore) GetNotificationChannel(_ context.Context, id, projectID string) (*domain.NotificationChannel, error) {
	return &domain.NotificationChannel{ID: id, ProjectID: projectID, ChannelType: "blocking", Enabled: true}, nil
}

func (s *shutdownStore) UpdateClaimedNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) (bool, error) {
	s.finishOK.Store(ctx.Err() == nil)
	s.finished <- *d
	return true, nil
}

// blockingSender holds a send open until released.
type blockingSender struct {
	entered chan struct{}
	release chan struct{}
	ctxEnd  atomic.Bool
}

func (b *blockingSender) Send(ctx context.Context, _ *domain.NotificationChannel, _ *domain.NotificationDelivery) error {
	close(b.entered)
	<-b.release
	b.ctxEnd.Store(ctx.Err() != nil)
	return nil
}

// DUR-304: a notification that was being sent when the shutdown began is still
// recorded, the worker's Stop waits for it, and a panic in one pass does not end
// the polling loop.
func TestDUR304_NotificationWorkerShutdown(t *testing.T) {
	t.Parallel()

	t.Run("DUR-304 a send in flight finishes and records its result after the shutdown signal", func(t *testing.T) {
		t.Parallel()
		st := &shutdownStore{
			pending:  []domain.NotificationDelivery{{ID: "d1", ChannelID: "c1", ProjectID: "p1", MaxAttempts: 3}},
			finished: make(chan domain.NotificationDelivery, 1),
		}
		w := NewWorker(st, &http.Client{}, httputil.Strict())
		w.grace = 5 * time.Second
		sender := &blockingSender{entered: make(chan struct{}), release: make(chan struct{})}
		w.RegisterSender("blocking", sender)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		w.Start(ctx)
		<-sender.entered
		cancel()

		stopped := make(chan struct{})
		go func() {
			w.Stop()
			close(stopped)
		}()
		select {
		case <-stopped:
			t.Fatal("Stop returned while a send was still in flight")
		case <-time.After(200 * time.Millisecond):
		}

		close(sender.release)
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("Stop did not return after the send finished")
		}

		got := <-st.finished
		assert.Equal(t, "delivered", got.Status)
		assert.True(t, st.finishOK.Load(), "the result is recorded on a context the shutdown did not end")
		assert.False(t, sender.ctxEnd.Load(), "the send itself is not cut off by the shutdown signal")
	})

	t.Run("DUR-304 a send that outlives the grace is cut off", func(t *testing.T) {
		t.Parallel()
		st := &shutdownStore{
			pending:  []domain.NotificationDelivery{{ID: "d1", ChannelID: "c1", ProjectID: "p1", MaxAttempts: 3}},
			finished: make(chan domain.NotificationDelivery, 1),
		}
		w := NewWorker(st, &http.Client{}, httputil.Strict())
		w.grace = 50 * time.Millisecond
		sender := &ctxSender{entered: make(chan struct{})}
		w.RegisterSender("blocking", sender)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		w.Start(ctx)
		<-sender.entered
		cancel()

		stopped := make(chan struct{})
		go func() {
			w.Stop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("Stop is still waiting on a send that ignores the grace")
		}
	})

	t.Run("DUR-304 a panic in one pass does not end the loop", func(t *testing.T) {
		t.Parallel()
		st := &shutdownStore{panicOn: 1, finished: make(chan domain.NotificationDelivery, 1)}
		w := NewWorker(st, &http.Client{}, httputil.Strict())
		w.interval = 10 * time.Millisecond

		w.Start(t.Context())
		defer w.Stop()

		require.Eventually(t, func() bool { return st.claims.Load() >= 3 }, 5*time.Second, 5*time.Millisecond,
			"the loop keeps polling after the pass that panicked")
	})
}

// ctxSender blocks until the context it is given ends.
type ctxSender struct{ entered chan struct{} }

func (c *ctxSender) Send(ctx context.Context, _ *domain.NotificationChannel, _ *domain.NotificationDelivery) error {
	close(c.entered)
	<-ctx.Done()
	return ctx.Err()
}
