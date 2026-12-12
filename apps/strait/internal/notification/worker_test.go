package notification

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/store"
)

// stubNotificationStore implements store.NotificationStore with no-ops.
type stubNotificationStore struct{}

func (s *stubNotificationStore) CreateNotificationChannel(_ context.Context, _ *domain.NotificationChannel) error {
	return nil
}

func (s *stubNotificationStore) GetNotificationChannel(_ context.Context, _, _ string) (*domain.NotificationChannel, error) {
	return nil, store.ErrNotificationChannelNotFound
}

func (s *stubNotificationStore) ListNotificationChannelsScoped(_ context.Context, _ store.TenantScope) ([]domain.NotificationChannel, error) {
	return nil, nil
}

func (s *stubNotificationStore) ListEnabledNotificationChannels(_ context.Context, _ string) ([]domain.NotificationChannel, error) {
	return nil, nil
}

func (s *stubNotificationStore) UpdateNotificationChannelScoped(_ context.Context, _ store.TenantScope, _ *domain.NotificationChannel) error {
	return nil
}

func (s *stubNotificationStore) DeleteNotificationChannelScoped(_ context.Context, _ store.TenantScope, _ string) error {
	return nil
}

func (s *stubNotificationStore) CreateNotificationDelivery(_ context.Context, _ *domain.NotificationDelivery) error {
	return nil
}

func (s *stubNotificationStore) ClaimPendingNotificationDeliveries(_ context.Context, _ store.NotificationRoom, _ time.Duration) ([]domain.NotificationDelivery, error) {
	return nil, nil
}

func (s *stubNotificationStore) UpdateClaimedNotificationDelivery(_ context.Context, _ *domain.NotificationDelivery) (bool, error) {
	return false, nil
}

func (s *stubNotificationStore) ListNotificationDeliveriesScoped(_ context.Context, _ store.TenantScope, _ int, _ *domain.PageCursor) ([]domain.NotificationDelivery, error) {
	return nil, nil
}

func TestWorker_StopTwice_NoPanic(t *testing.T) {
	t.Parallel()
	w := NewWorker(&stubNotificationStore{}, &http.Client{}, httputil.Strict())
	w.Start(t.Context())
	w.Stop()
	w.Stop() // must not panic
}

func TestWorker_StopBeforeStart_NoPanic(t *testing.T) {
	t.Parallel()
	w := NewWorker(&stubNotificationStore{}, &http.Client{}, httputil.Strict())
	w.Stop() // must not panic without Start
}

func TestWorker_StopIsIdempotent(t *testing.T) {
	t.Parallel()
	w := NewWorker(&stubNotificationStore{}, &http.Client{}, httputil.Strict())
	w.Start(t.Context())

	var wg conc.WaitGroup
	for range 10 {
		wg.Go(func() {
			w.Stop()
		})
	}
	wg.Wait()
}

func TestNewWorkerWithEmail_RegistersEmailSenderWhenConfigured(t *testing.T) {
	t.Parallel()

	w := NewWorkerWithEmail(&stubNotificationStore{}, &http.Client{}, httputil.Strict(), &mockNotificationEmailClient{}, "alerts@example.com")
	require.True(t, w.HasSender(domain.
		ChannelTypeEmail,
	))
}

func TestNewWorkerWithEmail_SkipsEmailSenderWithoutClient(t *testing.T) {
	t.Parallel()

	w := NewWorkerWithEmail(&stubNotificationStore{}, &http.Client{}, httputil.Strict(), nil, "alerts@example.com")
	require.False(t, w.HasSender(domain.
		ChannelTypeEmail,
	),
	)
}

// panicNotificationStore panics on ClaimPendingNotificationDeliveries to test recovery.
type panicNotificationStore struct {
	stubNotificationStore

	called chan struct{}
}

func (s *panicNotificationStore) ClaimPendingNotificationDeliveries(_ context.Context, _ store.NotificationRoom, _ time.Duration) ([]domain.NotificationDelivery, error) {
	select {
	case <-s.called:
	default:
		close(s.called)
	}
	panic("test panic in ClaimPendingNotificationDeliveries")
}

func TestWorker_PanicRecovery(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()
	st := &panicNotificationStore{called: make(chan struct{})}
	w := NewWorker(st, &http.Client{}, httputil.Strict())

	ctx, cancel := context.WithCancel(context.Background())
	w.Start(ctx)

	select {
	case <-st.called:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "ClaimPendingNotificationDeliveries was never called")
	}

	cancel()
	done := make(chan struct{})
	concWG.Go(func() {
		w.Stop()
		close(done)
	})

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "worker did not stop after panic; recovery may not be working")
	}
}

func TestWorker_StopAfterContextCancel(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()
	w := NewWorker(&stubNotificationStore{}, &http.Client{}, httputil.Strict())
	ctx, cancel := context.WithCancel(context.Background())
	w.Start(ctx)
	cancel()
	done := make(chan struct{})
	concWG.Go(func() {
		w.Stop()
		close(done)
	})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "Stop did not return within 2s after context cancel")
	}
}
