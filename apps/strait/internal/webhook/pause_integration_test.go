//go:build integration

package webhook_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/webhook"
)

const lifecycleSecret = "whsec_lifecycle"

// request is one delivery an endpoint received.
type request struct {
	DeliveryID string
	Signed     bool
}

// endpoint is a customer endpoint that records what it receives. It answers after hold is closed.
type endpoint struct {
	*httptest.Server

	arrived chan struct{}
	hold    chan struct{}
	status  atomic.Int32

	mu       sync.Mutex
	requests []request
}

func newEndpoint(t *testing.T) *endpoint {
	t.Helper()
	e := &endpoint{arrived: make(chan struct{}, 100), hold: make(chan struct{})}
	e.status.Store(http.StatusOK)
	e.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		signed := webhook.ComputeTimestampedHMACSHA256(lifecycleSecret, r.Header.Get("X-Strait-Timestamp"), body)
		e.mu.Lock()
		e.requests = append(e.requests, request{
			DeliveryID: publicid.UUID(r.Header.Get("X-Strait-Delivery-Id")), Signed: r.Header.Get("X-Strait-Signature") == "v1="+signed,
		})
		e.mu.Unlock()
		e.arrived <- struct{}{}
		<-e.hold
		w.WriteHeader(int(e.status.Load()))
	}))
	t.Cleanup(e.Close)
	return e
}

func (e *endpoint) received() []request {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]request(nil), e.requests...)
}

// countedStore counts the claims of a worker, so a test knows that the worker looked.
type countedStore struct {
	*store.Queries

	claims atomic.Int64
}

func (s *countedStore) ClaimDueWebhookDeliveries(ctx context.Context, claim domain.WebhookClaim) ([]domain.WebhookDelivery, error) {
	defer s.claims.Add(1)
	return s.Queries.ClaimDueWebhookDeliveries(ctx, claim)
}

// awaitPasses returns after the worker has claimed, from the start to the end of the claim, n times.
func (s *countedStore) awaitPasses(t *testing.T, n int64) {
	t.Helper()
	// The claim under way may have started before the call.
	want := s.claims.Load() + n + 1
	require.Eventually(t, func() bool { return s.claims.Load() >= want }, 10*time.Second, 5*time.Millisecond)
}

// lifecycle is one worker and one subscription with an endpoint of its own.
type lifecycle struct {
	t     *testing.T
	st    *countedStore
	scope store.ProjectScope
	sub   *domain.WebhookSubscription
	end   *endpoint
}

func newLifecycle(t *testing.T) *lifecycle {
	t.Helper()
	ctx := context.Background()
	st := &countedStore{Queries: mustStore(t)}
	mustClean(t, ctx)
	l := &lifecycle{t: t, st: st, scope: testutil.AccessProjectScope(newID()), end: newEndpoint(t)}
	l.sub = &domain.WebhookSubscription{
		ProjectID: l.scope.ProjectID(), WebhookURL: l.end.URL, EventTypes: []string{domain.WebhookEventRunCompleted},
		Secret: lifecycleSecret, Active: true,
	}
	require.NoError(t, st.CreateWebhookSubscription(ctx, l.sub))
	return l
}

// work runs a worker until the test ends.
func (l *lifecycle) work(opts ...webhook.DeliveryWorkerOption) {
	l.t.Helper()
	worker := webhook.NewDeliveryWorker(l.st, slog.New(slog.DiscardHandler), append([]webhook.DeliveryWorkerOption{
		webhook.WithAllowPrivateEndpoints(true), webhook.WithConcurrency(1),
	}, opts...)...)
	ctx, cancel := context.WithCancel(context.Background())
	wg := tasks.New(l.t)
	wg.Go(func() { _ = worker.RunWorker(ctx, 20*time.Millisecond) })
	l.t.Cleanup(func() {
		cancel()
		_ = worker.Shutdown(context.Background())
		wg.Wait()
	})
}

// answer lets the endpoint answer every request.
func (l *lifecycle) answer() { close(l.end.hold) }

func (l *lifecycle) queue() string {
	l.t.Helper()
	d := &domain.WebhookDelivery{
		SubscriptionID: l.sub.ID, WebhookURL: l.sub.WebhookURL, Status: domain.WebhookStatusPending, MaxAttempts: 3,
		RetryPolicy: domain.WebhookRetryPolicyFixed, NextRetryAt: new(time.Now().UTC()), Payload: json.RawMessage(`{"type":"run.completed"}`),
	}
	require.NoError(l.t, l.st.CreateWebhookDelivery(context.Background(), d))
	return d.ID
}

func (l *lifecycle) delivery(id string) *domain.WebhookDelivery {
	l.t.Helper()
	d, err := l.st.GetWebhookDeliveryScoped(context.Background(), l.scope, id)
	require.NoError(l.t, err)
	return d
}

func (l *lifecycle) awaitStatus(id, status string) *domain.WebhookDelivery {
	l.t.Helper()
	require.Eventually(l.t, func() bool { return l.delivery(id).Status == status }, 10*time.Second, 10*time.Millisecond)
	return l.delivery(id)
}

func (l *lifecycle) awaitRequest() {
	l.t.Helper()
	select {
	case <-l.end.arrived:
	case <-time.After(10 * time.Second):
		require.Fail(l.t, "no request arrived")
	}
}

func (l *lifecycle) pause() {
	l.t.Helper()
	changed, err := l.st.PauseDeliveries(context.Background(), "operator", "test")
	require.NoError(l.t, err)
	require.True(l.t, changed)
}

func (l *lifecycle) resume() {
	l.t.Helper()
	changed, err := l.st.ResumeDeliveries(context.Background())
	require.NoError(l.t, err)
	require.True(l.t, changed)
}

func TestDeliveryPause(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-134 deliveries wait while paused and leave when it is lifted", func(t *testing.T) {
		l := newLifecycle(t)
		l.answer()
		l.pause()
		ids := []string{l.queue(), l.queue(), l.queue()}
		l.work()
		l.st.awaitPasses(t, 5)

		for _, id := range ids {
			d := l.delivery(id)
			assert.Equal(t, domain.WebhookStatusPending, d.Status)
			assert.Zero(t, d.Attempts)
			assert.NotNil(t, d.NextRetryAt)
		}
		assert.Empty(t, l.end.received())

		l.resume()
		for _, id := range ids {
			assert.Equal(t, 1, l.awaitStatus(id, domain.WebhookStatusDelivered).Attempts)
		}
		assert.Len(t, l.end.received(), len(ids))
	})

	t.Run("EVT-134 a pause during a send lets that request end and holds the next", func(t *testing.T) {
		l := newLifecycle(t)
		l.work()
		first := l.queue()
		l.awaitRequest()
		second := l.queue()

		l.pause()
		l.answer()
		l.awaitStatus(first, domain.WebhookStatusDelivered)
		l.st.awaitPasses(t, 5)
		d := l.delivery(second)
		assert.Equal(t, domain.WebhookStatusPending, d.Status)
		assert.Zero(t, d.Attempts)

		l.resume()
		l.awaitStatus(second, domain.WebhookStatusDelivered)
		assert.Equal(t, []request{{first, true}, {second, true}}, l.end.received())
	})

	t.Run("EVT-134 a send that fails while paused waits with its one attempt", func(t *testing.T) {
		l := newLifecycle(t)
		l.end.status.Store(http.StatusServiceUnavailable)
		l.work()
		id := l.queue()
		l.awaitRequest()
		l.pause()
		l.answer()
		require.Eventually(t, func() bool { return l.delivery(id).LastStatusCode != nil }, 10*time.Second, 10*time.Millisecond)
		makeDue(t, id)
		l.st.awaitPasses(t, 5)

		d := l.delivery(id)
		assert.Equal(t, domain.WebhookStatusPending, d.Status)
		assert.Equal(t, 1, d.Attempts)
		assert.Len(t, l.end.received(), 1)

		l.end.status.Store(http.StatusOK)
		l.resume()
		assert.Equal(t, 2, l.awaitStatus(id, domain.WebhookStatusDelivered).Attempts)
	})

	t.Run("EVT-134 the repair of stuck deliveries leaves a paused one its place", func(t *testing.T) {
		l := newLifecycle(t)
		id := l.queue()
		_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_deliveries SET next_retry_at = now() - interval '1 hour' WHERE id = $1`, id)
		require.NoError(t, err)
		l.pause()
		reset, err := l.st.ResetStuckWebhookDeliveries(ctx)
		require.NoError(t, err)
		assert.Zero(t, reset)
		l.resume()
		reset, err = l.st.ResetStuckWebhookDeliveries(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, 1, reset)
	})

	t.Run("EVT-134 a pause is one, whoever asks again", func(t *testing.T) {
		l := newLifecycle(t)
		l.pause()
		changed, err := l.st.PauseDeliveries(ctx, "another", "other")
		require.NoError(t, err)
		assert.False(t, changed)
		pause, err := l.st.GetDeliveryPause(ctx)
		require.NoError(t, err)
		assert.Equal(t, "operator", pause.PausedBy)
		paused, err := l.st.DeliveriesPaused(ctx)
		require.NoError(t, err)
		assert.True(t, paused)
		l.resume()
		changed, err = l.st.ResumeDeliveries(ctx)
		require.NoError(t, err)
		assert.False(t, changed)
	})
}

// makeDue ends the retry delay of a delivery.
func makeDue(t *testing.T, id string) {
	t.Helper()
	_, err := testDB.Pool.Exec(context.Background(), `UPDATE webhook_deliveries SET next_retry_at = now() WHERE id = $1`, id)
	require.NoError(t, err)
}

// switchedBreaker is a circuit breaker the test opens and closes.
type switchedBreaker struct{ open atomic.Bool }

func (b *switchedBreaker) CanDeliver(context.Context, string) (bool, error) {
	return !b.open.Load(), nil
}
func (*switchedBreaker) RecordSuccess(context.Context, string) {}
func (*switchedBreaker) RecordFailure(context.Context, string) {}

func TestDeliveryPause_WithAnOpenBreaker(t *testing.T) {
	t.Run("EVT-247 an open breaker and a pause use no attempt and kill nothing", func(t *testing.T) {
		l := newLifecycle(t)
		l.answer()
		breaker := &switchedBreaker{}
		breaker.open.Store(true)
		l.work(webhook.WithCircuitBreaker(breaker))
		ids := []string{l.queue(), l.queue()}
		// The breaker turns each one back, several times more than it has attempts.
		for range 4 {
			for _, id := range ids {
				makeDue(t, id)
			}
			l.st.awaitPasses(t, 3)
		}
		l.pause()
		for _, id := range ids {
			require.Eventually(t, func() bool { return l.delivery(id).LastError == "circuit breaker is open" }, 10*time.Second, 10*time.Millisecond)
			makeDue(t, id)
		}
		l.st.awaitPasses(t, 5)

		for _, id := range ids {
			d := l.delivery(id)
			assert.Equal(t, domain.WebhookStatusPending, d.Status)
			assert.Zero(t, d.Attempts)
		}
		assert.Empty(t, l.end.received())

		breaker.open.Store(false)
		l.st.awaitPasses(t, 3)
		assert.Empty(t, l.end.received(), "the pause still holds after the breaker closed")
		l.resume()
		for _, id := range ids {
			assert.Equal(t, 1, l.awaitStatus(id, domain.WebhookStatusDelivered).Attempts)
		}
	})
}

func TestDeleteSubscription_DuringASend(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-088 a request in flight arrives signed and leaves no trace on the canceled row", func(t *testing.T) {
		l := newLifecycle(t)
		l.end.status.Store(http.StatusServiceUnavailable)
		l.work()
		id := l.queue()
		l.awaitRequest()
		require.NoError(t, l.st.DeleteWebhookSubscription(ctx, l.scope, l.sub.ID))
		l.answer()
		l.st.awaitPasses(t, 10)

		d := l.delivery(id)
		assert.Equal(t, domain.WebhookStatusCanceled, d.Status)
		assert.Nil(t, d.NextRetryAt)
		assert.Equal(t, []request{{id, true}}, l.end.received(), "the failed send is not tried again")
	})

	t.Run("EVT-088 a delivery queued while the delete is under way is canceled and not sent", func(t *testing.T) {
		l := newLifecycle(t)
		l.answer()
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		require.NoError(t, store.New(tx).DeleteWebhookSubscription(ctx, l.scope, l.sub.ID))
		id := l.queue()
		require.NoError(t, tx.Commit(ctx))

		l.work()
		assert.Zero(t, l.awaitStatus(id, domain.WebhookStatusCanceled).Attempts)
		assert.Empty(t, l.end.received())
	})
}
