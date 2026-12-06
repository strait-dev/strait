package webhook

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
)

// trigDownRedis returns a client whose server is already stopped.
func trigDownRedis(t *testing.T) *redis.Client {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), DialTimeout: 200 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = client.Close() })
	mr.Close()
	return client
}

func TestEVT130_BreakerStoreDownFailsOpen(t *testing.T) {
	t.Parallel()

	t.Run("EVT-130 a nil client lets deliveries through and never panics", func(t *testing.T) {
		t.Parallel()
		cb := NewRedisWebhookCircuitBreaker(nil, true)
		ctx := context.Background()
		ok, err := cb.CanDeliver(ctx, "https://example.com/hook")
		require.NoError(t, err)
		assert.True(t, ok)
		assert.NotPanics(t, func() {
			cb.RecordFailure(ctx, "https://example.com/hook")
			cb.RecordSuccess(ctx, "https://example.com/hook")
		})
	})

	t.Run("EVT-130 a disabled breaker never touches the store", func(t *testing.T) {
		t.Parallel()
		cb := NewRedisWebhookCircuitBreaker(trigDownRedis(t), false)
		ctx := context.Background()
		for range 10 {
			cb.RecordFailure(ctx, "https://example.com/hook")
		}
		ok, err := cb.CanDeliver(ctx, "https://example.com/hook")
		require.NoError(t, err)
		assert.True(t, ok)
	})

	t.Run("EVT-130 an empty URL is not tracked", func(t *testing.T) {
		t.Parallel()
		cb := NewRedisWebhookCircuitBreaker(trigDownRedis(t), true)
		ok, err := cb.CanDeliver(context.Background(), "")
		require.NoError(t, err)
		assert.True(t, ok)
	})

	t.Run("EVT-130 a store outage surfaces as an error from the check, with writes best effort", func(t *testing.T) {
		t.Parallel()
		cb := NewRedisWebhookCircuitBreaker(trigDownRedis(t), true)
		ctx := context.Background()
		ok, err := cb.CanDeliver(ctx, "https://example.com/hook")
		require.Error(t, err)
		assert.False(t, ok)
		assert.NotPanics(t, func() {
			cb.RecordFailure(ctx, "https://example.com/hook")
			cb.RecordSuccess(ctx, "https://example.com/hook")
		})
	})

	t.Run("EVT-130 a delivery is still sent when the breaker store is down", func(t *testing.T) {
		t.Parallel()
		var requests atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(ts.Close)

		worker := trigNewWorker(&mockDeliveryStore{})
		worker.circuitBreaker = NewRedisWebhookCircuitBreaker(trigDownRedis(t), true)
		d := trigNewDelivery(ts.URL, 5)
		worker.attemptDelivery(context.Background(), d)

		assert.EqualValues(t, 1, requests.Load(), "failing open: the request is made")
		assert.Equal(t, domain.WebhookStatusDelivered, d.Status)
	})

	t.Run("EVT-130 a failing endpoint is retried normally when the breaker store is down", func(t *testing.T) {
		t.Parallel()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		t.Cleanup(ts.Close)

		worker := trigNewWorker(&mockDeliveryStore{})
		worker.circuitBreaker = NewRedisWebhookCircuitBreaker(trigDownRedis(t), true)
		d := trigNewDelivery(ts.URL, 5)
		worker.attemptDelivery(context.Background(), d)

		assert.Equal(t, domain.WebhookStatusPending, d.Status)
		assert.Equal(t, 1, d.Attempts)
		require.NotNil(t, d.NextRetryAt)
	})

	t.Run("EVT-130 a batch is still sent when the breaker store is down", func(t *testing.T) {
		t.Parallel()
		worker := trigNewWorker(&mockDeliveryStore{})
		worker.circuitBreaker = NewRedisWebhookCircuitBreaker(trigDownRedis(t), true)
		_, span := noop.NewTracerProvider().Tracer("test").Start(context.Background(), "batch")
		defer span.End()
		deferred := worker.checkBatchCircuitBreaker(context.Background(), "https://example.com/hook",
			[]domain.WebhookDelivery{*trigNewDelivery("https://example.com/hook", 5)}, time.Now(), span)
		assert.False(t, deferred, "a store error must not defer the batch")
	})
}
