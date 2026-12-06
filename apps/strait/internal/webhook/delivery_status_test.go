package webhook

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
)

func trigNewDelivery(url string, maxAttempts int) *domain.WebhookDelivery {
	due := time.Now().Add(-time.Second)
	return &domain.WebhookDelivery{
		ID:          "whd-status",
		WebhookURL:  url,
		Status:      domain.WebhookStatusPending,
		MaxAttempts: maxAttempts,
		NextRetryAt: &due,
		LastError:   `{"event":"run.completed"}`,
	}
}

func trigNewWorker(store DeliveryStore) *DeliveryWorker {
	return NewDeliveryWorker(store, slog.Default(),
		WithAllowPrivateEndpoints(true),
		WithHTTPTransport(5*time.Second, time.Second, 2, 2),
	)
}

func trigStatusServer(t *testing.T, status int, headers map[string]string) *httptest.Server {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for k, v := range headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(ts.Close)
	return ts
}

func TestEVT090_ResponseStatusBoundaries(t *testing.T) {
	t.Parallel()

	type outcome int
	const (
		delivered outcome = iota
		dead
		retried
	)
	cases := []struct {
		status int
		want   outcome
	}{
		{status: 200, want: delivered},
		{status: 204, want: delivered},
		{status: 299, want: delivered},
		{status: 300, want: dead},
		{status: 301, want: dead},
		{status: 302, want: dead},
		{status: 399, want: dead},
		{status: 400, want: dead},
		{status: 404, want: dead},
		{status: 410, want: dead},
		{status: 499, want: dead},
		{status: 500, want: retried},
		{status: 502, want: retried},
		{status: 503, want: retried},
		{status: 599, want: retried},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("EVT-090 status %d", tc.status), func(t *testing.T) {
			t.Parallel()
			ts := trigStatusServer(t, tc.status, nil)
			d := trigNewDelivery(ts.URL, 5)
			trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)

			assert.Equal(t, 1, d.Attempts, "one attempt is made")
			require.NotNil(t, d.LastStatusCode)
			assert.Equal(t, tc.status, *d.LastStatusCode)
			switch tc.want {
			case delivered:
				assert.Equal(t, domain.WebhookStatusDelivered, d.Status)
				assert.NotNil(t, d.DeliveredAt)
			case dead:
				assert.Equal(t, domain.WebhookStatusDead, d.Status, "no retry for status %d", tc.status)
			case retried:
				assert.Equal(t, domain.WebhookStatusPending, d.Status)
				require.NotNil(t, d.NextRetryAt)
				assert.True(t, d.NextRetryAt.After(time.Now()), "a retry is scheduled for later")
			}
		})
	}

	t.Run("EVT-090 a 5xx on the last attempt goes dead", func(t *testing.T) {
		t.Parallel()
		ts := trigStatusServer(t, http.StatusServiceUnavailable, nil)
		d := trigNewDelivery(ts.URL, 1)
		trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)
		assert.Equal(t, domain.WebhookStatusDead, d.Status)
	})

	t.Run("EVT-090 a 3xx is not followed to its Location", func(t *testing.T) {
		t.Parallel()
		var hits int
		target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits++ }))
		t.Cleanup(target.Close)
		ts := trigStatusServer(t, http.StatusFound, map[string]string{"Location": target.URL})
		d := trigNewDelivery(ts.URL, 5)
		trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)
		assert.Equal(t, domain.WebhookStatusDead, d.Status)
		assert.Zero(t, hits)
	})

	t.Run("EVT-090 a final status below 200 is a retryable fault, not a delivery", func(t *testing.T) {
		t.Parallel()
		_, span := noop.NewTracerProvider().Tracer("test").Start(context.Background(), "status")
		defer span.End()
		d := trigNewDelivery("http://example.invalid", 5)
		d.Attempts = 1
		trigNewWorker(&mockDeliveryStore{}).handleDeliveryResponse(context.Background(), d, time.Now(), domain.WebhookRetryPolicyExponential, 199, 0, span)
		assert.Equal(t, domain.WebhookStatusPending, d.Status)
		assert.Nil(t, d.DeliveredAt)
		assert.Contains(t, d.LastError, "199")
	})
}

func TestEVT091_TooManyRequestsIsRetriedAfterTheReceiverAsks(t *testing.T) {
	t.Parallel()

	t.Run("EVT-091 a 429 without Retry-After is retried on the normal backoff", func(t *testing.T) {
		t.Parallel()
		ts := trigStatusServer(t, http.StatusTooManyRequests, nil)
		d := trigNewDelivery(ts.URL, 5)
		trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)

		assert.Equal(t, domain.WebhookStatusPending, d.Status, "429 is not dead-lettered")
		require.NotNil(t, d.NextRetryAt)
		assert.True(t, d.NextRetryAt.After(time.Now()))
		assert.Contains(t, d.LastError, "429")
	})

	t.Run("EVT-091 a 429 with Retry-After seconds waits at least that long", func(t *testing.T) {
		t.Parallel()
		ts := trigStatusServer(t, http.StatusTooManyRequests, map[string]string{"Retry-After": "120"})
		d := trigNewDelivery(ts.URL, 5)
		before := time.Now()
		trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)

		assert.Equal(t, domain.WebhookStatusPending, d.Status)
		require.NotNil(t, d.NextRetryAt)
		assert.GreaterOrEqual(t, d.NextRetryAt.Sub(before), 119*time.Second)
	})

	t.Run("EVT-091 a 429 with a Retry-After date waits until that date", func(t *testing.T) {
		t.Parallel()
		at := time.Now().Add(10 * time.Minute).UTC()
		ts := trigStatusServer(t, http.StatusTooManyRequests, map[string]string{"Retry-After": at.Format(http.TimeFormat)})
		d := trigNewDelivery(ts.URL, 5)
		trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)

		require.NotNil(t, d.NextRetryAt)
		assert.WithinDuration(t, at, *d.NextRetryAt, 5*time.Second)
	})

	t.Run("EVT-091 a Retry-After beyond the cap is clamped to the backoff cap", func(t *testing.T) {
		t.Parallel()
		ts := trigStatusServer(t, http.StatusTooManyRequests, map[string]string{"Retry-After": "86400"})
		d := trigNewDelivery(ts.URL, 5)
		before := time.Now()
		trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)

		require.NotNil(t, d.NextRetryAt)
		assert.LessOrEqual(t, d.NextRetryAt.Sub(before), maxWebhookBackoff+5*time.Second)
	})

	t.Run("EVT-091 a short Retry-After never shortens the policy backoff", func(t *testing.T) {
		t.Parallel()
		ts := trigStatusServer(t, http.StatusTooManyRequests, map[string]string{"Retry-After": "1"})
		d := trigNewDelivery(ts.URL, 5)
		d.RetryPolicy = domain.WebhookRetryPolicyFixed
		before := time.Now()
		trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)

		require.NotNil(t, d.NextRetryAt)
		assert.GreaterOrEqual(t, d.NextRetryAt.Sub(before), 3*time.Second, "the fixed 5 second backoff (minus jitter) still applies")
	})

	t.Run("EVT-091 a 429 on the last attempt goes dead", func(t *testing.T) {
		t.Parallel()
		ts := trigStatusServer(t, http.StatusTooManyRequests, map[string]string{"Retry-After": "5"})
		d := trigNewDelivery(ts.URL, 1)
		trigNewWorker(&mockDeliveryStore{}).attemptDelivery(context.Background(), d)
		assert.Equal(t, domain.WebhookStatusDead, d.Status)
	})

	t.Run("EVT-091 a 429 does not count against the circuit breaker", func(t *testing.T) {
		t.Parallel()
		ts := trigStatusServer(t, http.StatusTooManyRequests, map[string]string{"Retry-After": "1"})
		breaker := &trigCountingBreaker{}
		worker := trigNewWorker(&mockDeliveryStore{})
		worker.circuitBreaker = breaker
		for range 10 {
			d := trigNewDelivery(ts.URL, 50)
			worker.attemptDelivery(context.Background(), d)
		}
		assert.Zero(t, breaker.failures)
	})

	t.Run("EVT-091 a batch answered with 429 schedules each delivery after Retry-After", func(t *testing.T) {
		t.Parallel()
		_, span := noop.NewTracerProvider().Tracer("test").Start(context.Background(), "batch")
		defer span.End()
		first, second := trigNewDelivery("http://example.invalid", 5), trigNewDelivery("http://example.invalid", 5)
		first.Attempts, second.Attempts = 1, 1
		deliveries := []domain.WebhookDelivery{*first, *second}
		now := time.Now()

		handled := trigNewWorker(&mockDeliveryStore{}).handleBatchResponseStatus(
			context.Background(), "http://example.invalid", deliveries, now, http.StatusTooManyRequests, 90*time.Second, span)

		require.True(t, handled)
		for _, d := range deliveries {
			assert.Equal(t, domain.WebhookStatusPending, d.Status)
			require.NotNil(t, d.NextRetryAt)
			assert.GreaterOrEqual(t, d.NextRetryAt.Sub(now), 90*time.Second)
		}
	})
}

func TestRetryAfterDelay(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.June, 1, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name  string
		value string
		want  time.Duration
	}{
		{name: "EVT-091 empty", value: "", want: 0},
		{name: "EVT-091 whole seconds", value: "30", want: 30 * time.Second},
		{name: "EVT-091 zero", value: "0", want: 0},
		{name: "EVT-091 negative", value: "-5", want: 0},
		{name: "EVT-091 garbage", value: "soon", want: 0},
		{name: "EVT-091 padded", value: " 15 ", want: 15 * time.Second},
		{name: "EVT-091 date in the future", value: now.Add(2 * time.Minute).Format(http.TimeFormat), want: 2 * time.Minute},
		{name: "EVT-091 date in the past", value: now.Add(-time.Hour).Format(http.TimeFormat), want: 0},
		{name: "EVT-091 huge seconds", value: strconv.FormatInt(1<<62, 10), want: maxRetryAfter},
		{name: "EVT-091 overflowing seconds", value: "99999999999999999999", want: 0},
		{name: "EVT-091 far future date", value: now.Add(72 * time.Hour).Format(http.TimeFormat), want: maxRetryAfter},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			header := http.Header{}
			if tc.value != "" {
				header.Set("Retry-After", tc.value)
			}
			assert.Equal(t, tc.want, retryAfterDelay(header, now))
		})
	}
}

type trigCountingBreaker struct {
	failures int
}

func (b *trigCountingBreaker) CanDeliver(context.Context, string) (bool, error) { return true, nil }
func (b *trigCountingBreaker) RecordFailure(context.Context, string)            { b.failures++ }
func (b *trigCountingBreaker) RecordSuccess(context.Context, string)            {}
