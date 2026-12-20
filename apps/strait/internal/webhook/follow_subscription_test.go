package webhook

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// askedBreaker counts what the worker asks and tells the breaker.
type askedBreaker struct{ asked, failures, successes int }

func (b *askedBreaker) CanDeliver(context.Context, string) (bool, error) { b.asked++; return true, nil }
func (b *askedBreaker) RecordFailure(context.Context, string)            { b.failures++ }
func (b *askedBreaker) RecordSuccess(context.Context, string)            { b.successes++ }

// followed sends one delivery of a subscription that is sub when it is sent, and returns the delivery as the store
// has it, the requests that arrived and the breaker.
func followed(t *testing.T, sub *store.WebhookSubscriptionSending) (*domain.WebhookDelivery, int64, *askedBreaker) {
	t.Helper()
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	d := trigNewDelivery(server.URL, 3)
	d.SubscriptionID, d.Payload, d.LastError = "sub-1", []byte(`{"type":"run.completed"}`), ""
	mock := &mockDeliveryStore{subSecret: "a-secret", deliveries: []*domain.WebhookDelivery{d}}
	if sub != nil {
		sending := *sub
		if sending.WebhookURL == "" {
			sending.WebhookURL = server.URL
		}
		mock.subscriptions = map[string]store.WebhookSubscriptionSending{"sub-1": sending}
	}
	breaker := &askedBreaker{}
	worker := NewDeliveryWorker(mock, slog.Default(), WithAllowPrivateEndpoints(true), WithCircuitBreaker(breaker))
	sent := *d
	worker.attemptDelivery(context.Background(), &sent)
	return mock.getDeliveries()[0], requests.Load(), breaker
}

func TestDeliveryFollowsItsSubscription(t *testing.T) {
	t.Parallel()

	t.Run("EVT-029 a delivery of a subscription that is off when it is sent is stopped with its reason", func(t *testing.T) {
		t.Parallel()
		got, requests, breaker := followed(t, &store.WebhookSubscriptionSending{Active: false})

		assert.Zero(t, requests, "no request leaves")
		assert.Equal(t, domain.WebhookStatusCanceled, got.Status)
		assert.Equal(t, store.ErrWebhookDeliverySubscriptionOff.Error(), got.LastError)
		assert.Nil(t, got.NextRetryAt)
		assert.Zero(t, got.Attempts, "the stop uses no attempt")
		assert.Equal(t, askedBreaker{}, *breaker, "the receiver did nothing, so the breaker hears nothing")
	})

	t.Run("EVT-088 a delivery of a deleted subscription is canceled without an attempt", func(t *testing.T) {
		t.Parallel()
		var requests atomic.Int64
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
		t.Cleanup(server.Close)
		d := trigNewDelivery(server.URL, 3)
		d.SubscriptionID = "sub-gone"
		mock := &mockDeliveryStore{
			deliveries: []*domain.WebhookDelivery{d},
			getSecretsFn: func(context.Context, string) (string, string, *time.Time, error) {
				return "", "", nil, store.ErrWebhookSubscriptionNotFound
			},
		}
		sent := *d
		trigNewWorker(mock).attemptDelivery(context.Background(), &sent)

		got := mock.getDeliveries()[0]
		assert.Zero(t, requests.Load())
		assert.Equal(t, domain.WebhookStatusCanceled, got.Status)
		assert.Equal(t, store.ErrWebhookDeliveryUnsubscribed.Error(), got.LastError)
		assert.Zero(t, got.Attempts)
	})

	t.Run("EVT-149 a delivery whose subscription has another address is put back without a request", func(t *testing.T) {
		t.Parallel()
		before := time.Now()
		got, requests, breaker := followed(t, &store.WebhookSubscriptionSending{Active: true, WebhookURL: "https://new.example.com/hook"})

		assert.Zero(t, requests, "nothing goes to the old address")
		assert.Equal(t, domain.WebhookStatusPending, got.Status)
		require.NotNil(t, got.NextRetryAt)
		assert.False(t, got.NextRetryAt.Before(before), "it is due at once, for the new address")
		assert.Zero(t, got.Attempts)
		assert.Equal(t, askedBreaker{}, *breaker)
	})

	t.Run("EVT-029 a delivery of a subscription that is on at its address is sent", func(t *testing.T) {
		t.Parallel()
		got, requests, breaker := followed(t, &store.WebhookSubscriptionSending{Active: true})

		assert.EqualValues(t, 1, requests)
		assert.Equal(t, domain.WebhookStatusDelivered, got.Status)
		assert.Equal(t, 1, got.Attempts)
		assert.Equal(t, askedBreaker{asked: 1, successes: 1}, *breaker)
	})
}
