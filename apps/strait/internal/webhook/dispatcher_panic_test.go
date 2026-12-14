package webhook

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// panickingReceiver panics on its first request and takes a second over each of the others.
type panickingReceiver struct{ requests, answered atomic.Int64 }

func (r *panickingReceiver) RoundTrip(*http.Request) (*http.Response, error) {
	if r.requests.Add(1) == 1 {
		panic("transport bug")
	}
	time.Sleep(time.Second)
	r.answered.Add(1)
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
}

func panickingWorker(store DeliveryStore, receiver http.RoundTripper) *DeliveryWorker {
	worker := NewDeliveryWorker(store, slog.New(slog.DiscardHandler), WithAllowPrivateEndpoints(true))
	worker.client = &http.Client{Transport: receiver}
	return worker
}

func TestDUR395_AWebhookRequestThatPanicsIsRaisedByTheWorker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := newClaimStore()
		store.add("http://127.0.0.1/hook", "d1")
		worker := panickingWorker(store, &panickingReceiver{})

		defer func() {
			panicked, ok := recover().(*tick.PanicError)
			require.True(t, ok, "the panic of a request reaches the caller of RunWorker")
			assert.Equal(t, "transport bug", panicked.Value)
			assert.NoError(t, worker.Shutdown(t.Context()), "Shutdown does not wait for a worker that is gone")
		}()
		_ = worker.RunWorker(t.Context(), time.Hour)
		t.Fatal("the panic was swallowed")
	})
}

func TestDUR395_ABatchSentOneByOneTriesEveryDelivery(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		receiver := &panickingReceiver{}
		worker := panickingWorker(newClaimStore(), receiver)
		deliveries := make([]domain.WebhookDelivery, 25)
		for i := range deliveries {
			deliveries[i] = domain.WebhookDelivery{ID: string(rune('a' + i)), WebhookURL: "http://127.0.0.1/hook", LastError: "{}", MaxAttempts: 3}
		}

		defer func() {
			require.NotNil(t, recover(), "the panic reaches the caller")
			assert.Equal(t, int64(len(deliveries)), receiver.requests.Load())
			assert.Equal(t, int64(len(deliveries)-1), receiver.answered.Load(), "the requests in flight are not cut")
		}()
		worker.attemptEach(context.WithoutCancel(t.Context()), deliveries)
		t.Fatal("the panic was swallowed")
	})
}
