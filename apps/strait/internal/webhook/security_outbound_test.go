package webhook

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
)

// TestSecurityOutboundDelivery pins how the event webhook delivery client
// treats an untrusted receiver: redirects are never followed, delivery to an
// internal address is refused at call time, and response bodies are bounded.
//
//nolint:paralleltest,tparallel // swaps process state through httputil.SetLookupHostForTest
func TestSecurityOutboundDelivery(t *testing.T) {
	t.Run("SEC-021 a redirect to an internal address is not followed", func(t *testing.T) {
		for _, code := range []int{
			http.StatusMovedPermanently,
			http.StatusFound,
			http.StatusTemporaryRedirect,
			http.StatusPermanentRedirect,
		} {
			t.Run(fmt.Sprintf("status %d", code), func(t *testing.T) {
				var targetHits atomic.Int32
				target := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
					targetHits.Add(1)
				}))
				defer target.Close()

				front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, target.URL+"/internal", code)
				}))
				defer front.Close()

				store := &mockDeliveryStore{}
				w := NewDeliveryWorker(store, slog.Default(),
					WithAllowPrivateEndpoints(true),
					WithHTTPTransport(3*time.Second, 5*time.Second, 10, 10))

				now := time.Now().Add(-time.Second)
				d := &domain.WebhookDelivery{
					ID:          "sec-021",
					WebhookURL:  front.URL,
					Status:      domain.WebhookStatusPending,
					MaxAttempts: 1,
					NextRetryAt: &now,
					LastError:   `{"probe":true}`,
				}
				require.NoError(t, store.CreateWebhookDelivery(context.Background(), d))

				w.processBatch(context.Background())

				assert.EqualValues(t, 0, targetHits.Load(), "the redirect target must never be contacted")
				got := store.getDeliveries()[0]
				assert.Equal(t, domain.WebhookStatusDead, got.Status)
				require.NotNil(t, got.LastStatusCode)
				assert.Equal(t, code, *got.LastStatusCode)
			})
		}
	})

	t.Run("SEC-023 delivery to an internal address is refused with the same guard as jobs", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		store := &mockDeliveryStore{}
		now := time.Now().Add(-time.Second)
		d := &domain.WebhookDelivery{
			ID:          "sec-023-loopback",
			WebhookURL:  srv.URL,
			Status:      domain.WebhookStatusPending,
			MaxAttempts: 3,
			NextRetryAt: &now,
			LastError:   `{"probe":true}`,
		}
		require.NoError(t, store.CreateWebhookDelivery(context.Background(), d))

		w := NewDeliveryWorker(store, slog.Default(), WithHTTPTransport(time.Second, time.Second, 2, 2))
		w.processBatch(context.Background())

		assert.EqualValues(t, 0, hits.Load(), "the receiver must see no request")
		got := store.getDeliveries()[0]
		assert.NotEqual(t, domain.WebhookStatusDelivered, got.Status)
		assert.NotEmpty(t, got.LastError)
	})

	t.Run("SEC-023 a hostname that resolves to a private address is refused at delivery time", func(t *testing.T) {
		restore := httputil.SetLookupHostForTest(func(host string) ([]string, error) {
			if host == "rebind.example.com" {
				return []string{"169.254.169.254"}, nil
			}
			return []string{"93.184.216.34"}, nil
		})
		t.Cleanup(restore)

		store := &mockDeliveryStore{}
		now := time.Now().Add(-time.Second)
		d := &domain.WebhookDelivery{
			ID:          "sec-023-rebind",
			WebhookURL:  "https://rebind.example.com/hook",
			Status:      domain.WebhookStatusPending,
			MaxAttempts: 3,
			NextRetryAt: &now,
			LastError:   `{"probe":true}`,
		}
		require.NoError(t, store.CreateWebhookDelivery(context.Background(), d))

		w := NewDeliveryWorker(store, slog.Default(), WithHTTPTransport(time.Second, time.Second, 2, 2))
		w.processBatch(context.Background())

		got := store.getDeliveries()[0]
		assert.NotEqual(t, domain.WebhookStatusDelivered, got.Status)
		assert.Contains(t, got.LastError, "private")
	})

	t.Run("SEC-030 a huge response body is read only up to the drain limit", func(t *testing.T) {
		var written atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			chunk := []byte(strings.Repeat("x", 64*1024))
			for range 4096 {
				n, err := w.Write(chunk)
				written.Add(int64(n))
				if err != nil {
					return
				}
			}
		}))
		defer srv.Close()

		store := &mockDeliveryStore{}
		now := time.Now().Add(-time.Second)
		d := &domain.WebhookDelivery{
			ID:          "sec-030-huge",
			WebhookURL:  srv.URL,
			Status:      domain.WebhookStatusPending,
			MaxAttempts: 1,
			NextRetryAt: &now,
			LastError:   `{"probe":true}`,
		}
		require.NoError(t, store.CreateWebhookDelivery(context.Background(), d))

		w := NewDeliveryWorker(store, slog.Default(),
			WithAllowPrivateEndpoints(true),
			WithHTTPTransport(5*time.Second, 5*time.Second, 2, 2))
		w.processBatch(context.Background())

		assert.Less(t, written.Load(), int64(256*1024*1024), "the sender is cut off long before it finishes a 256 MiB body")
	})

	t.Run("SEC-030 a receiver that never finishes the response is cut off at the timeout", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		defer close(release)

		store := &mockDeliveryStore{}
		now := time.Now().Add(-time.Second)
		d := &domain.WebhookDelivery{
			ID:          "sec-030-slow",
			WebhookURL:  srv.URL,
			Status:      domain.WebhookStatusPending,
			MaxAttempts: 1,
			NextRetryAt: &now,
			LastError:   `{"probe":true}`,
		}
		require.NoError(t, store.CreateWebhookDelivery(context.Background(), d))

		w := NewDeliveryWorker(store, slog.Default(),
			WithAllowPrivateEndpoints(true),
			WithHTTPTransport(500*time.Millisecond, 500*time.Millisecond, 2, 2))

		start := time.Now()
		w.processBatch(context.Background())
		assert.Less(t, time.Since(start), 10*time.Second, "delivery must give up at the client timeout")
	})

	t.Run("SEC-036 a failed delivery leaves the payload out of its error", func(t *testing.T) {
		const canary = "CANARY-EVENT-PAYLOAD"
		for name, handler := range map[string]http.HandlerFunc{
			"receiver error that echoes the body": func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write(body)
			},
			"receiver that drops the connection": func(w http.ResponseWriter, _ *http.Request) {
				hj, ok := w.(http.Hijacker)
				if !ok {
					return
				}
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			},
			"receiver that refuses the request": func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusForbidden)
			},
		} {
			t.Run(name, func(t *testing.T) {
				srv := httptest.NewServer(handler)
				defer srv.Close()

				store := &mockDeliveryStore{}
				now := time.Now().Add(-time.Second)
				d := &domain.WebhookDelivery{
					ID:          "sec-036",
					WebhookURL:  srv.URL,
					Status:      domain.WebhookStatusPending,
					MaxAttempts: 3,
					NextRetryAt: &now,
					Payload:     []byte(`{"event":"run.failed","card":"` + canary + `"}`),
				}
				require.NoError(t, store.CreateWebhookDelivery(context.Background(), d))

				w := NewDeliveryWorker(store, slog.Default(),
					WithAllowPrivateEndpoints(true),
					WithHTTPTransport(2*time.Second, 2*time.Second, 2, 2))
				w.processBatch(context.Background())

				got := store.getDeliveries()[0]
				assert.NotEqual(t, domain.WebhookStatusDelivered, got.Status)
				assert.NotEmpty(t, got.LastError, "a failed delivery records why it failed")
				assert.NotContains(t, got.LastError, canary)
			})
		}
	})
}
