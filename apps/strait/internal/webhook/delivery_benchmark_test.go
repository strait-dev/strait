package webhook

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
)

func BenchmarkDeliveryWorker_Throughput(b *testing.B) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	const total = 500
	ms := &mockDeliveryStore{
		listPendingFn: func(_ context.Context) ([]domain.WebhookDelivery, error) {
			deliveries := make([]domain.WebhookDelivery, 0, total)
			now := time.Now().Add(-time.Second)
			for i := range total {
				deliveries = append(deliveries, domain.WebhookDelivery{
					ID:          fmt.Sprintf("bench-%d", i),
					WebhookURL:  ts.URL,
					Status:      domain.WebhookStatusPending,
					MaxAttempts: 1,
					NextRetryAt: &now,
					LastError:   fmt.Sprintf(`{"i":%d}`, i),
				})
			}
			return deliveries, nil
		},
	}

	worker := NewDeliveryWorker(ms, slog.Default(), WithConcurrency(50))

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		worker.processBatch(context.Background())
	}

	elapsed := b.Elapsed()
	totalDeliveries := float64(b.N) * total
	deliveriesPerSec := totalDeliveries / elapsed.Seconds()
	b.ReportMetric(deliveriesPerSec, "deliveries/sec")
}

func BenchmarkDeliveryWorker_BatchThroughput(b *testing.B) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	const total = 500
	ms := &mockDeliveryStore{
		listPendingFn: func(_ context.Context) ([]domain.WebhookDelivery, error) {
			deliveries := make([]domain.WebhookDelivery, 0, total)
			now := time.Now().Add(-time.Second)
			for i := range total {
				deliveries = append(deliveries, domain.WebhookDelivery{
					ID:          fmt.Sprintf("bench-batch-%d", i),
					WebhookURL:  ts.URL, // all same URL
					Status:      domain.WebhookStatusPending,
					MaxAttempts: 1,
					NextRetryAt: &now,
					LastError:   fmt.Sprintf(`{"i":%d}`, i),
				})
			}
			return deliveries, nil
		},
	}

	worker := NewDeliveryWorker(ms, slog.Default(),
		WithConcurrency(50),
		WithBatchByURL(true),
		WithMaxBatchSize(50),
	)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		worker.processBatch(context.Background())
	}

	elapsed := b.Elapsed()
	totalDeliveries := float64(b.N) * total
	deliveriesPerSec := totalDeliveries / elapsed.Seconds()
	b.ReportMetric(deliveriesPerSec, "deliveries/sec")
}

func BenchmarkDeliveryWorker_TransportReuse(b *testing.B) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	const total = 100
	ms := &mockDeliveryStore{
		listPendingFn: func(_ context.Context) ([]domain.WebhookDelivery, error) {
			deliveries := make([]domain.WebhookDelivery, 0, total)
			now := time.Now().Add(-time.Second)
			for i := range total {
				deliveries = append(deliveries, domain.WebhookDelivery{
					ID:          fmt.Sprintf("bench-tr-%d", i),
					WebhookURL:  ts.URL,
					Status:      domain.WebhookStatusPending,
					MaxAttempts: 1,
					NextRetryAt: &now,
					LastError:   fmt.Sprintf(`{"i":%d}`, i),
				})
			}
			return deliveries, nil
		},
	}

	worker := NewDeliveryWorker(ms, slog.Default(),
		WithConcurrency(25),
		WithHTTPTransport(30*time.Second, time.Minute, 50, 25),
	)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		worker.processBatch(context.Background())
	}

	elapsed := b.Elapsed()
	totalDeliveries := float64(b.N) * total
	deliveriesPerSec := totalDeliveries / elapsed.Seconds()
	b.ReportMetric(deliveriesPerSec, "deliveries/sec")
}

// BenchmarkDeliveryWorker_BurstDials sends bursts of as many deliveries to one
// endpoint as the node allows at once, and reports how many new connections each
// burst opens. A transport that keeps fewer idle connections to a host than the
// node runs against it closes the rest after every burst and dials them again
// for the next, so dials/op is the cost of a transport sized below the host
// concurrency.
func BenchmarkDeliveryWorker_BurstDials(b *testing.B) {
	const hostConcurrency = 32

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// Held open long enough that a whole burst is in flight together.
		time.Sleep(5 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	rows := func(_ context.Context) ([]domain.WebhookDelivery, error) {
		now := time.Now().Add(-time.Second)
		deliveries := make([]domain.WebhookDelivery, 0, hostConcurrency)
		for i := range hostConcurrency {
			deliveries = append(deliveries, domain.WebhookDelivery{
				ID:          fmt.Sprintf("burst-%d", i),
				WebhookURL:  ts.URL,
				Status:      domain.WebhookStatusPending,
				MaxAttempts: 1,
				NextRetryAt: &now,
				LastError:   fmt.Sprintf(`{"i":%d}`, i),
			})
		}
		return deliveries, nil
	}

	cases := []struct {
		name string
		opts []DeliveryWorkerOption
	}{
		{"default_transport", nil},
		{"configured_idle_per_host=10", []DeliveryWorkerOption{WithHTTPTransport(30*time.Second, time.Minute, 100, 10)}},
		{"configured_idle_per_host=50", []DeliveryWorkerOption{WithHTTPTransport(30*time.Second, time.Minute, 100, 50)}},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			opts := append([]DeliveryWorkerOption{WithAllowPrivateEndpoints(true), WithConcurrency(hostConcurrency), WithHostConcurrency(hostConcurrency)}, tc.opts...)
			worker := NewDeliveryWorker(&mockDeliveryStore{listPendingFn: rows}, slog.New(slog.DiscardHandler), opts...)

			var dials atomic.Int64
			transport, ok := worker.client.Transport.(*http.Transport)
			if !ok {
				b.Fatalf("the delivery client has transport %T", worker.client.Transport)
			}
			dial := transport.DialContext
			transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
				dials.Add(1)
				return dial(ctx, network, addr)
			}

			// One burst opens the connections the later ones can reuse.
			worker.processBatch(context.Background())
			dials.Store(0)

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				worker.processBatch(context.Background())
			}
			b.ReportMetric(float64(dials.Load())/float64(b.N), "dials/op")
		})
	}
}
