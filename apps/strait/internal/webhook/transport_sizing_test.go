package webhook

import (
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A node that runs hostConcurrency requests at once against one endpoint must
// keep that many idle connections to it, or every burst closes the extra ones
// and dials them again.
func TestDeliveryWorkerIdleConnectionsCoverHostConcurrency(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		opts         []DeliveryWorkerOption
		wantPerHost  int
		wantMinTotal int
	}{
		{
			name:        "the default transport follows a larger host concurrency",
			opts:        []DeliveryWorkerOption{WithHostConcurrency(32)},
			wantPerHost: 32,
		},
		{
			name:        "a configured per host limit below the host concurrency is raised to it",
			opts:        []DeliveryWorkerOption{WithHTTPTransport(time.Second, time.Minute, 100, 10), WithHostConcurrency(32)},
			wantPerHost: 32,
		},
		{
			name:        "the order of the options does not matter",
			opts:        []DeliveryWorkerOption{WithHostConcurrency(32), WithHTTPTransport(time.Second, time.Minute, 100, 10)},
			wantPerHost: 32,
		},
		{
			name:         "the total idle limit covers the per host limit",
			opts:         []DeliveryWorkerOption{WithHTTPTransport(time.Second, time.Minute, 20, 5), WithHostConcurrency(32)},
			wantPerHost:  32,
			wantMinTotal: 32,
		},
		{
			name:        "a configured limit above the host concurrency is kept",
			opts:        []DeliveryWorkerOption{WithHTTPTransport(time.Second, time.Minute, 100, 50), WithHostConcurrency(10)},
			wantPerHost: 50,
		},
		{
			name:        "the default host concurrency keeps the transport default",
			wantPerHost: 10,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			worker := NewDeliveryWorker(&mockDeliveryStore{}, slog.Default(), tc.opts...)
			transport, ok := worker.client.Transport.(*http.Transport)
			require.True(t, ok)
			assert.Equal(t, tc.wantPerHost, transport.MaxIdleConnsPerHost)
			if tc.wantMinTotal > 0 {
				assert.GreaterOrEqual(t, transport.MaxIdleConns, tc.wantMinTotal)
			}
		})
	}
}
