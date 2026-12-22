package logdrain

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/domain"
)

// relayPass is as many entries as one pass of the event relay hands over with its default batch.
const relayPass = 500

// slowSIEM takes a request after a while.
type slowSIEM struct {
	takes time.Duration

	mu       sync.Mutex
	requests int
}

func (s *slowSIEM) RoundTrip(req *http.Request) (*http.Response, error) {
	select {
	case <-time.After(s.takes):
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests++
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

// slowDrain is a started drain with the default batch, and a count of what it dropped.
func slowDrain(t *testing.T, takes time.Duration) (drain *AuditSIEMDrain, dropped func() int64) {
	t.Helper()
	reader := metric.NewManualReader()
	counter, err := metric.NewMeterProvider(metric.WithReader(reader)).Meter("test").Int64Counter("dropped")
	require.NoError(t, err)
	drain = NewAuditSIEMDrain("https://siem.example.com", "tok", 0, 0)
	drain.logger = slog.New(slog.DiscardHandler)
	drain.client = &http.Client{Transport: &slowSIEM{takes: takes}}
	drain.SetDroppedCounter(counter)
	drain.Start(context.Background())
	t.Cleanup(func() { drain.Stop(context.Background()) })
	return drain, func() int64 {
		var metrics metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &metrics))
		var total int64
		for _, scope := range metrics.ScopeMetrics {
			for _, m := range scope.Metrics {
				if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
					for _, point := range sum.DataPoints {
						total += point.Value
					}
				}
			}
		}
		return total
	}
}

func passOf(n int) []domain.AuditEvent {
	entries := make([]domain.AuditEvent, n)
	for i := range entries {
		entries[i] = domain.AuditEvent{ID: fmt.Sprintf("ev-%d", i)}
	}
	return entries
}

func TestAuditSIEMDrain_TakesThePassesOfTheRelay(t *testing.T) {
	t.Parallel()

	t.Run("passes that follow each other while a request is under way lose nothing", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			drain, dropped := slowDrain(t, time.Second)
			started := time.Now()
			for range 5 {
				drain.Enqueue(t.Context(), passOf(relayPass)...)
			}
			assert.Zero(t, dropped())
			assert.Zero(t, time.Since(started), "there was room, so nobody waited")
		})
	})

	t.Run("a pass larger than the buffer waits for room", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			drain, dropped := slowDrain(t, 50*time.Millisecond)
			drain.Enqueue(t.Context(), passOf(minSIEMBufferSize+1000)...)
			assert.Zero(t, dropped())
		})
	})

	t.Run("an endpoint that hangs holds the relay up for a tenth of the time at most", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			drain, dropped := slowDrain(t, time.Hour)
			started := time.Now()
			drain.Enqueue(t.Context(), passOf(minSIEMBufferSize+relayPass)...)
			assert.LessOrEqual(t, time.Since(started), siemMaxWait)
			assert.Positive(t, dropped(), "what never found room is counted")

			var waited time.Duration
			started = time.Now()
			for time.Since(started) < time.Minute {
				before := time.Now()
				drain.Enqueue(t.Context(), passOf(relayPass)...)
				waited += time.Since(before)
				time.Sleep(35 * time.Millisecond)
			}
			assert.LessOrEqual(t, waited, siemMaxWait+time.Minute/siemWaitShare+time.Second)
		})
	})

	t.Run("a context that has ended does not wait", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			drain, dropped := slowDrain(t, time.Hour)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			started := time.Now()
			drain.Enqueue(ctx, passOf(minSIEMBufferSize+relayPass)...)
			assert.Zero(t, time.Since(started))
			assert.Positive(t, dropped())
		})
	})
}
