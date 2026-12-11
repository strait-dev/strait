package scheduler

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/queue"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type fakeBPSampler struct {
	calls  atomic.Int32
	lowest *int64
	err    error
}

func (f *fakeBPSampler) LowestAvailableTokens(context.Context) (tokens int64, ok bool, err error) {
	f.calls.Add(1)
	if f.lowest == nil {
		return 0, false, f.err
	}
	return *f.lowest, true, f.err
}

func TestBackpressureSampler_Disabled(t *testing.T) {
	t.Parallel()
	m, err := queue.Metrics()
	require.NoError(t, err)

	require.Nil(t, NewBackpressureSampler(nil, m, time.Second))
	require.Nil(t, NewBackpressureSampler(&fakeBPSampler{}, nil, time.Second))
	require.Nil(t, NewBackpressureSampler(&fakeBPSampler{}, m, 0))
}

func TestBackpressureSampler_TickCallsSampler(t *testing.T) {
	t.Parallel()
	// queue.Metrics is a process-wide sync.Once singleton; the fast path
	// is race-safe and does not need ResetMetricsForTest here (calling it
	// from t.Parallel subtests would race with other tests in the package
	// that read the singleton).
	m, err := queue.Metrics()
	require.NoError(t, err)

	fake := &fakeBPSampler{lowest: new(int64(7))}
	s := NewBackpressureSampler(fake, m, 15*time.Second)
	require.NotNil(t, s)

	s.Tick(context.Background())
	s.Tick(context.Background())
	require.EqualValues(t, 2, fake.calls.Load())
}

func TestBackpressureSampler_TickSwallowsError(t *testing.T) {
	t.Parallel()
	m, err := queue.Metrics()
	require.NoError(t, err)

	fake := &fakeBPSampler{err: errors.New("boom")}
	s := NewBackpressureSampler(fake, m, time.Second)
	s.Tick(context.Background())
	require.EqualValues(t, 1, fake.calls.Load())

	// must not panic
}

func TestBackpressureSampler_TickRecordsTheLowestBalance(t *testing.T) {
	t.Parallel()

	t.Run("OBS-059 one unlabeled value, the minimum across projects", func(t *testing.T) {
		t.Parallel()
		reader := sdkmetric.NewManualReader()
		gauge, err := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test").
			Int64Gauge("strait_test_tokens")
		require.NoError(t, err)
		fake := &fakeBPSampler{lowest: new(int64(1))}
		s := NewBackpressureSampler(fake, &queue.QueueMetrics{BackpressureTokensAvailable: gauge}, time.Second)

		s.Tick(context.Background())

		var collected metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &collected))
		require.Len(t, collected.ScopeMetrics, 1)
		data, ok := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Gauge[int64])
		require.True(t, ok)
		require.Len(t, data.DataPoints, 1)
		assert.EqualValues(t, 1, data.DataPoints[0].Value)
		assert.Zero(t, data.DataPoints[0].Attributes.Len())
	})
}

func TestBackpressureSampler_RunHonoursContext(t *testing.T) {
	var concWG conc.WaitGroup
	defer concWG.Wait()
	t.Parallel()
	m, err := queue.Metrics()
	require.NoError(t, err)

	fake := &fakeBPSampler{}
	s := NewBackpressureSampler(fake, m, 5*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		s.Job().Run(ctx)
		close(done)
	})
	deadline := time.Now().Add(time.Second)
	for fake.calls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	require.NotZero(t, fake.calls.Load())

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "Run did not exit after cancel")
	}
}
