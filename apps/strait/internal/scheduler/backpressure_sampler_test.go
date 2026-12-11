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
	calls       atomic.Int32
	lastSampleN atomic.Int32
	samples     []queue.TokenSample
	err         error
}

func (f *fakeBPSampler) SampleAvailableTokens(_ context.Context, sampleN int) ([]queue.TokenSample, error) {
	f.calls.Add(1)
	f.lastSampleN.Store(int32(sampleN)) //nolint:gosec // the test value is small
	return f.samples, f.err
}

func TestBackpressureSampler_Disabled(t *testing.T) {
	t.Parallel()
	m, err := queue.Metrics()
	require.NoError(t, err)

	require.Nil(t, NewBackpressureSampler(nil, m, time.Second, 0))
	require.Nil(t, NewBackpressureSampler(&fakeBPSampler{}, nil, time.Second, 0))
	require.Nil(t, NewBackpressureSampler(&fakeBPSampler{}, m, 0, 0))
}

func TestBackpressureSampler_TickCallsSampler(t *testing.T) {
	t.Parallel()
	// queue.Metrics is a process-wide sync.Once singleton; the fast path
	// is race-safe and does not need ResetMetricsForTest here (calling it
	// from t.Parallel subtests would race with other tests in the package
	// that read the singleton).
	m, err := queue.Metrics()
	require.NoError(t, err)

	fake := &fakeBPSampler{samples: []queue.TokenSample{
		{ProjectID: "proj-a", Tokens: 42},
		{ProjectID: "proj-b", Tokens: 7},
	}}
	s := NewBackpressureSampler(fake, m, 15*time.Second, 100)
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
	s := NewBackpressureSampler(fake, m, time.Second, 10)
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
		fake := &fakeBPSampler{samples: []queue.TokenSample{
			{ProjectID: "full", Tokens: 90},
			{ProjectID: "empty", Tokens: 1},
			{ProjectID: "low", Tokens: 3},
		}}
		s := NewBackpressureSampler(fake, &queue.QueueMetrics{BackpressureTokensAvailable: gauge}, time.Second, 100)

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
	s := NewBackpressureSampler(fake, m, 5*time.Millisecond, 1)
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
