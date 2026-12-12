package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/queue"
)

type fakeDLQAgeOutStore struct {
	masked         int64
	err            error
	panicRun       bool
	oldestAge      float64
	oldestAgeErr   error
	calls          int
	oldestAgeCalls int
}

func (f *fakeDLQAgeOutStore) MaskOldDLQRows(_ context.Context, _ time.Duration, _ int) (int64, error) {
	f.calls++
	if f.panicRun {
		panic("dlq store panic")
	}
	return f.masked, f.err
}

func (f *fakeDLQAgeOutStore) OldestUnmaskedDLQAge(_ context.Context) (float64, error) {
	f.oldestAgeCalls++
	return f.oldestAge, f.oldestAgeErr
}

func TestDLQAgeOut_Defaults(t *testing.T) {
	t.Parallel()

	a := NewDLQAgeOut(&fakeDLQAgeOutStore{}, DLQAgeOutConfig{})
	assert.Equal(t, 24*
		time.Hour,
		a.interval,
	)
	assert.Equal(t, 30*
		24*time.
		Hour,
		a.retention)
	assert.Equal(t, 1000,
		a.batchLimit,
	)
}

func TestDLQAgeOut_RunOnceMasksRows(t *testing.T) {
	t.Parallel()

	s := &fakeDLQAgeOutStore{masked: 7, oldestAge: 42}
	a := NewDLQAgeOut(s, DLQAgeOutConfig{Retention: time.Hour, BatchLimit: 100})
	require.NoError(t,
		a.runOnce(
			context.
				Background()))
	assert.Equal(t, 1,
		s.calls)
	assert.EqualValues(t, 7,
		a.TotalMasked())
	assert.Equal(t, 1,
		s.oldestAgeCalls)
}

func TestDLQAgeOut_AccumulatesAcrossCycles(t *testing.T) {
	t.Parallel()

	s := &fakeDLQAgeOutStore{masked: 3}
	a := NewDLQAgeOut(s, DLQAgeOutConfig{})
	_ = a.runOnce(context.Background())
	_ = a.runOnce(context.Background())
	assert.EqualValues(t, 6,
		a.TotalMasked())
}

func TestDLQAgeOut_StoreErrorPropagates(t *testing.T) {
	t.Parallel()

	s := &fakeDLQAgeOutStore{err: errors.New("locked")}
	a := NewDLQAgeOut(s, DLQAgeOutConfig{})
	assert.Error(t, a.runOnce(context.
		Background()))
}

func TestDLQAgeOut_OldestAgeSampleErrorDoesNotFailRun(t *testing.T) {
	t.Parallel()

	s := &fakeDLQAgeOutStore{oldestAgeErr: errors.New("age sample failed")}
	a := NewDLQAgeOut(s, DLQAgeOutConfig{})

	require.NoError(t, a.runOnce(context.Background()))
	assert.Equal(t, 1, s.oldestAgeCalls)
}

//nolint:paralleltest // swaps the global meter provider and resets the queue metrics
func TestDLQAgeOut_RecordsOldestUnmaskedAgeMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	originalProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	queue.ResetMetricsForTest()
	t.Cleanup(func() {
		queue.ResetMetricsForTest()
		otel.SetMeterProvider(originalProvider)
		require.NoError(t, provider.Shutdown(context.Background()))
	})

	s := &fakeDLQAgeOutStore{oldestAge: 123.5}
	a := NewDLQAgeOut(s, DLQAgeOutConfig{})

	require.NoError(t, a.runOnce(context.Background()))
	assert.Equal(t, 1, s.oldestAgeCalls)
	assert.InDelta(t, 123.5, dlqOldestAgeMetricValue(t, reader), 0)
}

func TestDLQAgeOut_PanicReturnsError(t *testing.T) {
	t.Parallel()

	s := &fakeDLQAgeOutStore{panicRun: true}
	a := NewDLQAgeOut(s, DLQAgeOutConfig{})
	require.Error(t, a.
		runOnce(context.
			Background()))
	require.EqualValues(t, 1,
		a.Iterations())
}

func TestDLQAgeOut_LockNotAcquired(t *testing.T) {
	t.Parallel()

	s := &fakeDLQAgeOutStore{masked: 5}
	locker := &fakeLocker{acquireOK: false}
	a := NewDLQAgeOut(s, DLQAgeOutConfig{}).WithAdvisoryLocker(locker)
	_ = a.runOnce(context.Background())
	assert.Equal(t, 0,
		s.calls)
}

func TestDLQAgeOut_LockAcquiredAndReleased(t *testing.T) {
	t.Parallel()

	s := &fakeDLQAgeOutStore{masked: 5}
	locker := &fakeLocker{acquireOK: true}
	a := NewDLQAgeOut(s, DLQAgeOutConfig{}).WithAdvisoryLocker(locker)
	_ = a.runOnce(context.Background())
	assert.False(t, !locker.
		acquired ||
		!locker.released,
	)
}

func TestDLQAgeOut_RunExitsOnCancel(t *testing.T) {
	t.Parallel()

	var concWG conc.WaitGroup
	defer concWG.Wait()
	s := &fakeDLQAgeOutStore{}
	a := NewDLQAgeOut(s, DLQAgeOutConfig{Interval: 5 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		a.Job().Run(ctx)
		close(done)
	})
	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		require.Fail(t, "did not exit")
	}
}

func dlqOldestAgeMetricValue(t *testing.T, reader *sdkmetric.ManualReader) float64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "strait_queue_dlq_oldest_unmasked_age_seconds" {
				continue
			}
			gauge, ok := metric.Data.(metricdata.Gauge[float64])
			require.True(t, ok)
			require.NotEmpty(t, gauge.DataPoints)
			return gauge.DataPoints[len(gauge.DataPoints)-1].Value
		}
	}
	require.FailNow(t, "dlq oldest unmasked age metric not collected")
	return 0
}
