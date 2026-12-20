package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/config"
	"strait/internal/telemetry"
)

// fakePoolStatter lets tests drive the sampler with deterministic counters.
type fakePoolStatter struct {
	mu              sync.Mutex
	acquired        int32
	maxConns        int32
	count           int64
	waitTotal       time.Duration
	emptyCountReads chan struct{}
}

func (f *fakePoolStatter) AcquiredConns() int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.acquired
}

func (f *fakePoolStatter) MaxConns() int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxConns
}

func (f *fakePoolStatter) EmptyAcquireCount() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.emptyCountReads != nil {
		select {
		case f.emptyCountReads <- struct{}{}:
		default:
		}
	}
	return f.count
}

func (f *fakePoolStatter) EmptyAcquireWaitTime() time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.waitTotal
}

func (f *fakePoolStatter) set(count int64, waitTotal time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.count, f.waitTotal = count, waitTotal
}

func (f *fakePoolStatter) setOccupancy(acquired, maxConns int32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquired, f.maxConns = acquired, maxConns
}

type snapshotPoolStatter struct {
	stats         PoolBackpressureStats
	snapshotReads atomic.Int32
	fallbackReads atomic.Int32
}

func (s *snapshotPoolStatter) BackpressureStats() PoolBackpressureStats {
	s.snapshotReads.Add(1)
	return s.stats
}

func (s *snapshotPoolStatter) AcquiredConns() int32 {
	s.fallbackReads.Add(1)
	return s.stats.AcquiredConns
}

func (s *snapshotPoolStatter) MaxConns() int32 {
	s.fallbackReads.Add(1)
	return s.stats.MaxConns
}

func (s *snapshotPoolStatter) EmptyAcquireCount() int64 {
	s.fallbackReads.Add(1)
	return s.stats.EmptyAcquireCount
}

func (s *snapshotPoolStatter) EmptyAcquireWaitTime() time.Duration {
	s.fallbackReads.Add(1)
	return s.stats.EmptyAcquireWaitTime
}

// Baseline tick (no delta) keeps shedding false.
func TestPoolBackpressureSampler_NoDeltaAdmits(t *testing.T) {
	t.Parallel()

	ps := &fakePoolStatter{}
	s := newPoolBackpressureSampler(ps, time.Second, dbBackpressureAcquireWaitThreshold)
	s.lastCount = ps.EmptyAcquireCount()
	s.lastWait = ps.EmptyAcquireWaitTime()

	s.sampleOnce()
	require.False(t, s.Shedding())

	// counters unchanged → no signal
}

// Avg wait below threshold keeps shedding false; at or above the threshold
// flips it to true.
func TestPoolBackpressureSampler_ThresholdGate(t *testing.T) {
	t.Parallel()

	ps := &fakePoolStatter{}
	s := newPoolBackpressureSampler(ps, time.Second, 50*time.Millisecond)
	s.lastCount = 0
	s.lastWait = 0

	// 10 acquires, total wait 400ms → avg 40ms (below threshold).
	ps.set(10, 400*time.Millisecond)
	s.sampleOnce()
	require.False(t, s.Shedding())

	// 5 more acquires, +300ms wait → avg 60ms in window (≥ threshold).
	ps.set(15, 700*time.Millisecond)
	s.sampleOnce()
	require.True(t, s.Shedding())

	// Wait subsides: next window adds counts but no extra wait → reset.
	ps.set(20, 700*time.Millisecond)
	s.sampleOnce()
	require.False(t, s.Shedding())
}

func TestPoolBackpressureStats_UsesSingleSnapshotWhenAvailable(t *testing.T) {
	t.Parallel()

	ps := &snapshotPoolStatter{stats: PoolBackpressureStats{
		AcquiredConns:        91,
		MaxConns:             100,
		EmptyAcquireCount:    10,
		EmptyAcquireWaitTime: time.Second,
	}}

	stats := poolBackpressureStats(ps)

	require.Equal(t, ps.stats, stats)
	require.EqualValues(t, 1, ps.snapshotReads.Load())
	require.EqualValues(t, 0, ps.fallbackReads.Load())
}

func TestPoolBackpressureSampler_UsesSingleSnapshotPerSample(t *testing.T) {
	t.Parallel()

	ps := &snapshotPoolStatter{stats: PoolBackpressureStats{
		EmptyAcquireCount:    10,
		EmptyAcquireWaitTime: time.Second,
	}}
	s := newPoolBackpressureSampler(ps, time.Second, 50*time.Millisecond)
	s.lastCount = 0
	s.lastWait = 0

	s.sampleOnce()

	require.True(t, s.Shedding())
	require.EqualValues(t, 1, ps.snapshotReads.Load())
	require.EqualValues(t, 0, ps.fallbackReads.Load())
}

// All concurrent readers must observe the same verdict: this is the property
// the old delta-in-middleware design failed to provide.
func TestPoolBackpressureSampler_ConcurrentReadsAreConsistent(t *testing.T) {
	t.Parallel()

	ps := &fakePoolStatter{}
	s := newPoolBackpressureSampler(ps, time.Second, 50*time.Millisecond)
	ps.set(0, 0)
	s.sampleOnce()

	// Force shedding state.
	ps.set(10, 1*time.Second) // avg = 100ms
	s.sampleOnce()
	require.True(t, s.Shedding())

	const fanout = 200
	var sheds atomic.Int32
	var wg sync.WaitGroup
	wg.Add(fanout)
	for range fanout {
		go func() {
			defer wg.Done()
			if s.Shedding() {
				sheds.Add(1)
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, fanout,
		sheds.Load())
}

// Stop must release the goroutine and not block on a second call.
func TestPoolBackpressureSampler_StopIsIdempotent(t *testing.T) {
	t.Parallel()

	ps := &fakePoolStatter{emptyCountReads: make(chan struct{}, 2)}
	s := newPoolBackpressureSampler(ps, 10*time.Millisecond, dbBackpressureAcquireWaitThreshold)
	s.Start(t.Context())
	waitForEmptyAcquireCountReads(t, ps.emptyCountReads, 2)
	s.Stop()
	s.Stop() // second call must not block or panic
}

func waitForEmptyAcquireCountReads(t *testing.T, ch <-chan struct{}, want int) {
	t.Helper()
	timeout := time.After(time.Second)
	for got := range want {
		select {
		case <-ch:
		case <-timeout:
			require.Failf(t, "test failure", "timed out waiting for %d EmptyAcquireCount reads, got %d", want, got)
		}
	}
}

// serveThroughGate sends one request through the admission middleware and
// reports whether the handler behind it ran.
func serveThroughGate(srv *Server, method string) (ran bool, status int) {
	handler := srv.dbBackpressure(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ran = true
		w.WriteHeader(http.StatusNoContent)
	}))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), method, "/v2/jobs", nil))
	return ran, w.Code
}

func TestDBBackpressure_NoPoolStatterAdmits(t *testing.T) {
	t.Parallel()

	ran, status := serveThroughGate(&Server{}, http.MethodPost)

	require.True(t, ran)
	require.Equal(t, http.StatusNoContent, status)
}

// Every concurrent request gets the same verdict from the sampler, whatever the
// number of callers: the earlier implementation admitted under load whenever
// another caller had just updated the baseline within the same instant.
func TestDBBackpressure_AllConcurrentRequestsAgreeUnderPressure(t *testing.T) {
	t.Parallel()

	ps := &fakePoolStatter{}
	ps.setOccupancy(0, 100) // occupancy clear, so the verdict is driven purely by the sampler
	srv := newGateServer(t, ps, config.Config{DBBackpressureMaxWait: time.Second})
	srv.dbGates.api.sampler = newPoolBackpressureSampler(ps, time.Second, 50*time.Millisecond)

	// Seed shedding=true via one synchronous sample tick.
	ps.set(10, 1*time.Second) // avg 100ms wait
	srv.dbGates.api.sampler.sampleOnce()
	require.True(t, srv.dbGates.api.sampler.Shedding())

	const fanout = 200
	var admitted atomic.Int32
	var wg sync.WaitGroup
	wg.Add(fanout)
	for range fanout {
		go func() {
			defer wg.Done()
			if ran, _ := serveThroughGate(srv, http.MethodPost); ran {
				admitted.Add(1)
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 0, admitted.Load())
}

// Occupancy over the class limit sheds regardless of the sampler verdict: the
// snapshot signal is an independent safety net.
func TestDBBackpressure_HighOccupancyShedsWithoutWait(t *testing.T) {
	t.Parallel()

	ps := &fakePoolStatter{}
	ps.setOccupancy(91, 100)
	srv := newGateServer(t, ps, config.Config{DBBackpressureOccupancyThreshold: 0.9, DBBackpressureReadOccupancyThreshold: 0.9})
	srv.dbGates.api.sampler = newPoolBackpressureSampler(ps, time.Second, 50*time.Millisecond)

	ran, status := serveThroughGate(srv, http.MethodPost)

	require.False(t, ran)
	require.Equal(t, http.StatusTooManyRequests, status)
}

func TestDBBackpressure_UsesConfiguredOccupancyThreshold(t *testing.T) {
	t.Parallel()

	ps := &fakePoolStatter{}
	ps.setOccupancy(95, 100)
	srv := newGateServer(t, ps, config.Config{DBBackpressureOccupancyThreshold: 0.98})

	ran, _ := serveThroughGate(srv, http.MethodPost)
	require.True(t, ran)

	ps.setOccupancy(99, 100)
	ran, status := serveThroughGate(srv, http.MethodPost)
	require.False(t, ran)
	require.Equal(t, http.StatusTooManyRequests, status)
}

func TestDBBackpressureMetric_RecordsOccupancyReason(t *testing.T) {
	t.Parallel()

	metrics, reader := newDBBackpressureMetricsHarness(t)
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		},
		Store:       &APIStoreMock{},
		Queue:       &mockQueue{},
		Metrics:     metrics,
		PoolStatter: newMockPoolStatter(24, 25),
	})
	closeOnCleanup(t, srv)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs/job-1/trigger", nil))

	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.EqualValues(t, 1, sumDBBackpressureMetric(t, reader, "occupancy"))
	require.EqualValues(t, 0, sumDBBackpressureMetric(t, reader, "acquire_wait"))
}

func TestDBBackpressureMetric_RecordsAcquireWaitReason(t *testing.T) {
	t.Parallel()

	metrics, reader := newDBBackpressureMetricsHarness(t)
	statter := newMockPoolStatter(2, 25)
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		},
		Store:       &APIStoreMock{},
		Queue:       &mockQueue{},
		Metrics:     metrics,
		PoolStatter: statter,
	})
	closeOnCleanup(t, srv)

	srv.dbGates.api.sampler.Stop()
	statter.emptyAcquire.Store(10)
	statter.emptyAcquireWait.Store(int64(time.Second))
	srv.dbGates.api.sampler.sampleOnce()

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/jobs/job-1/trigger", nil))

	require.Equal(t, http.StatusTooManyRequests, w.Code)
	require.EqualValues(t, 0, sumDBBackpressureMetric(t, reader, "occupancy"))
	require.EqualValues(t, 1, sumDBBackpressureMetric(t, reader, "acquire_wait"))
}

func newDBBackpressureMetricsHarness(t *testing.T) (*telemetry.Metrics, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	meter := provider.Meter("db-backpressure-metrics-harness")

	shed, err := meter.Int64Counter("strait_db_backpressure_shed_total")
	require.NoError(t, err)

	httpDuration, err := meter.Float64Histogram("strait_http_request_duration_seconds")
	require.NoError(t, err)

	httpInflight, err := meter.Int64UpDownCounter("strait_http_inflight_requests")
	require.NoError(t, err)

	return &telemetry.Metrics{
		DBBackpressureShed:   shed,
		HTTPRequestDuration:  httpDuration,
		HTTPInflightRequests: httpInflight,
	}, reader
}

func sumDBBackpressureMetric(t *testing.T, reader *sdkmetric.ManualReader, reason string) int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, inst := range sm.Metrics {
			if inst.Name != "strait_db_backpressure_shed_total" {
				continue
			}
			sum, ok := inst.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				v, present := dp.Attributes.Value(attribute.Key("reason"))
				if present && v.AsString() == reason {
					total += dp.Value
				}
			}
		}
	}
	return total
}

// A pool opens a connection when it has none free and room for more, and counts that as a wait too.
// It says how long Postgres takes to accept a connection, not that requests wait for each other.
func TestPoolBackpressureSamplerIgnoresAPoolThatGrows(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		before int32
		total  int32
		shed   bool
	}{
		{name: "REST-482 a slow connect while the pool has room sheds nothing", before: 6, total: 6},
		{name: "REST-482 the connect that fills the pool sheds nothing", before: 6, total: 7},
		{name: "REST-482 a wait for a connection of a full pool sheds", before: 7, total: 7, shed: true},
		{name: "REST-482 a pool that does not tell its size is taken as full", total: 0, shed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ps := &snapshotPoolStatter{stats: PoolBackpressureStats{
				MaxConns: 7, TotalConns: tc.total, EmptyAcquireCount: 1, EmptyAcquireWaitTime: 2 * dbBackpressureAcquireWaitThreshold,
			}}
			s := newPoolBackpressureSampler(ps, time.Second, dbBackpressureAcquireWaitThreshold)
			s.lastTotal = tc.before
			s.sampleOnce()
			require.Equal(t, tc.shed, s.Shedding())
		})
	}
}
