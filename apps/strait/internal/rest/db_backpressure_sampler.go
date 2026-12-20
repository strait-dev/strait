package rest

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"

	"strait/internal/telemetry"
)

// poolBackpressureSampler decouples the connection-pool acquire-wait signal
// from the per-request admission decision so all concurrent requests observe a
// consistent shed/admit verdict.
//
// The earlier implementation computed deltaCount = currentCount - lastCount
// inside the middleware under a mutex and then immediately updated lastCount.
// Under N concurrent requests, only the first request sees the real delta; all
// others (microseconds later) read a near-zero delta against the just-updated
// baseline and admit themselves, even when the underlying pool is in
// active wait. That defeated the whole purpose of acquire-wait-aware shedding
// during the steady-state benchmark.
//
// The sampler fixes this by running a single goroutine that polls the pool's
// cumulative acquire counters on a fixed interval, computes the average wait
// over the elapsed window, and publishes a boolean verdict via an atomic. The
// middleware just reads the atomic, so 1 VU and 1,000 VUs see the same answer
// at the same instant.
type poolBackpressureSampler struct {
	poolStatter PoolStatter
	interval    time.Duration
	threshold   time.Duration

	// shedding is the published admission verdict. Read by the middleware
	// (one atomic load per request); written exclusively by run() on each
	// tick.
	shedding atomic.Bool

	// Last sampled cumulative counter / wait time. Read and written only by
	// run(); no synchronization needed because there is exactly one writer.
	lastCount int64
	lastWait  time.Duration
	lastTotal int32

	// loops is nil until Start.
	loops *tick.Scope
}

const (
	// defaultPoolBackpressureSampleInterval is short enough to react to a
	// load spike within ~one tick yet sparse enough that the sampler itself
	// adds no measurable load.
	defaultPoolBackpressureSampleInterval = 100 * time.Millisecond

	// dbBackpressureAcquireWaitThreshold is the per-acquire average wait
	// above which we 503 incoming requests. 50ms is well below the request
	// timeout but a clear signal that the pool is contended.
	dbBackpressureAcquireWaitThreshold = 50 * time.Millisecond
)

func newPoolBackpressureSampler(ps PoolStatter, interval, threshold time.Duration) *poolBackpressureSampler {
	if interval <= 0 {
		interval = defaultPoolBackpressureSampleInterval
	}
	if threshold <= 0 {
		threshold = dbBackpressureAcquireWaitThreshold
	}
	return &poolBackpressureSampler{
		poolStatter: ps,
		interval:    interval,
		threshold:   threshold,
	}
}

// Start begins sampling. Call it at most once, before Stop. The sampler runs until
// Stop is called or ctx ends.
func (s *poolBackpressureSampler) Start(ctx context.Context) {
	s.loops = tick.Open(ctx, 1)
	s.loops.Go("database-pool-sampler", func(ctx context.Context) (tick.None, error) {
		s.run(ctx)
		return tick.None{}, nil
	})
}

// Stop halts the sampler and blocks until the goroutine has exited. Safe to
// call multiple times, and without a Start.
func (s *poolBackpressureSampler) Stop() {
	if s.loops == nil {
		return
	}
	s.loops.Cancel()
	if err := s.loops.Close(context.Background()); err != nil {
		slog.Error("database pool sampler failed", fieldError, err)
	}
}

// Shedding returns true when the most recent sample window showed acquire-wait
// pressure exceeding the threshold. False until the first non-trivial sample
// completes (initial window establishes the baseline).
func (s *poolBackpressureSampler) Shedding() bool {
	return s.shedding.Load()
}

func (s *poolBackpressureSampler) run(ctx context.Context) {
	// The first window runs from the baseline until the next tick. There is no
	// delta before it ends, so requests are admitted.
	baselined := s.runPass(s.readBaseline)

	t := time.NewTicker(s.interval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if baselined {
				s.runPass(s.sampleOnce)
			} else {
				baselined = s.runPass(s.readBaseline)
			}
		}
	}
}

// runPass runs one read of the pool and reports whether it finished. A read that
// panicked says nothing about the pool, so requests are admitted, as they are
// before the first window: the last verdict would otherwise stand, and a pool
// that can no longer be read would refuse requests until the next restart.
func (s *poolBackpressureSampler) runPass(read func()) bool {
	if telemetry.RunRecovered("database pool sampler", read) {
		s.shedding.Store(false)
		return false
	}
	return true
}

// readBaseline stores the cumulative counters the first window starts from.
func (s *poolBackpressureSampler) readBaseline() {
	stats := poolBackpressureStats(s.poolStatter)
	s.lastCount = stats.EmptyAcquireCount
	s.lastWait = stats.EmptyAcquireWaitTime
	s.lastTotal = stats.TotalConns
}

// sampleOnce reads the current cumulative counters, computes the average wait
// over the window since the last sample, and publishes the shed/admit verdict.
// Pulled out so unit tests can drive the sampler synchronously without timing
// dependencies.
//
// The pool counts the opening of a connection as a wait. While it opens connections, a wait says
// how long the database takes to accept one and not that requests wait for each other, so a window
// in which the pool grew, or still could, sheds nothing: one slow connect on a busy host refused
// every request of the next 100 ms with the pool nearly idle.
func (s *poolBackpressureSampler) sampleOnce() {
	stats := poolBackpressureStats(s.poolStatter)
	count := stats.EmptyAcquireCount
	wait := stats.EmptyAcquireWaitTime
	deltaCount := count - s.lastCount
	deltaWait := wait - s.lastWait
	growing := stats.TotalConns > s.lastTotal || (stats.TotalConns > 0 && stats.TotalConns < stats.MaxConns)
	s.lastCount = count
	s.lastWait = wait
	s.lastTotal = stats.TotalConns

	if growing || deltaCount <= 0 || deltaWait <= 0 {
		s.shedding.Store(false)
		return
	}
	avgWait := deltaWait / time.Duration(deltaCount)
	s.shedding.Store(avgWait >= s.threshold)
}
