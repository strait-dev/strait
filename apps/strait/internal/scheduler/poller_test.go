package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDelayedPoller_ActivatesDueRuns(t *testing.T) {
	t.Parallel()
	var totalActivated atomic.Int64
	ms := &mockPollerStore{
		activateDueRunsFn: func(_ context.Context, limit int) (int64, error) {
			assert.Equal(t, 1000,
				limit)

			totalActivated.Add(2)
			return 2, nil
		},
	}

	p := NewDelayedPoller(ms, slog.Default(), 50*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	p.Job().Run(ctx)
	require.GreaterOrEqual(t, totalActivated.
		Load(), int64(2))
}

func TestDelayedPoller_NoDueRuns(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	ms := &mockPollerStore{
		activateDueRunsFn: func(_ context.Context, _ int) (int64, error) {
			calls.Add(1)
			return 0, nil
		},
	}

	p := NewDelayedPoller(ms, slog.Default(), 50*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	p.Job().Run(ctx)
	require.NotEqual(t,
		0, calls.
			Load())
}

func TestDelayedPoller_ActivateError(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	ms := &mockPollerStore{
		activateDueRunsFn: func(_ context.Context, _ int) (int64, error) {
			calls.Add(1)
			return 0, errors.New("activate failed")
		},
	}

	p := NewDelayedPoller(ms, slog.Default(), 30*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	p.Job().Run(ctx)
	require.GreaterOrEqual(t, calls.
		Load(), int32(2),
	)
}

func TestDelayedPoller_UsesPromoterWhenConfigured(t *testing.T) {
	t.Parallel()
	var storeCalls atomic.Int32
	var promoterCalls atomic.Int32
	ms := &mockPollerStore{
		activateDueRunsFn: func(_ context.Context, _ int) (int64, error) {
			storeCalls.Add(1)
			return 0, nil
		},
	}
	promoter := &mockPollerStore{
		activateDueRunsFn: func(_ context.Context, limit int) (int64, error) {
			assert.Equal(t, 4,
				limit)

			promoterCalls.Add(1)
			return 0, nil
		},
	}

	NewDelayedPoller(ms, slog.Default(), time.Hour).
		WithPromoter(promoter).
		WithBatchLimit(4).
		poll(context.Background())
	require.EqualValues(t, 1,
		promoterCalls.
			Load())
	require.EqualValues(t, 0,
		storeCalls.
			Load())
}

func TestDelayedPoller_DrainsBoundedPagesPerTick(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	var totalActivated atomic.Int64
	ms := &mockPollerStore{
		activateDueRunsFn: func(_ context.Context, limit int) (int64, error) {
			assert.Equal(t, 3,
				limit)

			call := calls.Add(1)
			if call <= 2 {
				totalActivated.Add(3)
				return 3, nil
			}
			return 0, nil
		},
	}

	p := NewDelayedPoller(ms, slog.Default(), time.Hour).
		WithBatchLimit(3).
		WithMaxBatchesPerTick(4)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	p.poll(context.Background())
	p.Job().Run(ctx)
	require.EqualValues(t, 3,
		calls.Load())
	require.EqualValues(t, 6,
		totalActivated.
			Load(),
	)
}

func TestDelayedPoller_StopsAfterMaxBatchesPerTick(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	ms := &mockPollerStore{
		activateDueRunsFn: func(_ context.Context, _ int) (int64, error) {
			calls.Add(1)
			return 5, nil
		},
	}

	p := NewDelayedPoller(ms, slog.Default(), time.Hour).
		WithBatchLimit(5).
		WithMaxBatchesPerTick(3)

	p.poll(context.Background())
	require.EqualValues(t, 3,
		calls.Load())
}

func TestDelayedPoller_ClampsUnsafeDefaults(t *testing.T) {
	t.Parallel()
	p := NewDelayedPoller(&mockPollerStore{}, nil, 0)
	require.Positive(t, p.
		interval)
	require.NotNil(t, p.
		logger)
	require.Equal(t, defaultDelayedPollerBatchLimit,

		p.batchLimit,
	)
	require.Equal(t, defaultDelayedPollerMaxBatchesPerTick,

		p.maxBatchesPerTick,
	)
}

func TestTRIG121_DelayedPollerSleepsUntilTheNextRunIsDue(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-121 it passes when the next run is due and at least once an interval", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			due := []time.Duration{300 * time.Millisecond, 1700 * time.Millisecond}
			var released []time.Duration
			looks := 0
			st := &mockPollerStore{
				activateDueRunsFn: func(context.Context, int) (int64, error) {
					looks++
					var n int64
					for len(due) > 0 && time.Since(start) >= due[0] {
						released = append(released, time.Since(start))
						due = due[1:]
						n++
					}
					return n, nil
				},
				nextRunDelayFn: func(context.Context) (time.Duration, bool, error) {
					if len(due) == 0 {
						return 0, false, nil
					}
					return due[0] - time.Since(start), true, nil
				},
			}
			runJob(NewDelayedPoller(st, slog.Default(), time.Second).Job(), 3*time.Second+time.Millisecond)

			assert.Equal(t, []time.Duration{300 * time.Millisecond, 1700 * time.Millisecond}, released)
			assert.Equal(t, 5, looks, "at start, 0.3 s, 1.3 s, 1.7 s and 2.7 s")
		})
	})

	t.Run("TRIG-121 a backlog past the bound of one pass is taken by the next, not an interval later", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			backlog := int64(40)
			st := &mockPollerStore{
				activateDueRunsFn: func(_ context.Context, limit int) (int64, error) {
					n := min(backlog, int64(limit))
					backlog -= n
					return n, nil
				},
				nextRunDelayFn: func(context.Context) (time.Duration, bool, error) { return -time.Minute, backlog > 0, nil },
			}
			poller := NewDelayedPoller(st, slog.Default(), time.Second).WithBatchLimit(2).WithMaxBatchesPerTick(5)
			runJob(poller.Job(), 4*minJobWait)

			assert.Zero(t, backlog)
		})
	})

	t.Run("TRIG-121 after a pass or a look that failed it waits an interval", func(t *testing.T) {
		t.Parallel()
		for name, activateErr := range map[string]error{"pass": errors.New("database is away"), "look": nil} {
			synctest.Test(t, func(t *testing.T) {
				passes := 0
				st := &mockPollerStore{
					activateDueRunsFn: func(context.Context, int) (int64, error) {
						passes++
						return 0, activateErr
					},
					nextRunDelayFn: func(context.Context) (time.Duration, bool, error) {
						return -time.Minute, true, errors.New("database is away")
					},
				}
				runJob(NewDelayedPoller(st, slog.Default(), time.Second).Job(), 2*time.Second+time.Millisecond)

				assert.Equal(t, 3, passes, name)
			})
		}
	})
}
