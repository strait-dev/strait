package store

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEvaluatePoolRecommendations(t *testing.T) {
	t.Parallel()

	state := &poolTuningState{lastWaitCount: -1}

	for range poolAdviceSampleConsistencyMin - 1 {
		recs := evaluatePoolRecommendations(poolSnapshot{Acquired: 25, Idle: 5, Total: 25, WaitCount: 0}, 25, 5, state)
		require.Empty(t,
			recs)
	}

	recs := evaluatePoolRecommendations(poolSnapshot{Acquired: 25, Idle: 0, Total: 25, WaitCount: 2, WaitDuration: 100 * time.Millisecond}, 25, 5, state)
	require.Len(t,
		recs, 2)

	wants := map[string]bool{
		adviceLargerPool:   false,
		advicePoolPressure: false,
	}
	for _, rec := range recs {
		if _, ok := wants[rec]; ok {
			wants[rec] = true
		}
	}

	for _, seen := range wants {
		require.True(t,
			seen)
	}
}

func TestEvaluatePoolRecommendations_DoesNotTreatIdleWaitCountAsPressure(t *testing.T) {
	t.Parallel()

	state := &poolTuningState{lastWaitCount: 100}
	recs := evaluatePoolRecommendations(poolSnapshot{
		Acquired:  2,
		Idle:      48,
		Total:     50,
		WaitCount: 101,
	}, 50, 10, state)

	for _, rec := range recs {
		require.NotEqual(t, advicePoolPressure,

			rec)
	}
}

func TestEvaluatePoolRecommendations_AcquireLatencyEvidenceIsPressure(t *testing.T) {
	t.Parallel()

	state := &poolTuningState{lastWaitCount: 100, lastWaitDuration: time.Second}
	recs := evaluatePoolRecommendations(poolSnapshot{
		Acquired:     10,
		Idle:         0,
		Total:        50,
		WaitCount:    101,
		WaitDuration: time.Second + poolAdviceMinWait,
	}, 50, 10, state)
	require.False(t,
		len(recs) !=
			1 || recs[0] != advicePoolPressure,
	)
}

func TestEvaluatePoolRecommendations_HealthyPools(t *testing.T) {
	t.Parallel()

	t.Run("DB-169 opening connections in a pool with room is no pressure", func(t *testing.T) {
		t.Parallel()
		state := &poolTuningState{lastWaitCount: 0}
		require.Empty(t, evaluatePoolRecommendations(poolSnapshot{
			Acquired: 1, Idle: 2, Total: 3, WaitCount: 10, WaitDuration: 60 * time.Millisecond,
		}, 15, 0, state))
	})
	t.Run("DB-169 one short wait for a small pool that is full is no pressure", func(t *testing.T) {
		t.Parallel()
		state := &poolTuningState{lastWaitCount: 0}
		require.Empty(t, evaluatePoolRecommendations(poolSnapshot{
			Acquired: 4, Total: 4, WaitCount: 1, WaitDuration: time.Millisecond,
		}, 4, 0, state))
	})
}

// The advice names the variable an operator changes, so each name must be one the server reads.
func TestPoolTunerNamesTheSettingOfItsPool(t *testing.T) {
	t.Parallel()
	for class, want := range map[PoolClass]string{
		PoolShared: "DB_MAX_CONNS", PoolAPI: "DB_API_MAX_CONNS", PoolTrigger: "DB_TRIGGER_MAX_CONNS",
		PoolDispatch: "DB_DISPATCH_MAX_CONNS", PoolTimer: "DB_TIMER_MAX_CONNS", PoolBackground: "DB_BACKGROUND_MAX_CONNS",
		PoolAnalytics: "DB_ANALYTICS_MAX_CONNS", PoolLocks: "DB_LOCK_MAX_CONNS",
	} {
		require.Equal(t, want, newTestPoolTuner().Named(class).setting)
	}
}

func newTestPoolTuner() *PoolTuner {
	return &PoolTuner{logger: slog.New(slog.DiscardHandler), setting: "DB_MAX_CONNS"}
}

func TestEvaluatePoolRecommendations_ResetsStreaks(t *testing.T) {
	t.Parallel()

	state := &poolTuningState{lastWaitCount: -1}

	_ = evaluatePoolRecommendations(poolSnapshot{Acquired: 25, Idle: 5, Total: 25, WaitCount: 0}, 25, 5, state)
	_ = evaluatePoolRecommendations(poolSnapshot{Acquired: 10, Idle: 1, Total: 25, WaitCount: 0}, 25, 5, state)
	require.Equal(t, 0, state.
		acquiredAtMaxStreak)
	require.Equal(t, 0, state.
		idleAtMaxStreak)
}

func BenchmarkEvaluatePoolRecommendationsIdleWaitCount(b *testing.B) {
	state := &poolTuningState{lastWaitCount: 100}
	snapshot := poolSnapshot{
		Acquired:  2,
		Idle:      48,
		Total:     50,
		WaitCount: 101,
	}

	b.ReportAllocs()
	for b.Loop() {
		recs := evaluatePoolRecommendations(snapshot, 50, 10, state)
		for _, rec := range recs {
			if rec == advicePoolPressure {
				b.Fatal("idle wait count classified as pressure")
			}
		}
	}
}
