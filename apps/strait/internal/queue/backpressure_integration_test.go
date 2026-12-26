//go:build integration

package queue_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/queue"
	"strait/internal/testutil"
)

func TestBackpressure_FirstConsumeSucceeds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mustClean(t, ctx)

	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    5,
		DefaultRefillPerSec: 1,
	}, true)
	assert.NoError(t, bp.TryConsume(ctx,
		testutil.ID("proj-bp-first"),
	))
}

func TestBackpressure_ExhaustionThrottles_RUNS195(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mustClean(t, ctx)

	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    3,
		DefaultRefillPerSec: 1,
	}, true)
	project := testutil.ID("proj-bp-exhaust")

	// Consume 3 tokens: all should succeed.
	for range 3 {
		require.NoError(t, bp.TryConsume(
			ctx, project,
		))
	}
	// 4th should throttle.
	err := bp.TryConsume(ctx, project)
	thr, ok := queue.AsThrottled(err)
	require.True(t, ok)
	assert.Positive(t, thr.RetryAfter)
}

func TestBackpressure_ProjectIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mustClean(t, ctx)

	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    1,
		DefaultRefillPerSec: 1,
	}, true)
	require.NoError(t, bp.TryConsume(
		ctx, testutil.ID("proj-bp-iso-a"),
	))

	// Project A drains its bucket.

	if _, ok := queue.AsThrottled(bp.TryConsume(ctx, testutil.ID("proj-bp-iso-a"))); !ok {
		assert.Fail(t,

			"A should be throttled")
	}
	assert.NoError(t, bp.TryConsume(ctx,
		testutil.ID("proj-bp-iso-b"),
	))

	// Project B unaffected.
}

func TestBackpressure_RefillAfterWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mustClean(t, ctx)

	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    1,
		DefaultRefillPerSec: 10, // 10/sec → 100ms per token
	}, true)
	project := testutil.ID("proj-bp-refill")
	require.NoError(t, bp.TryConsume(
		ctx, project,
	))

	if _, ok := queue.AsThrottled(bp.TryConsume(ctx, project)); !ok {
		require.Fail(t,

			"expected throttle after drain")
	}

	// Wait 250ms: at 10/sec that's 2 tokens worth of refill.
	time.Sleep(250 * time.Millisecond)
	assert.NoError(t, bp.TryConsume(ctx,
		project,
	))
}

func TestBackpressure_PreservesPartialRefillAcrossSuccessfulConsume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mustClean(t, ctx)

	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    2,
		DefaultRefillPerSec: 2, // 2/sec -> 500ms per token
	}, true)
	project := testutil.ID("proj-bp-partial-refill")

	require.NoError(t, bp.TryConsume(ctx, project))

	// This consumes the second burst token before a full refill token is earned.
	// The bucket must keep the partial refill time instead of resetting
	// last_refill_at, otherwise steady traffic below the configured refill rate
	// slowly starves itself.
	time.Sleep(350 * time.Millisecond)
	require.NoError(t, bp.TryConsume(ctx, project))

	time.Sleep(250 * time.Millisecond)
	require.NoError(t, bp.TryConsume(ctx, project))
}

// setBucket stores a bucket as a process left it, idle for the given time.
func setBucket(t *testing.T, ctx context.Context, project string, tokens, maxTokens, perSecond int, idle time.Duration) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO project_rate_limits (project_id, tokens, max_tokens, refill_per_sec, last_refill_at, updated_at)
		VALUES ($1, $2, $3, $4, now() - $5::interval, now())`, project, tokens, maxTokens, perSecond, idle)
	require.NoError(t, err)
}

// Each take of a busy project refills its bucket for the few milliseconds since the one before.
func TestBackpressureRefill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{DefaultMaxTokens: 1000, DefaultRefillPerSec: 500, LocalLeaseSize: 1}, true)

	for _, tc := range []struct {
		name                         string
		tokens, maxTokens, perSecond int
		idle                         time.Duration
		// wantTokens is the balance after one take, and wantKept the earning time left for the next.
		wantTokens int
		wantKept   float64
	}{
		{name: "the part of a token a take cannot use counts for the next", maxTokens: 1000, perSecond: 1, idle: 2500 * time.Millisecond, wantTokens: 1, wantKept: 0.5},
		{name: "a full bucket earns nothing", tokens: 10, maxTokens: 10, perSecond: 1, idle: 2500 * time.Millisecond, wantTokens: 9},
		{name: "a bucket idle for a year is full", maxTokens: 1000, perSecond: 1000, idle: 365 * 24 * time.Hour, wantTokens: 999},
	} {
		t.Run("RUNS-195 "+tc.name, func(t *testing.T) {
			project := testutil.ID("proj-bp-refill " + tc.name)
			setBucket(t, ctx, project, tc.tokens, tc.maxTokens, tc.perSecond, tc.idle)

			require.NoError(t, bp.TryConsume(ctx, project))

			var tokens int
			var kept float64
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT tokens, EXTRACT(EPOCH FROM updated_at - last_refill_at)::float8 FROM project_rate_limits WHERE project_id = $1`,
				project).Scan(&tokens, &kept))
			assert.Equal(t, tc.wantTokens, tokens)
			assert.InDelta(t, tc.wantKept, kept, 0.3)
		})
	}
}

func TestBackpressure_DisabledIsNoOp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mustClean(t, ctx)

	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    1,
		DefaultRefillPerSec: 1,
	}, false)
	// Hammer 1000 times; none should throttle.
	for range 1000 {
		require.NoError(t, bp.TryConsume(
			ctx, testutil.ID("proj-bp-off"),
		),
		)
	}
}

func TestBackpressure_ConcurrentConsumers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)

	bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens:    10,
		DefaultRefillPerSec: 0, // no refill so the cap is deterministic within the run
	}, true)
	project := testutil.ID("proj-bp-concurrent")

	var allowed, throttled atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 5 {
				err := bp.TryConsume(ctx, project)
				if err == nil {
					allowed.Add(1)
				} else if _, ok := queue.AsThrottled(err); ok {
					throttled.Add(1)
				}
			}
		})
	}
	wg.Wait()

	// With max=10 and zero refill, we should see exactly 10 allowed
	// plus some slack for the first-insert path which also decrements.
	total := allowed.Load() + throttled.Load()
	assert.EqualValues(t, 100, total)
	assert.False(t, allowed.
		Load() <
		1 || allowed.
		Load() >
		12)

	// Allowed should be at least 1 and at most ~max_tokens + small slack.
}

// The gauge reports the emptiest bucket, so an idle project that has refilled
// since it ran dry must not hold the minimum down.
func TestBackpressure_SampleReadsLowestRefilledBalanceFirst(t *testing.T) {
	t.Run("OBS-059 lowest balance across projects with refill earned", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		mustClean(t, ctx)

		bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{DefaultMaxTokens: 10}, true)
		insert := func(name string, tokens, refillPerSec int) {
			id := testutil.ID(name)
			_, err := testDB.Pool.Exec(ctx, `
				INSERT INTO project_rate_limits (project_id, tokens, max_tokens, refill_per_sec, last_refill_at, updated_at)
				VALUES ($1, $2, 10, $3, NOW() - INTERVAL '1 hour', NOW() - INTERVAL '1 hour')`,
				id, tokens, refillPerSec)
			require.NoError(t, err)
		}
		insert("proj-bp-sample-refilled", 0, 1)
		insert("proj-bp-sample-low", 3, 0)
		insert("proj-bp-sample-high", 9, 0)

		lowest, ok, err := bp.LowestAvailableTokens(ctx)
		require.NoError(t, err)
		require.True(t, ok)
		assert.EqualValues(t, 3, lowest)
	})

	t.Run("OBS-090 with no bucket there is no balance to report", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		mustClean(t, ctx)

		bp := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{}, true)
		_, ok, err := bp.LowestAvailableTokens(ctx)
		require.NoError(t, err)
		assert.False(t, ok)
	})
}
