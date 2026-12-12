package usage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestRecorder(t *testing.T, store CostStore, rdb redis.Cmdable) *RunCostRecorder {
	t.Helper()
	r := NewRunCostRecorder(store, rdb, nil)
	r.retryInitialDelay = time.Nanosecond
	r.retryMaxDelay = time.Nanosecond
	return r
}

func newMiniredisClient(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

func TestRunCostRecorder_Idempotency(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("USE-010 the same run recorded twice writes one row (redis gate)", func(t *testing.T) {
		t.Parallel()

		_, rdb := newMiniredisClient(t)
		store := newDurableFakeStore()
		r := newTestRecorder(t, store, rdb)

		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-1"))
		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-1"))

		assert.Len(t, store.records, 1)
		assert.Equal(t, 1, store.durableCalls, "the redis gate stops the second call before the store")
	})

	t.Run("USE-010 with no redis the durable store dedups by run id", func(t *testing.T) {
		t.Parallel()

		store := newDurableFakeStore()
		r := newTestRecorder(t, store, nil)

		require.NoError(t, r.RecordWorkerRunCost(ctx, "org-1", "proj-1", "run-1"))
		require.NoError(t, r.RecordWorkerRunCost(ctx, "org-1", "proj-1", "run-1"))

		assert.Len(t, store.records, 1)
		assert.Equal(t, 2, store.durableCalls)
	})

	t.Run("USE-010 a redis outage falls back to the durable dedup and still records once", func(t *testing.T) {
		t.Parallel()

		mr, rdb := newMiniredisClient(t)
		mr.Close()
		store := newDurableFakeStore()
		r := newTestRecorder(t, store, rdb)

		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-1"))
		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-1"))

		assert.Len(t, store.records, 1)
	})

	t.Run("USE-010 the redis claim expires after 48 hours", func(t *testing.T) {
		t.Parallel()

		_, rdb := newMiniredisClient(t)
		r := newTestRecorder(t, newDurableFakeStore(), rdb)

		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-ttl"))

		ttl, err := rdb.TTL(ctx, "strait:cost_recorded:run-ttl").Result()
		require.NoError(t, err)
		assert.Equal(t, costRecordedTTL, ttl)
	})

	t.Run("USE-011 two different runs are both recorded", func(t *testing.T) {
		t.Parallel()

		_, rdb := newMiniredisClient(t)
		store := newDurableFakeStore()
		r := newTestRecorder(t, store, rdb)

		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-A"))
		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-B"))

		assert.Len(t, store.records, 2)
	})

	t.Run("USE-012 an empty run id is refused and nothing is recorded", func(t *testing.T) {
		t.Parallel()

		_, rdb := newMiniredisClient(t)
		store := newFakeCostStore()
		r := newTestRecorder(t, store, rdb)

		require.ErrorIs(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", ""), ErrRunIDRequired)
		require.ErrorIs(t, r.RecordWorkerRunCost(ctx, "org-1", "proj-1", ""), ErrRunIDRequired)

		assert.Zero(t, store.upsertCalls, "an unguarded call could bill the same run twice")
	})

	t.Run("USE-012 an empty run id is refused without redis too", func(t *testing.T) {
		t.Parallel()

		store := newFakeCostStore()
		r := newTestRecorder(t, store, nil)

		require.ErrorIs(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", ""), ErrRunIDRequired)
		assert.Zero(t, store.upsertCalls)
	})
}

func TestRunCostRecorder_StoreFailures(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("USE-013 transient durable errors are retried before giving up", func(t *testing.T) {
		t.Parallel()

		store := newDurableFakeStore()
		store.failFirst = 2
		r := newTestRecorder(t, store, nil)

		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-retry"))

		assert.Equal(t, 3, store.durableCalls)
		assert.Len(t, store.records, 1)
	})

	t.Run("USE-013 after the attempts are spent the error wraps the cause", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("db down")
		store := newDurableFakeStore()
		store.failFirst = 100
		store.failWith = boom
		r := newTestRecorder(t, store, nil)
		r.maxRecordAttempts = 3

		err := r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-wrap")

		require.ErrorIs(t, err, boom)
		assert.Equal(t, 3, store.durableCalls)
		assert.Empty(t, store.records)
	})

	t.Run("USE-013 a failed write releases the redis claim so a later retry records", func(t *testing.T) {
		t.Parallel()

		_, rdb := newMiniredisClient(t)
		store := newDurableFakeStore()
		store.failFirst = 100
		r := newTestRecorder(t, store, rdb)
		r.maxRecordAttempts = 1

		require.Error(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-release"))

		store.failFirst = 0
		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-release"))
		assert.Len(t, store.records, 1)
	})

	t.Run("USE-013 a canceled context stops the retries", func(t *testing.T) {
		t.Parallel()

		store := newDurableFakeStore()
		store.failFirst = 100
		r := newTestRecorder(t, store, nil)
		r.retryInitialDelay = time.Hour
		r.retryMaxDelay = time.Hour
		cctx, cancel := context.WithCancel(ctx)
		cancel()

		err := r.RecordHTTPRunCost(cctx, "org-1", "proj-1", "run-cancel")

		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 1, store.durableCalls)
	})
}

func TestRunCostRecorder_ModesAndAttribution(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("USE-014 an http run records the flat rate with org and project attribution", func(t *testing.T) {
		t.Parallel()

		store := newDurableFakeStore()
		r := newTestRecorder(t, store, nil)

		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "proj-1", "run-http"))

		require.Len(t, store.records, 1)
		rec := store.records[0]
		assert.Equal(t, "org-1", rec.OrgID)
		assert.Equal(t, "proj-1", rec.ProjectID)
		assert.Equal(t, int64(1), rec.RunsCount)
		assert.Equal(t, HTTPCostPerRunMicrousd, rec.ComputeCostMicro)
		assert.Equal(t, []string{"http"}, store.modes)
		assert.NotEmpty(t, rec.ID, "the row needs an explicit id: the upsert passes every column")
	})

	t.Run("USE-014 a worker run records the worker rate", func(t *testing.T) {
		t.Parallel()

		store := newDurableFakeStore()
		r := newTestRecorder(t, store, nil)

		require.NoError(t, r.RecordWorkerRunCost(ctx, "org-1", "proj-1", "run-worker"))

		require.Len(t, store.records, 1)
		assert.Equal(t, WorkerCostPerRunMicrousd, store.records[0].ComputeCostMicro)
		assert.Equal(t, []string{"worker"}, store.modes)
	})

	t.Run("USE-014 RecordRunCost resolves the project's org and picks the rate by mode", func(t *testing.T) {
		t.Parallel()

		store := newDurableFakeStore()
		store.orgByProject["proj-1"] = "org-9"
		r := newTestRecorder(t, store, nil)

		require.NoError(t, r.RecordRunCost(ctx, "proj-1", "run-1", true))
		require.NoError(t, r.RecordRunCost(ctx, "proj-1", "run-2", false))

		require.Len(t, store.records, 2)
		assert.Equal(t, "org-9", store.records[0].OrgID)
		assert.Equal(t, []string{"worker", "http"}, store.modes)
	})

	t.Run("USE-014 a project with no org records its run cost", func(t *testing.T) {
		t.Parallel()

		store := newDurableFakeStore()
		r := newTestRecorder(t, store, nil)

		require.NoError(t, r.RecordRunCost(ctx, "proj-unknown", "run-1", false))

		require.Len(t, store.records, 1)
		assert.Empty(t, store.records[0].OrgID)
		assert.Equal(t, "proj-unknown", store.records[0].ProjectID)
		assert.Equal(t, HTTPCostPerRunMicrousd, store.records[0].ComputeCostMicro)
	})

	t.Run("USE-014 an org lookup failure is returned wrapped", func(t *testing.T) {
		t.Parallel()

		boom := errors.New("lookup failed")
		store := newDurableFakeStore()
		store.orgErr = boom
		r := newTestRecorder(t, store, nil)

		require.ErrorIs(t, r.RecordRunCost(ctx, "proj-1", "run-1", false), boom)
		assert.Empty(t, store.records)
	})

	t.Run("a nil recorder or an empty project records nothing", func(t *testing.T) {
		t.Parallel()

		store := newDurableFakeStore()
		r := newTestRecorder(t, store, nil)

		var nilRecorder *RunCostRecorder
		require.NoError(t, nilRecorder.RecordRunCost(ctx, "proj-1", "run-1", false))
		require.NoError(t, r.RecordRunCost(ctx, "", "run-1", false))
		require.NoError(t, r.RecordHTTPRunCost(ctx, "org-1", "", "run-1"))

		assert.Empty(t, store.records)
	})
}
