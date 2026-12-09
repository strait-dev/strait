//go:build integration

package usage_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"
	"strait/internal/usage"

	"github.com/jackc/pgx/v5"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// quiet keeps a node's maintenance out of the way, so a test sees the lease rows exactly
// as admissions left them.
var quiet = usage.LeaseOptions{Tick: time.Hour, TTL: time.Hour, Idle: time.Hour}

// leasingNode is one server process: a Service with its lease loop running. stop drains it.
func leasingNode(t *testing.T, limits string, opts usage.LeaseOptions) (*usage.Service, func()) {
	t.Helper()
	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: testDB.Pool, Limits: parsed, Leases: opts})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	var wg conc.WaitGroup
	wg.Go(func() { done <- svc.RunLeases(ctx) })
	stop := sync.OnceFunc(func() {
		cancel()
		require.NoError(t, <-done)
		wg.Wait()
	})
	t.Cleanup(stop)
	return svc, stop
}

func admit(t *testing.T, svc *usage.Service, project string, amount int64) error {
	t.Helper()
	return inTx(t, func(tx pgx.Tx) error {
		_, err := svc.Admit(t.Context(), tx, project, usage.MeterRuns, amount)
		return err
	})
}

// warm admits single runs until one is counted on a lease, which leaves usage_daily
// alone, and returns how many it admitted.
func warm(t *testing.T, svc *usage.Service, project string) int64 {
	t.Helper()
	for admitted := int64(1); admitted <= 50; admitted++ {
		before := usedTotal(t, testDB.Pool, project, usage.MeterRuns)
		require.NoError(t, admit(t, svc, project, 1))
		if usedTotal(t, testDB.Pool, project, usage.MeterRuns) == before {
			return admitted
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.FailNow(t, "the node never counted on a lease")
	return 0
}

// counted is the exact usage: the daily rows plus what leases have not flushed.
func counted(t *testing.T, project string) int64 {
	t.Helper()
	today := usage.Day(time.Now())
	used, err := usage.PGStore{}.Used(t.Context(), testDB.Pool, project, usage.MeterRuns,
		today.AddDate(0, 0, -1), today.AddDate(0, 0, 2))
	require.NoError(t, err)
	return used
}

func leaseRows(t *testing.T, project string) int {
	t.Helper()
	var n int
	require.NoError(t, testDB.Pool.QueryRow(t.Context(),
		`SELECT count(*) FROM usage_leases WHERE project_id = $1`, project).Scan(&n))
	return n
}

func dailyLimit(n string) string { return `{"default":{"runs_per_day":` + n + `}}` }

func TestUsageLeases(t *testing.T) {
	t.Run("USE-029 USE-030 USE-036 two nodes leasing from one limit admit exactly the limit", func(t *testing.T) {
		const limit = 1500
		project := newProject()
		first, stopFirst := leasingNode(t, dailyLimit("1500"), usage.LeaseOptions{Tick: 20 * time.Millisecond})
		second, stopSecond := leasingNode(t, dailyLimit("1500"), usage.LeaseOptions{Tick: 20 * time.Millisecond})

		var admitted atomic.Int64
		var wg conc.WaitGroup
		for caller := range 8 {
			node := first
			if caller%2 == 1 {
				node = second
			}
			wg.Go(func() {
				for admitted.Load() <= limit+8 {
					err := admit(t, node, project, 1)
					var over *usage.OverLimitError
					if errors.As(err, &over) {
						return
					}
					if err != nil {
						t.Errorf("unexpected error: %v", err)
						return
					}
					admitted.Add(1)
				}
			})
		}
		wg.Wait()

		assert.EqualValues(t, limit, admitted.Load())
		assert.EqualValues(t, limit, counted(t, project))
		stopFirst()
		stopSecond()
		assert.EqualValues(t, limit, usedTotal(t, testDB.Pool, project, usage.MeterRuns))
		assert.Zero(t, leaseRows(t, project), "drained nodes keep no lease")
		assert.Len(t, outboxPayloads(t, project, domain.TopicUsageLimitReached), 1)
	})

	t.Run("USE-029 USE-030 USE-118 the run that reaches the limit is allowed and the next is refused", func(t *testing.T) {
		project := newProject()
		svc, _ := leasingNode(t, dailyLimit("1000"), quiet)
		used := warm(t, svc, project)

		require.NoError(t, admit(t, svc, project, 999-used))
		require.NoError(t, admit(t, svc, project, 1))

		var over *usage.OverLimitError
		require.ErrorAs(t, admit(t, svc, project, 1), &over)
		assert.EqualValues(t, 1000, over.Limit)
		assert.EqualValues(t, 1000, over.Used)
		assert.EqualValues(t, 1000, counted(t, project))
		assert.Len(t, outboxPayloads(t, project, domain.TopicUsageLimitReached), 1)
	})

	t.Run("USE-036 a slice another node holds unused does not refuse a run that fits", func(t *testing.T) {
		project := newProject()
		holder, _ := leasingNode(t, dailyLimit("1000"), quiet)
		used := warm(t, holder, project)
		other := newService(t, dailyLimit("1000"), nil)

		require.NoError(t, admit(t, other, project, 1000-used), "the whole remainder fits once the slice is taken back")

		var over *usage.OverLimitError
		require.ErrorAs(t, admit(t, other, project, 1), &over)
		require.ErrorAs(t, admit(t, holder, project, 1), &over, "the holder's slice is gone")
		assert.EqualValues(t, 1000, counted(t, project))
		assert.Zero(t, leaseRows(t, project))
	})

	t.Run("USE-007 a rolled back run counted on a lease is not counted", func(t *testing.T) {
		project := newProject()
		svc, _ := leasingNode(t, dailyLimit("1000"), quiet)
		used := warm(t, svc, project)

		insertFailed := errors.New("run insert failed")
		err := inTx(t, func(tx pgx.Tx) error {
			if _, err := svc.Admit(t.Context(), tx, project, usage.MeterRuns, 1); err != nil {
				return err
			}
			return insertFailed
		})

		require.ErrorIs(t, err, insertFailed)
		assert.Equal(t, used, counted(t, project))
	})

	t.Run("USE-036 admitting from a lease is one round trip and takes no advisory lock", func(t *testing.T) {
		ctx := t.Context()
		project := newProject()
		trips := &testutil.RoundTrips{ScopedOnly: true}
		pool, err := testDB.TracedPool(ctx, trips)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		svc, _ := leasingNode(t, `{"default":{"runs_per_day":1000,"runs_per_month":5000}}`, quiet)
		warm(t, svc, project)

		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
		trips.Reset()
		_, err = svc.Admit(trips.Scope(ctx), tx, project, usage.MeterRuns, 1)
		require.NoError(t, err)

		assert.EqualValues(t, 1, trips.Count())
		var locks int
		require.NoError(t, tx.QueryRow(ctx,
			`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()`).Scan(&locks))
		assert.Zero(t, locks)
	})

	t.Run("USE-126 a project with no limit counts on a lease and leaves its daily row alone", func(t *testing.T) {
		project := newProject()
		svc, stop := leasingNode(t, "", quiet)
		used := warm(t, svc, project)
		daily := usedTotal(t, testDB.Pool, project, usage.MeterRuns)

		for range 20 {
			require.NoError(t, admit(t, svc, project, 1))
		}

		assert.Equal(t, daily, usedTotal(t, testDB.Pool, project, usage.MeterRuns))
		assert.Equal(t, used+20, counted(t, project))
		stop()
		assert.Equal(t, used+20, usedTotal(t, testDB.Pool, project, usage.MeterRuns))
	})

	t.Run("USE-121 the meter reads include what leases have not flushed", func(t *testing.T) {
		project := newProject()
		svc, _ := leasingNode(t, dailyLimit("1000"), quiet)
		used := warm(t, svc, project)
		require.NoError(t, admit(t, svc, project, 5))
		require.Less(t, usedTotal(t, testDB.Pool, project, usage.MeterRuns), used+5, "nothing was flushed")

		report, err := svc.Report(t.Context(), project, time.Now(), time.Now().AddDate(0, 0, 1))
		require.NoError(t, err)
		var total int64
		for _, row := range report.Daily {
			if row.Meter == usage.MeterRuns {
				total += row.Amount
			}
		}

		assert.Equal(t, used+5, total)
		assert.Len(t, report.Daily, 1, "one row per day and meter")
	})

	t.Run("USE-017 the flush moves lease counts into usage_daily and the limit still holds", func(t *testing.T) {
		project := newProject()
		svc, _ := leasingNode(t, dailyLimit("1000"), usage.LeaseOptions{Tick: 20 * time.Millisecond})
		for range 100 {
			require.NoError(t, admit(t, svc, project, 1))
		}

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.EqualValues(c, 100, usedTotal(t, testDB.Pool, project, usage.MeterRuns))
		}, 5*time.Second, 20*time.Millisecond)
		require.NoError(t, admit(t, svc, project, 900))
		var over *usage.OverLimitError
		require.ErrorAs(t, admit(t, svc, project, 1), &over)
	})

	t.Run("USE-017 an idle lease is returned", func(t *testing.T) {
		project := newProject()
		svc, _ := leasingNode(t, dailyLimit("1000"), usage.LeaseOptions{Tick: 20 * time.Millisecond, Idle: 50 * time.Millisecond})
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			require.NoError(t, admit(t, svc, project, 1))
			assert.Positive(c, leaseRows(t, project))
		}, 5*time.Second, 10*time.Millisecond)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Zero(c, leaseRows(t, project))
		}, 5*time.Second, 20*time.Millisecond)
		assert.Equal(t, counted(t, project), usedTotal(t, testDB.Pool, project, usage.MeterRuns))
	})

	t.Run("USE-036 a refill that found the lock busy is asked for again at once", func(t *testing.T) {
		ctx := t.Context()
		project := newProject()
		svc, _ := leasingNode(t, dailyLimit("1000"), quiet)
		// A long exact check holds the meter's lock past what a refill waits.
		holder, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(context.WithoutCancel(ctx)) }()
		_, err = holder.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "usage:"+project+":runs")
		require.NoError(t, err)

		var wg conc.WaitGroup
		wg.Go(func() { assert.NoError(t, admit(t, svc, project, 1)) })
		time.Sleep(500 * time.Millisecond)
		require.NoError(t, holder.Rollback(ctx))
		wg.Wait()

		started := time.Now()
		warm(t, svc, project)
		assert.Less(t, time.Since(started), 400*time.Millisecond)
	})

	t.Run("USE-017 USE-036 a lease past its expiry is reaped by another node with its count", func(t *testing.T) {
		project := newProject()
		dead, _ := leasingNode(t, dailyLimit("1000"), quiet)
		used := warm(t, dead, project)
		require.NoError(t, admit(t, dead, project, 3))
		_, err := testDB.Pool.Exec(t.Context(),
			`UPDATE usage_leases SET expires_at = now() - interval '1 second' WHERE project_id = $1`, project)
		require.NoError(t, err)

		leasingNode(t, dailyLimit("1000"), usage.LeaseOptions{Tick: 20 * time.Millisecond, TTL: 100 * time.Millisecond})

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Zero(c, leaseRows(t, project))
		}, 5*time.Second, 20*time.Millisecond)
		assert.Equal(t, used+3, usedTotal(t, testDB.Pool, project, usage.MeterRuns))
		require.NoError(t, admit(t, dead, project, 1), "a node whose lease was reaped decides in the database")
		assert.Equal(t, used+4, counted(t, project))
	})
}
