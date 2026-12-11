//go:build integration

package worker_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"
)

// dispatchFixture is an executor on a counted pool and a job that calls a
// loopback endpoint.
type dispatchFixture struct {
	executor *worker.Executor
	store    *store.Queries
	job      *domain.Job
	trips    *testutil.RoundTrips
}

func newDispatchFixture(tb testing.TB, ctx context.Context, db *testutil.TestDB) dispatchFixture {
	tb.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	tb.Cleanup(server.Close)
	trips := &testutil.RoundTrips{}
	pool, err := db.TracedPool(ctx, trips)
	require.NoError(tb, err)
	tb.Cleanup(pool.Close)
	st := store.New(pool)
	job := mustCreateJob(tb, ctx, st, testutil.ID("project-dispatch-"+tb.Name()), server.URL)
	return dispatchFixture{
		executor: worker.NewExecutor(worker.ExecutorConfig{Store: st, HTTPClient: loopbackHTTPClient(), JWTSigningKey: integrationRunTokenKey}),
		store:    st,
		job:      job,
		trips:    trips,
	}
}

// claimedRun is a running run of the fixture's job with its open attempt.
func (f dispatchFixture) claimedRun(tb testing.TB, ctx context.Context) *domain.JobRun {
	tb.Helper()
	state := domain.RunStateRunning
	created := testutil.BuildRun(f.job, &testutil.RunOpts{Status: &state})
	require.NoError(tb, f.store.CreateRun(ctx, created))
	run, err := f.store.GetRun(ctx, created.ID)
	require.NoError(tb, err)
	return run
}

// Between a dispatch's cached inputs and its call there is one statement, which
// both finds a cancel and records that the call goes out.
func TestHTTPDispatchSendsOneStatement(t *testing.T) {
	ctx := context.Background()
	env := mustEnv(t)
	mustCleanEnv(t, ctx)
	f := newDispatchFixture(t, ctx, env.DB)
	first, second := f.claimedRun(t, ctx), f.claimedRun(t, ctx)
	// The first dispatch reads the job's secrets, which the second takes from the cache.
	require.NoError(t, f.executor.DispatchHTTPForTest(ctx, f.job, first))

	t.Run("RUNS-304 an HTTP dispatch with warm inputs makes one round trip before its call", func(t *testing.T) {
		f.trips.Reset()
		require.NoError(t, f.executor.DispatchHTTPForTest(ctx, f.job, second))

		assert.EqualValues(t, 1, f.trips.Count())
		var target string
		require.NoError(t, env.DB.Pool.QueryRow(ctx,
			`SELECT target FROM run_attempts WHERE run_id = $1`, second.ID).Scan(&target))
		assert.NotEmpty(t, target)
	})
}

// BenchmarkHTTPDispatch times one HTTP dispatch of a claimed run: its inputs,
// what it writes or reads before the send, and the call to a loopback endpoint.
// Run it with STRAIT_TEST_POSTGRES_ARGS=fsync=on, or a commit costs nothing.
func BenchmarkHTTPDispatch(b *testing.B) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "worker-http-dispatch")
	require.NoError(b, err)
	b.Cleanup(func() { db.Cleanup(context.Background()) })

	walPosition := func(tb testing.TB) string {
		var lsn string
		require.NoError(tb, db.Pool.QueryRow(ctx, `SELECT pg_current_wal_insert_lsn()::text`).Scan(&lsn))
		return lsn
	}
	for _, parallel := range []bool{false, true} {
		name := "one"
		if parallel {
			name = "parallel16"
		}
		b.Run(name, func(b *testing.B) {
			require.NoError(b, db.CleanTables(ctx))
			f := newDispatchFixture(b, ctx, db)
			runs := make([]*domain.JobRun, 64)
			for i := range runs {
				runs[i] = f.claimedRun(b, ctx)
			}
			require.NoError(b, f.executor.DispatchHTTPForTest(ctx, f.job, runs[0]))
			f.trips.Reset()
			before := walPosition(b)
			var next atomic.Int64
			if parallel {
				b.SetParallelism(4)
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					run := runs[int(next.Add(1))%len(runs)]
					for pb.Next() {
						if err := f.executor.DispatchHTTPForTest(ctx, f.job, run); err != nil {
							b.Error(err)
							return
						}
					}
				})
			} else {
				for b.Loop() {
					require.NoError(b, f.executor.DispatchHTTPForTest(ctx, f.job, runs[int(next.Add(1))%len(runs)]))
				}
			}
			b.StopTimer()
			var wal float64
			require.NoError(b, db.Pool.QueryRow(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::text::pg_lsn)`, before).Scan(&wal))
			f.trips.Report(b, b.N)
			b.ReportMetric(wal/float64(b.N), "walbytes/op")
		})
	}
}
