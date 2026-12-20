//go:build integration

package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/telemetrytest"
	"strait/internal/usage"
)

// BenchmarkTrigger triggers runs of one project from 64 callers through the request
// transaction, the project quota guard, the run insert, usage metering and the PgQue
// enqueue, as the application role behind the scoped pool, the way a deployment runs. rt/op
// counts the request's round trips, stmt/op its statements and set_config/op those that name
// a project or restore one; the audit drainer's are left out. errors/op counts the triggers
// that failed. The test database does not sync its log; STRAIT_BENCH_FSYNC=on makes it, so
// that locks held until commit cost what they do on a durable database. STRAIT_BENCH_TRACED=1
// gives every request a span, as the router does on a server that exports, and run-row-B is the
// average size of a row of runs.
func BenchmarkTrigger(b *testing.B) {
	for _, bench := range []struct {
		name  string
		quota bool
	}{{name: "unlimited"}, {name: "quota", quota: true}} {
		b.Run(bench.name, func(b *testing.B) { benchmarkTriggerRequests(b, bench.quota) })
	}
}

func benchmarkTriggerRequests(b *testing.B, quota bool) {
	b.Helper()
	const callers = 64
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-trigger-bench")
	require.NoError(b, err)
	b.Cleanup(func() { db.Cleanup(context.Background()) })
	if os.Getenv("STRAIT_BENCH_FSYNC") == "on" {
		for _, sql := range []string{`ALTER SYSTEM SET fsync = on`, `SELECT pg_reload_conf()`} {
			_, err := db.Pool.Exec(ctx, sql)
			require.NoError(b, err)
		}
	}
	require.NoError(b, db.CleanTables(ctx))

	setup := store.New(db.Pool)
	projectID := testutil.ID("trigger-bench-project")
	require.NoError(b, setup.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-trigger-bench", Name: "trigger bench"}))
	if quota {
		_, err = db.Pool.Exec(ctx,
			`INSERT INTO project_settings (project_id, max_queued_runs, max_running_runs) VALUES ($1, 100000000, 100000000)`, projectID)
		require.NoError(b, err)
	}
	job := testutil.MustCreateJob(b, ctx, setup, &testutil.JobOpts{ProjectID: &projectID})

	counter := &testutil.RoundTrips{ScopedOnly: true}
	traced, err := db.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(traced.Close)
	appConfig := traced.Config()
	appConfig.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	// A trigger holds its request transaction and may take a second connection to
	// enqueue, so the pool is larger than the number of callers.
	appConfig.MaxConns = callers + 24
	appConfig.MinConns = callers
	pool, err := pgxpool.NewWithConfig(ctx, appConfig)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	scoped := store.NewScopedPool(pool, pool, false)
	meters, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool})
	require.NoError(b, err)
	runCtx, stop := context.WithCancel(ctx)
	background := tasks.New(b)
	background.Go(func() { _ = meters.RunLeases(runCtx) })
	b.Cleanup(func() { stop(); background.Wait() })
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  store.NewWithContextRouting(scoped),
		Queue: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  "api-trigger-bench-" + uuid.Must(uuid.NewV7()).String(),
			ReceiveWindow: 100,
			RunAdmission:  queue.UsageRunAdmission(meters),
			RunCounter:    queue.UsageRunCounter(meters),
		}),
		TxPool: scoped,
	})
	closeOnCleanup(b, srv)

	handler := srv.rlsTxMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := srv.handleTriggerJob(r.Context(), &TriggerJobInput{JobID: job.ID, Body: TriggerRequest{Payload: []byte(`{"n":1}`)}}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	reqCtx := func(ctx context.Context) context.Context {
		ctx = store.ProjectScopedContext(ctx, projectID)
		ctx = context.WithValue(ctx, ctxProjectIDKey, projectID)
		ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
		return context.WithValue(ctx, ctxActorIDKey, "apikey:trigger-bench")
	}
	if os.Getenv("STRAIT_BENCH_TRACED") == "1" {
		telemetrytest.Install(b, sdktrace.WithSampler(sdktrace.NeverSample()))
	}
	var failed atomic.Int64
	trigger := func(ctx context.Context) {
		ctx, span := otel.Tracer("strait").Start(ctx, "request")
		defer span.End()
		req := httptest.NewRequestWithContext(b.Context(), http.MethodPost, "/v2/jobs/"+job.ID+"/trigger", nil).WithContext(reqCtx(ctx))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			failed.Add(1)
		}
	}

	// Warm the connections, the route and the first lease before measuring.
	warm := tasks.New(b)
	for range callers {
		warm.Go(func() { trigger(ctx) })
	}
	warm.Wait()
	time.Sleep(200 * time.Millisecond)
	failed.Store(0)

	counted := counter.Scope(ctx)
	counter.Reset()
	b.ReportAllocs()
	b.SetParallelism(callers / runtime.GOMAXPROCS(0))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			trigger(counted)
		}
	})
	b.StopTimer()

	counter.Report(b, b.N)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "triggers/s")
	b.ReportMetric(float64(failed.Load())/float64(b.N), "errors/op")
	var rowBytes float64
	require.NoError(b, db.Pool.QueryRow(ctx, `SELECT avg(pg_column_size(r.*)) FROM runs r`).Scan(&rowBytes))
	b.ReportMetric(rowBytes, "run-row-B")
}
