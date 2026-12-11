//go:build integration

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// BenchmarkSDKEvents is what a run's log lines cost per event: one call per event on the log
// route, and calls that carry 10 and 100 events on the batch route. Each call writes to a fresh
// run, so the timeline cap never drops an event.
func BenchmarkSDKEvents(b *testing.B) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-sdk-events")
	require.NoError(b, err)
	require.NoError(b, db.CleanTables(ctx))

	counter := &testutil.RoundTrips{ScopedOnly: true}
	cfg, err := pgxpool.ParseConfig(db.ConnStr)
	require.NoError(b, err)
	cfg.ConnConfig.Tracer = counter
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	st := store.NewWithContextRouting(pool)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:  st,
		Queue: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
			TickInterval: 10 * time.Millisecond, ConsumerName: "api-sdk-events-" + uuid.Must(uuid.NewV7()).String(),
		}),
	})
	closeOnCleanup(b, srv)

	projectID := testutil.ID("project-sdk-events")
	_, err = db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "sdk events")
	require.NoError(b, err)
	job := testutil.MustCreateJob(b, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	running := testutil.Ptr(domain.RunStateRunning)
	newRun := func() string { return testutil.MustCreateRun(b, ctx, st, job, &testutil.RunOpts{Status: running}).ID }
	attempt := counter.Scope(context.WithValue(context.WithValue(ctx, ctxRunAttemptKey, 1), ctxProjectIDKey, projectID))

	event := SDKLogRequest{Level: "info", Message: "processed one record of the batch", Data: json.RawMessage(`{"n":1}`)}
	for _, size := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("events=%d", size), func(b *testing.B) {
			batch := SDKEventsRequest{Events: make([]SDKLogRequest, size)}
			for i := range batch.Events {
				batch.Events[i] = event
			}
			counter.Reset()
			b.ReportAllocs()
			runID, kept := newRun(), 0
			for b.Loop() {
				// A timeline keeps 10,000 events; a run past that only counts them.
				if kept+size > 9000 {
					b.StopTimer()
					runID, kept = newRun(), 0
					b.StartTimer()
				}
				kept += size
				if size == 1 {
					_, err = srv.handleSDKLog(attempt, &SDKLogInput{RunID: runID, Body: event})
				} else {
					_, err = srv.handleSDKEvents(attempt, &SDKEventsInput{RunID: runID, Body: batch})
				}
				require.NoError(b, err)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*size), "ns/event")
			b.ReportMetric(float64(counter.Count())/float64(b.N*size), "rt/event")
		})
	}
}
