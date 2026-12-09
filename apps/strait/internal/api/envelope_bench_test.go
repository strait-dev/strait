//go:build integration

package api

import (
	"context"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// BenchmarkHandleTriggerJobEnvelope drives the whole router against PostgreSQL:
// auth, the project state gate, the row security scope, response buffering and
// the handler. rt/op counts the request's own statements, so it is the cost of
// the envelope plus the handler for one write (a trigger) and two reads.
func BenchmarkHandleTriggerJobEnvelope(b *testing.B) {
	ctx := context.Background()
	// The router logs every request, which would break the benchmark's lines.
	logger, output, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() {
		slog.SetDefault(logger)
		log.SetOutput(output)
		log.SetFlags(flags)
	})
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-envelope-bench")
	require.NoError(b, err)
	b.Cleanup(func() { db.Cleanup(context.Background()) })

	setup := store.New(db.Pool)
	projectID := testutil.ID("envelope-bench-project")
	require.NoError(b, setup.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-envelope-bench", Name: "envelope bench"}))
	_, err = db.Pool.Exec(ctx,
		`INSERT INTO project_settings (project_id, max_queued_runs, max_executing_runs) VALUES ($1, 1000000, 1000000)`, projectID)
	require.NoError(b, err)
	job := testutil.MustCreateJob(b, ctx, setup, &testutil.JobOpts{ProjectID: &projectID})

	counter := &testutil.RoundTrips{ScopedOnly: true}
	pool, err := db.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	meters, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool})
	require.NoError(b, err)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  store.NewWithContextRouting(pool),
		Queue: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  "api-envelope-bench-" + uuid.Must(uuid.NewV7()).String(),
			ReceiveWindow: 100,
			RunAdmission:  queue.UsageRunAdmission(meters),
		}),
		TxPool: pool,
	})
	closeOnCleanup(b, srv)

	serve := func(b *testing.B, method, path, body string, want int) {
		b.Helper()
		req := httptest.NewRequestWithContext(counter.Scope(ctx), method, path, strings.NewReader(body))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		require.Equal(b, want, rec.Code, rec.Body.String())
	}
	trigger := func(b *testing.B) {
		b.Helper()
		serve(b, http.MethodPost, "/v1/jobs/"+job.ID+"/trigger", `{"payload":{"n":1}}`, http.StatusCreated)
	}
	// The first trigger creates the queue route, and the runs fill the list read.
	for range 50 {
		trigger(b)
	}

	for _, bench := range []struct {
		name string
		op   func(b *testing.B)
	}{
		{name: "write_trigger", op: trigger},
		{name: "read_job", op: func(b *testing.B) {
			b.Helper()
			serve(b, http.MethodGet, "/v1/jobs/"+job.ID, "", http.StatusOK)
		}},
		{name: "read_runs", op: func(b *testing.B) {
			b.Helper()
			serve(b, http.MethodGet, "/v1/runs?limit=50", "", http.StatusOK)
		}},
	} {
		b.Run(bench.name, func(b *testing.B) {
			bench.op(b)
			counter.Reset()
			b.ReportAllocs()
			for b.Loop() {
				bench.op(b)
			}
			counter.Report(b, b.N)
		})
	}
}
