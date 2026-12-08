//go:build integration

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// BenchmarkTrigger triggers one run through the request transaction, the project
// quota guard, the run insert, usage metering and the PgQue enqueue, as the
// application role behind the scoped pool, the way a deployment runs. rt/op counts
// the request's round trips, stmt/op its statements and set_config/op those that
// name a project or restore one; the audit drainer's are left out.
func BenchmarkTrigger(b *testing.B) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-trigger-bench")
	require.NoError(b, err)
	b.Cleanup(func() { db.Cleanup(context.Background()) })

	setup := store.New(db.Pool)
	projectID := testutil.ID("trigger-bench-project")
	require.NoError(b, setup.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-trigger-bench", Name: "trigger bench"}))
	_, err = db.Pool.Exec(ctx,
		`INSERT INTO project_settings (project_id, max_queued_runs, max_executing_runs) VALUES ($1, 1000000, 1000000)`, projectID)
	require.NoError(b, err)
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
	pool, err := pgxpool.NewWithConfig(ctx, appConfig)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	scoped := store.NewScopedPool(pool, pool, false)
	meters, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool})
	require.NoError(b, err)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  store.NewWithContextRouting(scoped),
		Queue: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  "api-trigger-bench-" + uuid.Must(uuid.NewV7()).String(),
			ReceiveWindow: 100,
			RunAdmission:  queue.UsageRunAdmission(meters),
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
	reqCtx := store.ProjectScopedContext(counter.Scope(ctx), projectID)
	reqCtx = context.WithValue(reqCtx, ctxProjectIDKey, projectID)
	reqCtx = context.WithValue(reqCtx, ctxActorTypeKey, "api_key")
	reqCtx = context.WithValue(reqCtx, ctxActorIDKey, "apikey:trigger-bench")
	trigger := func() {
		req := httptest.NewRequest(http.MethodPost, "/v1/jobs/"+job.ID+"/trigger", nil).WithContext(reqCtx)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		require.Equal(b, http.StatusOK, rec.Code, rec.Body.String())
	}

	// The first trigger creates the queue route.
	trigger()
	counter.Reset()
	b.ReportAllocs()
	for b.Loop() {
		trigger()
	}
	counter.Report(b, b.N)
}
