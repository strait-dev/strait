//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// BenchmarkProjectScoped is the cost of naming a project on work that runs
// outside a request transaction, as the application role with row level security
// on: one enqueue, one read by id, a transaction of two reads, and one write
// that takes a scope.
func BenchmarkProjectScoped(b *testing.B) {
	ctx := context.Background()
	require.NoError(b, testDB.CleanTables(ctx))
	_, err := testDB.Pool.Exec(ctx, `SELECT strait_grant_app_role('strait_app')`)
	require.NoError(b, err)
	projectID := testutil.ID("scope-bench-project")
	owner := store.New(testDB.Pool)
	job := testutil.MustCreateJob(b, ctx, owner, &testutil.JobOpts{ProjectID: &projectID})
	scope, err := store.NewProjectScope(projectID)
	require.NoError(b, err)
	group := &domain.JobGroup{Name: "bench", Slug: "bench"}
	require.NoError(b, owner.CreateJobGroup(ctx, scope, group))

	counter := &testutil.RoundTrips{}
	cfg := testDB.Pool.Config()
	cfg.ConnConfig.Tracer = counter
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	app, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(b, err)
	b.Cleanup(app.Close)
	db := store.NewScopedPool(app, app, false)
	scoped := store.ProjectScopedContext(ctx, projectID)
	config := queue.PgQueConfig{TickInterval: time.Hour, ConsumerName: "scope-bench-" + newID(), ReceiveWindow: 1}
	producer := queue.NewPgQueQueue(db, queue.NewPostgresRunWriter(db), config)
	queries := store.New(db)

	measure := func(name string, op func() error) {
		b.Run(name, func(b *testing.B) {
			require.NoError(b, op())
			counter.Reset()
			b.ReportAllocs()
			for b.Loop() {
				require.NoError(b, op())
			}
			counter.Report(b, b.N)
		})
	}
	measure("enqueue", func() error {
		return producer.Enqueue(scoped, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, Priority: 1})
	})
	measure("read", func() error {
		_, err := queries.GetJob(scoped, job.ID)
		return err
	})
	measure("transaction", func() error {
		return store.WithTx(scoped, db, func(tx *store.Queries) error {
			if _, err := tx.GetJob(scoped, job.ID); err != nil {
				return err
			}
			_, err := tx.GetJob(scoped, job.ID)
			return err
		})
	})
	measure("write", func() error {
		return queries.UpdateJobGroup(scoped, scope, group)
	})
}
