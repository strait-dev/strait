//go:build integration

package workers

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// BenchmarkWorkerPlaneScope is the cost of the scope a worker session runs in,
// as the application role with row level security on. "platform" is how a
// session ran when every statement had the platform scope (a pool whose
// sessions have it already, so it names nothing). "project" is how it runs now:
// each statement names the project of the key in the same round trip. The
// statements are the ones a session sends: registering, renewing its lease, the
// reads behind a result, and the writes of a disconnect.
func BenchmarkWorkerPlaneScope(b *testing.B) {
	ctx := context.Background()
	require.NoError(b, grpcTestEnv.Clean(ctx))
	owner := store.New(grpcTestEnv.DB.Pool)
	_, err := grpcTestEnv.DB.Pool.Exec(ctx, `SELECT strait_grant_app_role('strait_app')`)
	require.NoError(b, err)

	projectID := testutil.ID("scope-bench-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(b, owner.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-" + projectID, Name: projectID}))
	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID})
	require.NoError(b, owner.CreateJob(ctx, job))
	run := testutil.BuildRun(job, nil)
	run.ExecutionMode = domain.ExecutionModeWorker
	require.NoError(b, owner.CreateRun(ctx, run))
	const workerID = "scope-bench-worker"
	worker := &domain.Worker{
		ID: workerID, ProjectID: projectID, QueueName: "default", Hostname: "host", Version: "1.0",
		Status: domain.WorkerStatusActive,
	}
	require.NoError(b, owner.RegisterWorker(ctx, worker))

	counter := &testutil.RoundTrips{}
	pool := func(afterConnect func(context.Context, *pgx.Conn) error) *pgxpool.Pool {
		cfg := grpcTestEnv.DB.Pool.Config()
		cfg.ConnConfig.Tracer = counter
		cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
			if _, err := conn.Exec(ctx, "SET ROLE strait_app"); err != nil {
				return err
			}
			if afterConnect == nil {
				return nil
			}
			return afterConnect(ctx, conn)
		}
		p, err := pgxpool.NewWithConfig(ctx, cfg)
		require.NoError(b, err)
		b.Cleanup(p.Close)
		return p
	}
	own := pool(nil)
	platformPool := pool(func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SELECT set_config('app.platform_scope', 'on', false)`)
		return err
	})
	queries := store.New(store.NewScopedPool(own, platformPool, true))

	for _, mode := range []struct {
		name string
		ctx  context.Context //nolint:containedctx // a benchmark case names the scope its statements run in
	}{
		{name: "platform", ctx: store.PlatformContext(ctx, store.PlatformWorkerStream)},
		{name: "project", ctx: store.ProjectScopedContext(ctx, projectID)},
	} {
		measure := func(name string, op func() error) {
			b.Run(name+"/"+mode.name, func(b *testing.B) {
				require.NoError(b, op())
				counter.Reset()
				b.ReportAllocs()
				for b.Loop() {
					require.NoError(b, op())
				}
				counter.Report(b, b.N)
			})
		}
		measure("register", func() error { return queries.RegisterWorker(mode.ctx, worker) })
		measure("lease", func() error {
			return queries.RenewWorkerStreamLease(mode.ctx, workerID, projectID, time.Now().Add(time.Minute))
		})
		measure("result_reads", func() error {
			got, err := queries.GetRun(mode.ctx, run.ID)
			if err != nil {
				return err
			}
			_, err = queries.GetJob(mode.ctx, got.JobID)
			return err
		})
		measure("disconnect", func() error {
			if _, err := queries.RequeueOpenWorkerTasks(mode.ctx, workerID, projectID, "bench"); err != nil {
				return err
			}
			_, err := queries.EndWorkerStream(mode.ctx, store.WorkerStreamEnd{WorkerID: workerID, ProjectID: projectID})
			return err
		})
	}
}
