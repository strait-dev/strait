//go:build integration

package rest

import (
	"context"
	"encoding/json"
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

// BenchmarkSDKComplete is the SDK complete of a run, by what its end means to
// the run that spawned it. Only the completion is timed and counted.
func BenchmarkSDKComplete(b *testing.B) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-sdk-complete")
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
			TickInterval: 10 * time.Millisecond, ConsumerName: "api-sdk-complete-" + uuid.Must(uuid.NewV7()).String(),
		}),
	})
	closeOnCleanup(b, srv)

	projectID := testutil.ID("project-sdk-complete")
	_, err = db.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, "sdk complete")
	require.NoError(b, err)
	job := testutil.MustCreateJob(b, ctx, st, &testutil.JobOpts{ProjectID: &projectID})

	running := testutil.Ptr(domain.RunStateRunning)
	newRun := func(parentID string) string {
		opts := &testutil.RunOpts{Status: running}
		if parentID != "" {
			opts.ParentRunID = &parentID
		}
		return testutil.MustCreateRun(b, ctx, st, job, opts).ID
	}
	// awaitedChild spawns a child the parent waits for and starts it.
	awaitedChild := func(parentID string) string {
		attempt := context.WithValue(ctx, ctxRunAttemptKey, 1)
		_, err := srv.handleSDKSpawn(attempt, &SDKSpawnInput{RunID: parentID, Body: SDKSpawnRequest{
			JobSlug: job.Slug, ProjectID: projectID, AwaitCompletion: true, Payload: json.RawMessage(`{}`),
		}})
		require.NoError(b, err)
		var childID string
		require.NoError(b, db.Pool.QueryRow(ctx,
			`SELECT id FROM runs WHERE parent_run_id = $1 AND state = 'queued'`, parentID).Scan(&childID))
		require.NoError(b, st.UpdateRunStatus(ctx, childID, domain.RunStateQueued, domain.RunStateRunning, nil))
		return childID
	}

	var shared string
	var spawned int
	for _, bench := range []struct {
		name  string
		child func() string
	}{
		{name: "no_parent", child: func() string { return newRun("") }},
		{name: "child_nobody_awaits", child: func() string { return newRun(newRun("")) }},
		{name: "awaited_with_siblings_open", child: func() string {
			// A new parent before it reaches the default child limit.
			if spawned%500 == 0 {
				shared = newRun("")
				awaitedChild(shared)
			}
			spawned++
			return awaitedChild(shared)
		}},
		{name: "last_awaited", child: func() string { return awaitedChild(newRun("")) }},
	} {
		b.Run(bench.name, func(b *testing.B) {
			counter.Reset()
			spawned = 0
			attempt := counter.Scope(context.WithValue(context.WithValue(ctx, ctxRunAttemptKey, 1), ctxProjectIDKey, projectID))
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				runID := bench.child()
				b.StartTimer()
				_, err := srv.handleSDKComplete(attempt, &SDKCompleteInput{RunID: runID})
				require.NoError(b, err)
			}
			counter.Report(b, b.N)
		})
	}
}
