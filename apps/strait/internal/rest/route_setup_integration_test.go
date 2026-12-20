//go:build integration

package rest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// A server of a process that has set up no queue route, on a pool with no second
// connection to give: whatever opens a transaction before the route is set up
// would wait for a connection that only its own end can free.
func TestDB039_RequestsOnANewRouteNeedOneConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db := getTriggerLimitTestDB(t)
	require.NoError(t, db.CleanTables(ctx))
	seed := store.NewWithContextRouting(appRoleScopedPool(t, db))

	cfg := db.Pool.Config()
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey},
		Store:  store.NewWithContextRouting(pool),
		Queue:  queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{}),
		TxPool: pool,
	})
	closeOnCleanup(t, srv)
	withRunControls(t, srv)

	projectID := testutil.ID("project-" + uuid.Must(uuid.NewV7()).String())
	require.NoError(t, seed.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-route-setup", Name: "route setup"}))
	job := testutil.MustCreateJob(t, ctx, seed, &testutil.JobOpts{ProjectID: &projectID})
	_, err = db.Pool.Exec(ctx, `UPDATE jobs SET dispatch_mode = 'worker', queue_name = 'reports' WHERE id = $1`, job.ID)
	require.NoError(t, err)

	reqCtx := context.WithValue(ctx, ctxProjectIDKey, projectID)
	reqCtx = context.WithValue(reqCtx, ctxActorTypeKey, "api_key")
	reqCtx = context.WithValue(reqCtx, ctxActorIDKey, "apikey:route-setup-test")
	reqCtx = context.WithValue(reqCtx, ctxScopesKey, []string{domain.PermissionAll})

	t.Run("DB-039 replaying a dead letter on a new route", func(t *testing.T) {
		original := testutil.MustCreateRun(t, ctx, seed, job, &testutil.RunOpts{Status: testutil.Ptr(domain.RunStateDeadLetter)})

		out, err := srv.handleReplayRun(reqCtx, &ReplayRunInput{RunID: original.ID, Body: ReplayRunRequest{From: "start"}})

		require.NoError(t, err)
		var replays int
		require.NoError(t, db.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE id = $1`, out.Body.ID).Scan(&replays))
		assert.Equal(t, 1, replays)
	})

	t.Run("DB-039 a bulk trigger on a new route", func(t *testing.T) {
		out, err := srv.handleBulkTriggerJob(reqCtx, &BulkTriggerJobInput{
			JobID: job.ID,
			Body:  BulkTriggerRequest{Items: []BulkTriggerItem{{Payload: []byte(`{"n":1}`)}, {Payload: []byte(`{"n":2}`)}}},
		})

		require.NoError(t, err)
		assert.Equal(t, 2, out.Body.Created)
	})
}
