//go:build integration

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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
	"strait/internal/usage"
)

// TestTriggerHoldsOneConnection locks in that a trigger holds one connection of the pool from its
// first statement to its commit. A trigger that took a second connection for its enqueue while it
// held the request transaction's would let N triggers on a pool of N each wait for a connection
// that only another of them could give back.
func TestTriggerHoldsOneConnection(t *testing.T) {
	const poolSize = 4
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-one-connection")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	require.NoError(t, db.CleanTables(ctx))

	setup := store.New(db.Pool)
	projectID := testutil.ID("one-connection")
	require.NoError(t, setup.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-one-connection", Name: projectID}))
	// No limit applies, so the trigger takes the direct path of the admission guard.
	job := testutil.MustCreateJob(t, ctx, setup, &testutil.JobOpts{ProjectID: &projectID})

	cfg, err := pgxpool.ParseConfig(db.ConnStr)
	require.NoError(t, err)
	cfg.MaxConns = poolSize
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	meters, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool})
	require.NoError(t, err)
	srv := NewServer(ServerDeps{
		// The gate is off: this is what the pool does without it.
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, DBBackpressureDisabled: true},
		Store:  store.NewWithContextRouting(pool),
		Queue: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  "one-connection-" + uuid.Must(uuid.NewV7()).String(),
			ReceiveWindow: 100,
			RunAdmission:  queue.UsageRunAdmission(meters),
		}),
		TxPool: pool,
	})
	t.Cleanup(srv.Close)

	trigger := func(key string) int {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/jobs/"+job.ID+"/trigger", strings.NewReader(`{"payload":{"n":1}}`))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec.Code
	}
	// The first trigger sets the queue route up.
	require.Equal(t, http.StatusCreated, trigger(""))

	t.Run("RUNS-296 more concurrent triggers than connections all complete", func(t *testing.T) {
		const triggers = 3 * poolSize
		codes := make([]int, triggers)
		var wg sync.WaitGroup
		started := time.Now()
		for i := range triggers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				codes[i] = trigger("")
			}()
		}
		wg.Wait()
		for i, code := range codes {
			assert.Equal(t, http.StatusCreated, code, "trigger %d", i)
		}
		assert.Less(t, time.Since(started), 5*time.Second)
	})

	t.Run("RUNS-296 triggers that repeat a key complete and return one run", func(t *testing.T) {
		const triggers = 3 * poolSize
		codes := make([]int, triggers)
		var wg sync.WaitGroup
		for i := range triggers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				codes[i] = trigger("one-connection-key")
			}()
		}
		wg.Wait()
		for i, code := range codes {
			assert.Contains(t, []int{http.StatusCreated, http.StatusOK}, code, "trigger %d", i)
		}
		var runs int
		require.NoError(t, db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE project_id = $1 AND idempotency_key = 'one-connection-key'`, projectID).Scan(&runs))
		assert.Equal(t, 1, runs)
	})
}
