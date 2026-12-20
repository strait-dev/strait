//go:build integration

package rest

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
	"strait/internal/publicid/publicidtest"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
)

// triggerRig is a server over a pool of a given size and a trigger helper for one job.
type triggerRig struct {
	db        *testutil.TestDB
	pool      *pgxpool.Pool
	srv       *Server
	projectID string
	jobID     string
	// request sends an authenticated request for the project and returns its status.
	request func(method, path string) int
	trigger func(key string) int
}

// triggerBucket is the token bucket of the project: its size and the lease a process takes from it.
type triggerBucket struct{ maxTokens, lease int }

// newTriggerRig serves one project with one job on a pool of poolSize connections. A nil bucket
// leaves the project without one.
func newTriggerRig(t *testing.T, poolSize int32, bucket *triggerBucket) triggerRig {
	t.Helper()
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
	var writerOpts []queue.PostgresRunWriterOption
	if bucket != nil {
		bp := queue.NewBackpressure(store.NewScopedPool(pool, pool, false), queue.BackpressureConfig{
			DefaultMaxTokens: bucket.maxTokens, DefaultRefillPerSec: 0, LocalLeaseSize: bucket.lease,
		}, true)
		writerOpts = append(writerOpts, queue.WithBackpressureController(bp))
	}
	srv := NewServer(ServerDeps{
		// The gate is off: this is what the pool does without it.
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, DBBackpressureDisabled: true},
		Store:  store.NewWithContextRouting(pool),
		Queue: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool, writerOpts...), queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  "one-connection-" + uuid.Must(uuid.NewV7()).String(),
			ReceiveWindow: 100,
			RunAdmission:  queue.UsageRunAdmission(meters),
		}),
		TxPool: pool,
	})
	t.Cleanup(srv.Close)

	trigger := func(key string) int {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/jobs/"+job.ID+"/trigger", strings.NewReader(`{"payload":{"n":1}}`))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		rec := httptest.NewRecorder()
		publicidtest.Customer(srv).ServeHTTP(rec, req)
		return rec.Code
	}
	request := func(method, path string) int {
		req := httptest.NewRequestWithContext(ctx, method, path, nil)
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		rec := httptest.NewRecorder()
		publicidtest.Customer(srv).ServeHTTP(rec, req)
		return rec.Code
	}
	return triggerRig{db: db, pool: pool, srv: srv, projectID: projectID, jobID: job.ID, request: request, trigger: trigger}
}

// TestTriggerHoldsOneConnection locks in that a trigger holds one connection of the pool from its
// first statement to its commit. A trigger that took a second connection for its enqueue while it
// held the request transaction's would let N triggers on a pool of N each wait for a connection
// that only another of them could give back.
func TestTriggerHoldsOneConnection(t *testing.T) {
	const poolSize = 4
	ctx := context.Background()
	rig := newTriggerRig(t, poolSize, nil)
	db, projectID, trigger := rig.db, rig.projectID, rig.trigger
	// The first trigger sets the queue route up.
	require.Equal(t, http.StatusCreated, trigger(""))

	t.Run("RUNS-296 more concurrent triggers than connections all complete", func(t *testing.T) {
		const triggers = 3 * poolSize
		codes := make([]int, triggers)
		var wg sync.WaitGroup
		started := time.Now()
		for i := range triggers {
			wg.Go(func() {
				codes[i] = trigger("")
			})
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
			wg.Go(func() {
				codes[i] = trigger("one-connection-key")
			})
		}
		wg.Wait()
		// A repeat that comes while the first request runs is refused at once.
		for i, code := range codes {
			assert.Contains(t, []int{http.StatusCreated, http.StatusOK, http.StatusConflict}, code, "trigger %d", i)
		}
		assert.Contains(t, codes, http.StatusCreated)
		var runs int
		require.NoError(t, db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE project_id = $1 AND idempotency_key = 'one-connection-key'`, projectID).Scan(&runs))
		assert.Equal(t, 1, runs)
	})
}

// TestTriggersOfOneProjectShareTheBucketLease locks in that triggers on request transactions take
// their token bucket lease once for many runs. A bucket row upserted by every trigger and locked
// until each request commits would let one project's triggers run one at a time.
func TestTriggersOfOneProjectShareTheBucketLease(t *testing.T) {
	const maxTokens, lease = 100, 10
	ctx := context.Background()
	rig := newTriggerRig(t, 4, &triggerBucket{maxTokens: maxTokens, lease: lease})
	// The first trigger sets the queue route up and takes the first lease.
	require.Equal(t, http.StatusCreated, rig.trigger(""))

	t.Run("RUNS-297 triggers spend a lease instead of asking the bucket each time", func(t *testing.T) {
		for range lease + lease/2 - 1 {
			require.Equal(t, http.StatusCreated, rig.trigger(""))
		}
		var tokens float64
		require.NoError(t, rig.db.Pool.QueryRow(ctx,
			`SELECT tokens FROM project_rate_limits WHERE project_id = $1`, rig.projectID).Scan(&tokens))
		assert.InDelta(t, maxTokens-2*lease, tokens, 0.5, "one and a half leases of triggers took two leases from the bucket, not one token each")
	})
}

// TestTriggersWaitingOnTheBucketRowHoldNoConnection locks in that a trigger takes its token before
// it holds a connection. Triggers of one project that queue on the bucket row, because it is locked
// or because a refill is under way, must leave the pool to everything else: a trigger that waited
// on the row inside its request transaction held a connection of the pool while it did, and enough
// of them held the pool whole.
func TestTriggersWaitingOnTheBucketRowHoldNoConnection(t *testing.T) {
	const poolSize, lease, triggers = 4, 4, 3 * 4
	ctx := context.Background()
	rig := newTriggerRig(t, poolSize, &triggerBucket{maxTokens: 1000, lease: lease})
	// The lease is spent after lease triggers, so the next one refills it from the bucket row.
	for range lease {
		require.Equal(t, http.StatusCreated, rig.trigger(""))
	}

	lock, err := rig.db.Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Rollback(ctx) })
	_, err = lock.Exec(ctx, `SELECT 1 FROM project_rate_limits WHERE project_id = $1 FOR UPDATE`, rig.projectID)
	require.NoError(t, err)

	codes := make([]int, triggers)
	var wg sync.WaitGroup
	for i := range triggers {
		wg.Go(func() {
			codes[i] = rig.trigger("")
		})
	}

	t.Run("RUNS-298 the pool has connections to spare while triggers wait on the bucket row", func(t *testing.T) {
		time.Sleep(60 * time.Millisecond)
		assert.LessOrEqual(t, rig.pool.Stat().AcquiredConns(), int32(1), "only the refill that waits on the row holds a connection")
		assert.Equal(t, http.StatusOK, rig.request(http.MethodGet, "/v2/jobs/"+rig.jobID), "a read gets a connection")
	})

	require.NoError(t, lock.Rollback(ctx))
	wg.Wait()
	t.Run("RUNS-298 every trigger completes once the row is free", func(t *testing.T) {
		for i, code := range codes {
			assert.Equal(t, http.StatusCreated, code, "trigger %d", i)
		}
	})
}
