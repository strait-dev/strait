//go:build planetscale

//nolint:paralleltest // The tests share one database and its leader locks.
package store_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/wake"
)

// These tests prove DUR-015 on a real PlanetScale branch. No CI job runs them:
//
//	PLANETSCALE_TEST_URL='postgres://...:5432/...' \
//	  go test -tags planetscale -run TestDUR015 -v -timeout 30m ./internal/store/
//
// The URL names the direct port, as a role that may create the schema, and a
// branch that can be thrown away: the tests migrate it and leave rows in it. The
// failover test also needs PLANETSCALE_FAILOVER=1, and somebody who starts a
// failover of the branch while it runs.
const (
	planetScaleURLEnv      = "PLANETSCALE_TEST_URL"
	planetScaleFailoverEnv = "PLANETSCALE_FAILOVER"
	// planetScaleFailoverBound is the bar of every engine failover (DUR-006).
	planetScaleFailoverBound = 45 * time.Second
	// planetScaleFailoverWait is how long the test waits for the failover to start.
	planetScaleFailoverWait = 15 * time.Minute
	planetScaleLockID       = int64(0x53747261_D0150001)
)

// planetScaleURL is the direct URL of the branch, with the schema in place.
func planetScaleURL(t *testing.T) string {
	t.Helper()
	databaseURL := os.Getenv(planetScaleURLEnv)
	if databaseURL == "" {
		t.Skip(planetScaleURLEnv + " is not set")
	}
	// Refuses a pooler port and a server older than PostgreSQL 19.
	require.NoError(t, store.RunMigrations(t.Context(), store.MigrationOptions{
		DatabaseURL: databaseURL, Mode: store.MigrationModeAuto,
	}))
	return databaseURL
}

// planetScalePool is a pool as an engine opens it.
func planetScalePool(t *testing.T, databaseURL string) *pgxpool.Pool {
	t.Helper()
	cfg, err := store.NewPoolConfig(&config.Config{
		Mode: config.ModeEngine, DatabaseURL: databaseURL, DBMaxConns: 5,
		DBStatementTimeout: 30 * time.Second, DBLockTimeout: 5 * time.Second, DBIdleInTransactionTimeout: 30 * time.Second,
	})
	require.NoError(t, err)
	// Row level security is forced on the owner too; an engine's sessions are the
	// platform's.
	cfg.ConnConfig.RuntimeParams["app.platform_scope"] = "on"
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func planetScaleProject(t *testing.T, q *store.Queries) string {
	t.Helper()
	id := uuid.Must(uuid.NewV7()).String()
	require.NoError(t, q.CreateProject(t.Context(), &domain.Project{ID: id, OrgID: "org-dur015", Name: "dur015"}))
	return id
}

func TestDUR015_SessionFeaturesOnPlanetScale(t *testing.T) {
	ctx := t.Context()
	databaseURL := planetScaleURL(t)
	pool, otherPool := planetScalePool(t, databaseURL), planetScalePool(t, databaseURL)
	q, other := store.New(pool), store.New(otherPool)

	t.Run("DUR-015 one engine holds a singleton's lock, and the next takes it when the pass ends", func(t *testing.T) {
		none := func(context.Context) error { return nil }
		acquired, err := q.RunWithAdvisoryLock(ctx, planetScaleLockID, func(ctx context.Context) error {
			held, err := other.RunWithAdvisoryLock(ctx, planetScaleLockID, none)
			assert.False(t, held, "two engines hold one lock")
			return err
		})
		require.NoError(t, err)
		require.True(t, acquired)
		acquired, err = other.RunWithAdvisoryLock(ctx, planetScaleLockID, none)
		require.NoError(t, err)
		assert.True(t, acquired)
	})

	t.Run("DUR-015 the server ends a quiet leader session, which frees its lock", func(t *testing.T) {
		quiet, err := pgx.Connect(ctx, databaseURL)
		require.NoError(t, err)
		defer func() { _ = quiet.Close(context.WithoutCancel(ctx)) }()
		var held bool
		require.NoError(t, quiet.QueryRow(ctx,
			`SELECT pg_try_advisory_lock($1) FROM set_config('idle_session_timeout', '2000', false)`, planetScaleLockID).Scan(&held))
		require.True(t, held)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			acquired, err := q.RunWithAdvisoryLock(ctx, planetScaleLockID, func(context.Context) error { return nil })
			assert.NoError(c, err)
			assert.True(c, acquired)
		}, 15*time.Second, 200*time.Millisecond)
	})

	t.Run("DUR-015 the timer leader is the only one, and a notification wakes it", func(t *testing.T) {
		leader, leads, err := store.LeadTimers(ctx, databaseURL)
		require.NoError(t, err)
		require.True(t, leads)
		defer func() { assert.NoError(t, leader.Close(context.WithoutCancel(ctx))) }()
		_, second, err := store.LeadTimers(ctx, databaseURL)
		require.NoError(t, err)
		assert.False(t, second, "two sessions lead the timers")

		_, err = pool.Exec(ctx, `SELECT pg_notify($1, '')`, wake.Timers)
		require.NoError(t, err)
		started := time.Now()
		require.NoError(t, leader.Wait(ctx, 20*time.Second))
		assert.Less(t, time.Since(started), 5*time.Second, "the wake did not arrive")
	})

	t.Run("DUR-015 one outbox relay leads", func(t *testing.T) {
		relay, err := store.DialOutboxListener(ctx, databaseURL)
		require.NoError(t, err)
		defer func() { _ = relay.Close(context.WithoutCancel(ctx)) }()
		standby, err := store.DialOutboxListener(ctx, databaseURL)
		require.NoError(t, err)
		defer func() { _ = standby.Close(context.WithoutCancel(ctx)) }()
		leads, err := relay.TryLead(ctx)
		require.NoError(t, err)
		require.True(t, leads)
		leads, err = standby.TryLead(ctx)
		require.NoError(t, err)
		assert.False(t, leads, "two relays lead")
	})

	t.Run("DUR-015 a process registers its worker, and again after a reconnect", func(t *testing.T) {
		worker := &domain.Worker{
			ID: "dur015", ProjectID: planetScaleProject(t, q), QueueName: "default", Hostname: "dur015",
			Version: "1", Status: domain.WorkerStatusActive,
		}
		require.NoError(t, q.RegisterWorker(ctx, worker))
		require.NoError(t, other.RegisterWorker(ctx, worker))
		projectID, found, err := q.GetWorkerProjectByID(ctx, worker.ID)
		require.NoError(t, err)
		assert.True(t, found)
		assert.NotEmpty(t, projectID)
	})
}

// A failover drops every session. An engine that retries must trigger runs and
// lead again within the bound, and no run it was told is stored may be missing.
func TestDUR015_FailoverOnPlanetScale(t *testing.T) {
	if os.Getenv(planetScaleFailoverEnv) != "1" {
		t.Skip(planetScaleFailoverEnv + "=1 is not set: somebody has to start the failover")
	}
	ctx := t.Context()
	databaseURL := planetScaleURL(t)
	pool := planetScalePool(t, databaseURL)
	q := store.New(pool)
	projectID := planetScaleProject(t, q)
	job := &domain.Job{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: projectID, Name: "dur015", Slug: "dur015",
		EndpointURL: "https://example.com/dur015", MaxAttempts: 1, TimeoutSecs: 60, Enabled: true,
	}
	require.NoError(t, q.CreateJob(ctx, job))
	runs := queue.NewPostgresRunWriter(pool)

	var acknowledged []string
	trigger := func() error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		run := &domain.JobRun{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: job.ID, ProjectID: projectID,
			Attempt: 1, TriggeredBy: "manual", ExecutionMode: domain.ExecutionModeHTTP,
		}
		if err := runs.Enqueue(ctx, run); err != nil {
			return err
		}
		acknowledged = append(acknowledged, run.ID)
		return nil
	}
	lead := func() (*store.TimerSession, error) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		session, leads, err := store.LeadTimers(ctx, databaseURL)
		if err == nil && !leads {
			err = errors.New("another session holds the timer lock")
		}
		return session, err
	}

	leader, err := lead()
	require.NoError(t, err)
	t.Log("Start the failover of the branch now.")

	// The outage is measured from the last trigger that worked before the first that
	// failed, or before the leader lost its session. A failure the leader's session
	// outlives was not the failover.
	lastGood := time.Now()
	failing := false
	for started := lastGood; ; {
		require.Less(t, time.Since(started), planetScaleFailoverWait, "no failover was seen")
		before := time.Now()
		err := trigger()
		switch {
		case err != nil:
			t.Logf("a trigger failed after %d runs: %v", len(acknowledged), err)
			failing = true
		case !failing || time.Since(lastGood) > 2*store.DefaultLockSessionLiveness.LeaderNoticesWithin():
			lastGood, failing = before, false
		}
		if err := leader.Wait(ctx, 20*time.Millisecond); err != nil {
			t.Logf("the leader session was lost: %v", err)
			break
		}
	}
	_ = leader.Close(context.WithoutCancel(ctx))

	var triggered, led time.Duration
	for triggered == 0 || led == 0 {
		require.Less(t, time.Since(lastGood), 4*planetScaleFailoverBound, "the engine's work did not come back")
		if triggered == 0 && trigger() == nil {
			triggered = time.Since(lastGood)
		}
		if led == 0 {
			if session, err := lead(); err == nil {
				led = time.Since(lastGood)
				defer func() { _ = session.Close(context.WithoutCancel(ctx)) }()
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Logf("first trigger after %s, timer leader after %s, %d runs acknowledged", triggered, led, len(acknowledged))
	assert.Less(t, triggered, planetScaleFailoverBound, "first trigger")
	assert.Less(t, led, planetScaleFailoverBound, "first leader")

	// The pool may still hold sessions of the old primary.
	pool.Reset()
	var lost int
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT count(*) FROM unnest($1::uuid[]) AS a(id) WHERE NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = a.id)`,
		acknowledged).Scan(&lost))
	assert.Zero(t, lost, "acknowledged runs lost")
}
