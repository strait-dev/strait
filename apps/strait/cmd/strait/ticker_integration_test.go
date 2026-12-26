//go:build integration

package main

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// tickingEngine is the queue ticker of one engine, on pools of its own as a process has.
type tickingEngine struct {
	paths dataPaths
	// stop ends the component and waits for it.
	stop func()
}

func startTickingEngine(t *testing.T, databaseURL string, tick time.Duration) *tickingEngine {
	t.Helper()
	pools, err := connectDatabasePools(context.Background(), &config.Config{
		DatabaseURL: databaseURL, Mode: config.ModeEngine, DBMaxConns: 16,
	})
	require.NoError(t, err)
	t.Cleanup(pools.Close)
	paths, err := newDataPaths(pools, queue.PgQueConfig{TickInterval: tick, TickIdleInterval: tick}, nil,
		func(*store.Queries) error { return nil })
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	running := tasks.New(t)
	running.Go(func() {
		assert.NoError(t, runServices(ctx, func(g *serviceGroup) error {
			startQueueTicker(g, paths.dispatch.queue, paths.background.queries)
			return nil
		}))
	})
	e := &tickingEngine{paths: paths, stop: func() {
		cancel()
		running.Wait()
	}}
	t.Cleanup(e.stop)
	return e
}

// tickerHolders counts the sessions that hold the ticker's lock.
func tickerHolders(t require.TestingT, db *pgxpool.Pool) int {
	var held int
	require.NoError(t, db.QueryRow(context.Background(), `
		SELECT count(*) FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND objsubid = 1
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND (classid::bigint << 32) | objid::bigint = $1`, scheduler.QueueTickerLockID).Scan(&held))
	return held
}

// busyQueue makes a queue that is due for a tick after every event, and sends it one every
// 5 ms until the test ends, so that each pass of a ticker makes one tick.
func busyQueue(t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	for _, sql := range []string{
		`SELECT pgque.create_queue('busy')`,
		`SELECT pgque.set_queue_config('busy', 'ticker_max_count', '1')`,
	} {
		_, err := db.Exec(ctx, sql)
		require.NoError(t, err)
	}
	sending := tasks.New(t)
	sending.Go(func() {
		for ctx.Err() == nil {
			if _, err := db.Exec(ctx, `SELECT pgque.insert_event('busy', 'test', '{}')`); err != nil && ctx.Err() == nil {
				assert.NoError(t, err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
	t.Cleanup(func() {
		stop()
		sending.Wait()
	})
}

func busyTicks(t require.TestingT, db *pgxpool.Pool) int {
	var ticks int
	require.NoError(t, db.QueryRow(context.Background(), `
		SELECT max(t.tick_id) FROM pgque.tick t JOIN pgque.queue q ON q.queue_id = t.tick_queue
		WHERE q.queue_name = 'busy'`).Scan(&ticks))
	return ticks
}

func TestQueueTickerRunsOnOneEngine(t *testing.T) {
	const (
		tick   = 100 * time.Millisecond
		window = 5 * time.Second
	)
	ctx := context.Background()
	db, err := testutil.SetupTestDB(ctx, "../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	busyQueue(t, db.Pool)

	engines := make([]*tickingEngine, 0, 3)
	for range 3 {
		engine := startTickingEngine(t, db.ConnStr, tick)
		engines = append(engines, engine)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Equal(c, 1, tickerHolders(c, db.Pool))
		}, 10*time.Second, 20*time.Millisecond)
	}

	t.Run("DUR-436 three engines tick at the configured rate, not at three times it", func(t *testing.T) {
		// Each standby has asked for the lock by now, so a second ticker would be running.
		time.Sleep(1500 * time.Millisecond)
		before, began := busyTicks(t, db.Pool), time.Now()
		time.Sleep(window)
		ticks, perfect := busyTicks(t, db.Pool)-before, float64(time.Since(began))/float64(tick)
		t.Logf("%d ticks in %s, where one ticker makes at most %.0f", ticks, window, perfect)
		assert.LessOrEqual(t, float64(ticks), perfect+2)
		assert.Greater(t, float64(ticks), perfect/2)
		assert.Equal(t, 1, tickerHolders(t, db.Pool))
	})

	t.Run("DUR-437 another engine ticks within the bound after the leader is gone", func(t *testing.T) {
		// The first engine to start leads: the others found the lock taken.
		engines[0].stop()
		stopped, before := time.Now(), busyTicks(t, db.Pool)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Greater(c, busyTicks(c, db.Pool), before)
		}, 10*time.Second, 10*time.Millisecond)
		took := time.Since(stopped)
		t.Logf("the next tick came %s after the leader was gone", took.Round(time.Millisecond))
		assert.Less(t, took, 3*time.Second)
		assert.Equal(t, 1, tickerHolders(t, db.Pool))
	})

	t.Run("DUR-438 a claim sees what committed while no engine ticks", func(t *testing.T) {
		engines[1].stop()
		engines[2].stop()
		require.Zero(t, tickerHolders(t, db.Pool))
		before := busyTicks(t, db.Pool)

		path := engines[2].paths.dispatch
		project := &domain.Project{ID: testutil.ID("project-ticker"), OrgID: testutil.ID("org-ticker"), Name: "ticker"}
		require.NoError(t, path.queries.CreateProject(ctx, project))
		job := testutil.MustCreateJob(t, ctx, path.queries, &testutil.JobOpts{ProjectID: &project.ID})
		for range 5 {
			run := &domain.JobRun{JobID: job.ID, ProjectID: job.ProjectID}
			require.NoError(t, path.queue.Enqueue(ctx, run))
			committed := time.Now()
			claimed, err := path.queue.DequeueN(ctx, 10)
			require.NoError(t, err)
			require.Len(t, claimed, 1, "the first claim after the commit finds the run")
			assert.Equal(t, run.ID, claimed[0].ID)
			t.Logf("claimed %s after the commit", time.Since(committed).Round(time.Millisecond))
		}
		assert.Equal(t, before, busyTicks(t, db.Pool), "no ticker ran meanwhile")
	})
}

// An api or gateway process asks for no singleton's lock, so a deployment without an engine
// has no ticker at all.
func TestQueueTickerNeedsAnEngine(t *testing.T) {
	s, databaseURL := newDeployment(t)
	s.start(t, config.ModeAPI)
	s.start(t, config.ModeGateway)
	db, err := pgxpool.New(context.Background(), databaseURL)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	busyQueue(t, db)

	t.Run("DUR-439 an api and a gateway process run no ticker", func(t *testing.T) {
		before := busyTicks(t, db)
		for range 30 {
			assert.Zero(t, tickerHolders(t, db))
			time.Sleep(100 * time.Millisecond)
		}
		assert.Equal(t, before, busyTicks(t, db))
	})
	t.Run("DUR-439 an engine that joins them does", func(t *testing.T) {
		before := busyTicks(t, db)
		s.start(t, config.ModeEngine)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			assert.Equal(c, 1, tickerHolders(c, db))
			assert.Greater(c, busyTicks(c, db), before)
		}, 10*time.Second, 50*time.Millisecond)
	})
}
