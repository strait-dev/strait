//go:build integration

package main

import (
	"context"
	"slices"
	"testing"
	"time"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type pathsHarness struct {
	pools *databasePools
	paths dataPaths
}

// newPathsHarness opens the pools and builds the data paths the way runServe
// does, against a database of its own.
func newPathsHarness(t *testing.T, maxConns int32) pathsHarness {
	t.Helper()
	ctx := context.Background()
	db, err := testutil.SetupTestDB(ctx, "../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	cfg := &config.Config{DatabaseURL: db.ConnStr, Mode: "all", DBMaxConns: maxConns}
	pools, err := connectDatabasePools(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pools.Close)

	paths, err := newDataPaths(pools, queue.PgQueConfig{TickInterval: 10 * time.Millisecond}, nil,
		func(*store.Queries) error { return nil })
	require.NoError(t, err)

	tickerCtx, stop := context.WithCancel(ctx)
	ticking := make(chan struct{})
	go func() {
		defer close(ticking)
		paths.dispatch.queue.RunTicker(tickerCtx)
	}()
	t.Cleanup(func() {
		stop()
		<-ticking
	})
	return pathsHarness{pools: pools, paths: paths}
}

// holdAll takes every connection of the pool until the test ends.
func holdAll(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	for range pool.Config().MaxConns {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		conn, err := pool.Acquire(ctx)
		cancel()
		require.NoError(t, err)
		t.Cleanup(conn.Release)
	}
	require.Equal(t, pool.Config().MaxConns, pool.Stat().AcquiredConns())
}

type claimTimes struct {
	claim     time.Duration
	heartbeat time.Duration
}

// measureClaims enqueues rounds runs, then claims and heartbeats them one at a
// time on the dispatch path and returns the 99th percentile of each.
func measureClaims(t *testing.T, h pathsHarness, job *domain.Job, rounds int) claimTimes {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for range rounds {
		testutil.MustEnqueueRun(t, ctx, h.paths.api.queue, job, nil)
	}

	claims := make([]time.Duration, 0, rounds)
	heartbeats := make([]time.Duration, 0, rounds)
	for len(claims) < rounds {
		// One operation never gets longer than this: a claim that waits for a
		// connection of another path fails the test here.
		opCtx, opCancel := context.WithTimeout(ctx, 5*time.Second)
		started := time.Now()
		runs, err := h.paths.dispatch.queue.DequeueN(opCtx, 1)
		elapsed := time.Since(started)
		require.NoError(t, err)
		if len(runs) == 0 {
			opCancel()
			require.NoError(t, ctx.Err(), "the enqueued runs never became claimable")
			time.Sleep(5 * time.Millisecond)
			continue
		}
		claims = append(claims, elapsed)

		started = time.Now()
		require.NoError(t, h.paths.dispatch.queries.UpdateHeartbeat(opCtx, runs[0].ID))
		heartbeats = append(heartbeats, time.Since(started))
		opCancel()
	}
	return claimTimes{claim: p99(claims), heartbeat: p99(heartbeats)}
}

func p99(samples []time.Duration) time.Duration {
	slices.Sort(samples)
	return samples[(len(samples)*99)/100]
}

func TestSaturatedBackgroundPoolLeavesClaimsAndHeartbeats(t *testing.T) {
	const rounds = 200
	// Slack on top of the idle measurement. A claim that waited for a held
	// connection would run into the 5s operation deadline, far past this.
	const slack = 100 * time.Millisecond

	h := newPathsHarness(t, 24)
	require.NotSame(t, h.pools.dispatch, h.pools.background)
	require.NotNil(t, h.pools.locks)
	job := testutil.MustCreateJob(t, context.Background(), h.paths.api.queries, nil)

	idle := measureClaims(t, h, job, rounds)
	holdAll(t, h.pools.background)
	holdAll(t, h.pools.locks)
	holdAll(t, h.pools.analytics)

	waiting, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	require.Error(t, h.paths.background.queries.UpdateHeartbeat(waiting, "00000000-0000-0000-0000-000000000000"),
		"the background path is saturated")

	saturated := measureClaims(t, h, job, rounds)
	t.Logf("claim p99 idle=%s saturated=%s; heartbeat p99 idle=%s saturated=%s",
		idle.claim, saturated.claim, idle.heartbeat, saturated.heartbeat)

	t.Run("DB-095 claim p99 stays flat while the background pool is full", func(t *testing.T) {
		assert.Less(t, saturated.claim, 3*idle.claim+slack)
	})
	t.Run("DB-095 heartbeat p99 stays flat while the background pool is full", func(t *testing.T) {
		assert.Less(t, saturated.heartbeat, 3*idle.heartbeat+slack)
	})
}

func TestLeaderLocksUseTheirOwnSessions(t *testing.T) {
	h := newPathsHarness(t, 24)

	t.Run("DB-096 a pass runs while its lock session is held and every other lock session is busy", func(t *testing.T) {
		held := h.pools.locks.Config().MaxConns - 1
		for range held {
			conn, err := h.pools.locks.Acquire(context.Background())
			require.NoError(t, err)
			defer conn.Release()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		ran, err := h.paths.background.queries.RunWithAdvisoryLock(ctx, 4242, func(ctx context.Context) error {
			assert.Equal(t, held+1, h.pools.locks.Stat().AcquiredConns(), "the lock session comes from the lock pool")
			assert.Zero(t, h.pools.background.Stat().AcquiredConns(), "the pass has the whole background pool")
			_, err := h.paths.background.queries.QueueStats(ctx)
			return err
		})
		require.NoError(t, err)
		assert.True(t, ran)
	})
}

func TestNewRouteIsClaimableByTheDispatchPathAtOnce(t *testing.T) {
	h := newPathsHarness(t, 24)
	ctx := context.Background()
	// A route for one environment is only in the dispatch path's list once the
	// list is loaded again.
	job := testutil.BuildJob(nil)
	environment := &domain.Environment{ProjectID: job.ProjectID, Name: "production", Slug: "production"}
	scope, err := store.NewProjectScope(job.ProjectID)
	require.NoError(t, err)
	require.NoError(t, h.paths.api.queries.CreateEnvironment(ctx, scope, environment))
	job.ExecutionMode, job.Queue, job.EnvironmentID = domain.ExecutionModeWorker, "gpu", environment.ID
	require.NoError(t, h.paths.api.queries.CreateJob(ctx, job))
	refs := []domain.WorkerQueueRef{{ProjectID: job.ProjectID, QueueName: job.Queue}}

	// The dispatch path remembers which routes the queue has. The first claim
	// sets up the default route, which drops the list; the second keeps it.
	var runs []domain.JobRun
	for range 2 {
		runs, err = h.paths.dispatch.queue.DequeueNForWorkerQueues(ctx, 1, refs)
		require.NoError(t, err)
		require.Empty(t, runs)
	}

	run := testutil.BuildRun(job, nil)
	run.ExecutionMode, run.QueueName = domain.ExecutionModeWorker, job.Queue
	require.NoError(t, h.paths.api.queue.Enqueue(ctx, run))

	// Well inside the one second the dispatch path keeps its list of routes.
	deadline := time.Now().Add(500 * time.Millisecond)
	for len(runs) == 0 && time.Now().Before(deadline) {
		runs, err = h.paths.dispatch.queue.DequeueNForWorkerQueues(ctx, 1, refs)
		require.NoError(t, err)
		time.Sleep(5 * time.Millisecond)
	}
	require.Len(t, runs, 1, "DB-097 a route first used by the API path is claimable by the dispatch path at once")
	assert.Equal(t, run.ID, runs[0].ID)
}
