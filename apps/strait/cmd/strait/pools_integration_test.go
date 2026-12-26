//go:build integration

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/queue"
	"strait/internal/rest"
	"strait/internal/store"
	"strait/internal/testutil"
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
	holdAll(t, h.pools.timer)
	holdAll(t, h.pools.trigger)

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
	t.Run("DB-108 claims and heartbeats go on while the timer pool is full", func(t *testing.T) {
		require.Equal(t, h.pools.timer.Config().MaxConns, h.pools.timer.Stat().AcquiredConns())
		assert.Less(t, saturated.claim, 3*idle.claim+slack)
		assert.Less(t, saturated.heartbeat, 3*idle.heartbeat+slack)
	})
}

// A run due at a time is released and claimed while retention, the relay and the
// deliveries hold every background connection.
func TestFullBackgroundPoolDelaysNoTimer(t *testing.T) {
	h := newPathsHarness(t, 24)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	job := testutil.MustCreateJob(t, ctx, h.paths.api.queries, nil)
	due := time.Now().Add(200 * time.Millisecond)
	run := testutil.MustEnqueueRun(t, ctx, h.paths.api.queue, job, &testutil.RunOpts{ScheduledAt: &due})
	holdAll(t, h.pools.background)

	time.Sleep(time.Until(due))
	opCtx, opCancel := context.WithTimeout(ctx, 5*time.Second)
	defer opCancel()
	released, err := h.paths.timer.queue.ActivateDueRuns(opCtx, 10)
	require.NoError(t, err)
	assert.EqualValues(t, 1, released)

	var claimed []domain.JobRun
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		claimed, err = h.paths.dispatch.queue.DequeueN(opCtx, 1)
		require.NoError(c, err)
		require.Len(c, claimed, 1, "DB-108 a scheduled run is released on the timer pool")
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, run.ID, claimed[0].ID)
}

// poolServer is an API server on the harness's pools, with the admission settings a
// server starts with.
func poolServer(t *testing.T, h pathsHarness) *rest.Server {
	t.Helper()
	apiStats, triggerStats, analyticsStats := h.pools.requestPoolStats()
	srv := rest.NewServer(rest.ServerDeps{
		Config: &config.Config{
			InternalSecret: "test-secret-value", JWTSigningKey: "aaaa-test-jwt-signing-key-00000000",
			MaxBulkTriggerItems:          500,
			DBBackpressureSampleInterval: 100 * time.Millisecond, DBBackpressureAcquireWaitThreshold: 50 * time.Millisecond,
			DBBackpressureOccupancyThreshold: 0.9, DBBackpressureReadOccupancyThreshold: 0.85,
			DBBackpressureMaxWait: 75 * time.Millisecond,
		},
		Store: h.paths.api.queries, Queue: h.paths.api.queue, TxPool: h.paths.api.db, AnalyticsDB: h.pools.analyticsDB,
		PoolStatter: apiStats, TriggerPoolStatter: triggerStats, AnalyticsPoolStatter: analyticsStats,
	})
	t.Cleanup(srv.Close)
	return srv
}

func TestRequestPoolsAreIsolated(t *testing.T) {
	const answersWithin = 5 * time.Second
	for _, tc := range []struct {
		name string
		full func(*databasePools) *pgxpool.Pool
		// triggers and reads are the status each gets.
		triggers, reads int
	}{
		{
			name: "DB-104 a full trigger pool answers triggers 429 at once and leaves reads working",
			full: func(p *databasePools) *pgxpool.Pool { return p.trigger }, triggers: http.StatusTooManyRequests, reads: http.StatusOK,
		},
		{
			name: "DB-105 a full API pool answers reads 429 at once and leaves triggers working",
			full: func(p *databasePools) *pgxpool.Pool { return p.api }, triggers: http.StatusCreated, reads: http.StatusTooManyRequests,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newPathsHarness(t, 24)
			job := testutil.MustCreateJob(t, t.Context(), h.paths.api.queries, nil)
			srv := poolServer(t, h)
			call := func(method, path, body string) (*httptest.ResponseRecorder, time.Duration) {
				ctx, cancel := context.WithTimeout(t.Context(), answersWithin)
				defer cancel()
				req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
				req.Header.Set("X-Internal-Secret", "test-secret-value")
				req.Header.Set("X-Project-Id", job.ProjectID)
				req.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				started := time.Now()
				publicidtest.Customer(srv).ServeHTTP(w, req)
				return w, time.Since(started)
			}
			trigger := func() (*httptest.ResponseRecorder, time.Duration) {
				return call(http.MethodPost, "/v2/jobs/"+job.ID+"/trigger", `{"payload":{"n":1}}`)
			}
			read := func() (*httptest.ResponseRecorder, time.Duration) {
				return call(http.MethodGet, "/v2/jobs/"+job.ID, "")
			}

			w, _ := trigger()
			require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
			w, _ = read()
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			holdAll(t, tc.full(h.pools))

			for path, request := range map[string]struct {
				send func() (*httptest.ResponseRecorder, time.Duration)
				want int
			}{"trigger": {trigger, tc.triggers}, "read": {read, tc.reads}} {
				for range 5 {
					w, took := request.send()
					require.Equal(t, request.want, w.Code, "%s: %s", path, w.Body.String())
					if request.want == http.StatusTooManyRequests {
						assert.Less(t, took, 100*time.Millisecond, path)
						assert.NotEmpty(t, w.Header().Get("Retry-After"), path)
					}
				}
			}
		})
	}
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

// Each path reaches the tenant rows its scope allows, whether the process has a
// pool per path or one for all of them. The sessions run as the application
// role, which row level security applies to.
func TestPathScopesUnderTheApplicationRole(t *testing.T) {
	ctx := context.Background()
	db, err := testutil.SetupTestDB(ctx, "../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	admin := store.New(db.Pool)
	projectA, projectB := testutil.ID("path-scope-a"), testutil.ID("path-scope-b")
	for _, id := range []string{projectA, projectB} {
		require.NoError(t, admin.CreateProject(ctx, &domain.Project{ID: id, OrgID: "org-path-scope", Name: id}))
		testutil.MustCreateJob(t, ctx, admin, &testutil.JobOpts{ProjectID: &id})
	}
	asAppRole := func(cfg *pgxpool.Config) {
		cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
			_, err := conn.Exec(ctx, "SET ROLE strait_app")
			return err
		}
	}

	for _, tc := range []struct {
		name     string
		mode     string
		maxConns int32
		// unscoped is how many projects each path sees naming no scope.
		api, dispatch, timer, background, analytics, service int
	}{
		{name: "a pool per path", mode: "all", maxConns: 20, dispatch: 2, timer: 2, background: 2},
		{name: "an engine process", mode: config.ModeEngine, maxConns: 20, api: 2, dispatch: 2, timer: 2, background: 2, analytics: 2, service: 2},
		{name: "a gateway process", mode: config.ModeGateway, maxConns: 20, api: 2, dispatch: 2, timer: 2, background: 2, analytics: 2, service: 2},
		{name: "one pool for every path", mode: "all", maxConns: 8},
	} {
		pools, err := connectDatabasePools(ctx,
			&config.Config{DatabaseURL: db.ConnStr, Mode: tc.mode, DBMaxConns: tc.maxConns}, asAppRole)
		require.NoError(t, err)
		t.Cleanup(pools.Close)

		t.Run("DB-025 startup accepts the pools of "+tc.name, func(t *testing.T) {
			require.NoError(t, pools.checkScopes(ctx))
		})

		for path, want := range map[string]struct {
			db       *store.ScopedPool
			unscoped int
		}{
			"api":        {db: pools.apiDB, unscoped: tc.api},
			"dispatch":   {db: pools.dispatchDB, unscoped: tc.dispatch},
			"timer":      {db: pools.timerDB, unscoped: tc.timer},
			"background": {db: pools.backgroundDB, unscoped: tc.background},
			"analytics":  {db: pools.analyticsDB, unscoped: tc.analytics},
			"service":    {db: pools.serviceDB, unscoped: tc.service},
		} {
			t.Run("DB-025 the "+path+" path with "+tc.name, func(t *testing.T) {
				count := func(ctx context.Context) int {
					var n int
					require.NoError(t, want.db.QueryRow(ctx, "SELECT count(DISTINCT project_id) FROM jobs").Scan(&n))
					return n
				}
				assert.Equal(t, want.unscoped, count(ctx), "no scope")
				assert.Equal(t, 1, count(store.ProjectScopedContext(ctx, projectA)), "one project")
				assert.Equal(t, 1, count(store.ProjectScopedContext(store.TriggerContext(ctx), projectA)), "a trigger of one project")
				assert.Equal(t, 2, count(store.PlatformContext(ctx, store.PlatformScheduler)), "platform work")
				assert.Equal(t, 2, count(store.PlatformContext(ctx, store.PlatformCredential)), "credential lookup")
				assert.Equal(t, want.unscoped, count(ctx), "nothing stays on a connection")
			})
		}
	}
}

// A pool counts the opening of a connection among the waits for one. Before it has opened all of
// its connections, a slow connect must not read as requests that wait for each other.
func TestSlowConnectIsNotPoolPressure(t *testing.T) {
	t.Run("REST-482 the pool tells a wait for a new connection from a wait for a used one", func(t *testing.T) {
		const slow = 60 * time.Millisecond
		ctx := context.Background()
		db, err := testutil.SetupTestDB(ctx, "../../migrations")
		require.NoError(t, err)
		t.Cleanup(func() { db.Cleanup(context.Background()) })
		cfg, err := pgxpool.ParseConfig(db.ConnStr)
		require.NoError(t, err)
		cfg.MaxConns, cfg.MinConns = 2, 0
		cfg.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
			time.Sleep(slow)
			return nil
		}
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		pressure := newWorkerPressure(pool, &config.Config{DBBackpressureAcquireWaitThreshold: slow / 2})

		require.NoError(t, pool.Ping(ctx))

		stats := pgxPoolStatter{pool: pool}.BackpressureStats()
		assert.EqualValues(t, 1, stats.EmptyAcquireCount)
		assert.GreaterOrEqual(t, stats.EmptyAcquireWaitTime, slow, "pgx counts the connect as a wait")
		assert.EqualValues(t, 1, stats.TotalConns, "of the two it may open")
		assert.False(t, pressure.high())

		holdAll(t, pool)
		assert.False(t, pressure.high(), "that opened the last connection")
	})
}
