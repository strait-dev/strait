//go:build integration

package rest

import (
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
)

// wireTrip is one round trip a request waited for: what it went to, what it sent and how long
// the answer took. A pipeline or a batch is one trip with several statements.
type wireTrip struct {
	system     string
	statements []string
	took       time.Duration
}

func (w wireTrip) String() string {
	return fmt.Sprintf("%-5s %6dus  %s", w.system, w.took.Microseconds(), strings.Join(w.statements, " | "))
}

type wireRequestKey struct{}

// wireLog records, in order, the round trips to Postgres and Redis made under the context of one
// request. Work another goroutine does on a context of its own is not the request's.
type wireLog struct {
	mu    sync.Mutex
	trips []*wireTrip
}

var (
	_ pgx.QueryTracer = (*wireLog)(nil)
	_ pgx.BatchTracer = (*wireLog)(nil)
	_ redis.Hook      = (*wireLog)(nil)
)

type wireOpen struct{}

type wireOpenTrip struct {
	trip  *wireTrip
	began time.Time
}

func (l *wireLog) open(ctx context.Context, system string, statements ...string) context.Context {
	if ctx.Value(wireRequestKey{}) == nil {
		return ctx
	}
	trip := &wireTrip{system: system, statements: statements}
	l.mu.Lock()
	l.trips = append(l.trips, trip)
	l.mu.Unlock()
	return context.WithValue(ctx, wireOpen{}, &wireOpenTrip{trip: trip, began: time.Now()})
}

func (l *wireLog) close(ctx context.Context) {
	if open, ok := ctx.Value(wireOpen{}).(*wireOpenTrip); ok {
		l.mu.Lock()
		open.trip.took = time.Since(open.began)
		l.mu.Unlock()
	}
}

func wireSQL(sql string) string {
	sql = strings.Join(strings.Fields(sql), " ")
	return sql[:min(len(sql), 90)]
}

func (l *wireLog) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	// The last use of a key is written behind the request, on a context derived from it.
	if strings.Contains(data.SQL, "last_used_at") {
		return ctx
	}
	return l.open(ctx, "pg", wireSQL(data.SQL))
}

func (l *wireLog) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	l.close(ctx)
}

func (l *wireLog) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	statements := make([]string, 0, data.Batch.Len())
	for _, query := range data.Batch.QueuedQueries {
		if strings.Contains(query.SQL, "last_used_at") {
			return ctx
		}
		statements = append(statements, wireSQL(query.SQL))
	}
	return l.open(ctx, "pg", statements...)
}

func (l *wireLog) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (l *wireLog) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchEndData) {
	l.close(ctx)
}

func (l *wireLog) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func (l *wireLog) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		sent := describe(cmd)
		if len(sent) == 0 {
			return next(ctx, cmd)
		}
		open := l.open(ctx, "redis", sent...)
		defer l.close(open)
		return next(ctx, cmd)
	}
}

func (l *wireLog) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		sent := describe(cmds...)
		if len(sent) == 0 {
			return next(ctx, cmds)
		}
		open := l.open(ctx, "redis", sent...)
		defer l.close(open)
		return next(ctx, cmds)
	}
}

func (l *wireLog) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.trips = nil
}

// of returns the trips to one system.
func (l *wireLog) of(system string) []wireTrip {
	l.mu.Lock()
	defer l.mu.Unlock()
	var trips []wireTrip
	for _, trip := range l.trips {
		if trip.system == system {
			trips = append(trips, *trip)
		}
	}
	return trips
}

func (l *wireLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out strings.Builder
	for i, trip := range l.trips {
		fmt.Fprintf(&out, "%2d %s\n", i+1, trip)
	}
	return out.String()
}

// wireProject is a project of a wireRig with one job and an API key.
type wireProject struct {
	id, jobID, key string
}

// wireRig is a server put together as production does it: scoped pools, the enqueue token bucket,
// usage leases and the caches in Redis.
type wireRig struct {
	server *Server
	db     *testutil.TestDB
	pool   *pgxpool.Pool
	redis  *redis.Client
	bucket *queue.Backpressure
	log    *wireLog
	// callers numbers the bulk triggers.
	callers atomic.Int64
}

type wireOptions struct {
	maxConns int32
	bucket   queue.BackpressureConfig
	// gated puts the admission gate of the trigger pool in front of the server.
	gated bool
}

func newWireRig(tb testing.TB, opts wireOptions) *wireRig {
	tb.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	logger, output := slog.Default(), log.Writer()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	log.SetOutput(io.Discard)
	tb.Cleanup(func() {
		slog.SetDefault(logger)
		log.SetOutput(output)
	})
	env, err := testutil.SetupSharedTestEnv(ctx, "../../migrations", "api-trigger-wire")
	require.NoError(tb, err)
	tb.Cleanup(func() { env.Cleanup(context.Background()) })
	require.NoError(tb, env.DB.CleanTables(ctx))
	require.NoError(tb, env.Redis.FlushAll(ctx))

	wire := &wireLog{}
	cfg, err := pgxpool.ParseConfig(env.DB.ConnStr)
	require.NoError(tb, err)
	cfg.MaxConns = max(opts.maxConns, 4)
	cfg.ConnConfig.Tracer = wire
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(tb, err)
	tb.Cleanup(pool.Close)
	db := store.NewScopedPool(pool, pool, false)

	client := redis.NewClient(env.Redis.Options())
	tb.Cleanup(func() { _ = client.Close() })
	client.AddHook(wire)

	meters, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: db})
	require.NoError(tb, err)
	leases := tasks.New(tb)
	leases.Go(func() { _ = meters.RunLeases(store.PlatformContext(ctx, store.PlatformScheduler)) })
	tb.Cleanup(func() {
		cancel()
		leases.Wait()
	})

	queries := store.NewWithContextRouting(db)
	queries.SetSecretEncryptionKey("trigger-wire-encryption-key-32ch")
	bucket := queue.NewBackpressure(db, opts.bucket, true)
	var stats, triggerStats PoolStatter
	if opts.gated {
		stats, triggerStats = newMockPoolStatter(0, 100), loadPoolStatter{pool}
	}
	server := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey,
			RateLimitRequests: 1_000_000, TriggerRateLimitRequests: 1_000_000, TriggerRateLimitWindow: time.Minute,
			APIKeyCacheTTL: time.Minute, PermissionCacheTTL: 5 * time.Minute, ProjectQuotaCacheTTL: time.Minute,
			JobCacheTTL: 5 * time.Minute, JobDepsCacheTTL: 5 * time.Minute, MaxBulkTriggerItems: 500,
			DBBackpressureMaxWait: 75 * time.Millisecond,
		},
		Store: queries,
		Queue: queue.NewPgQueQueue(db, queue.NewPostgresRunWriter(db, queue.WithBackpressureController(bucket)), queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  "trigger-wire-" + uuid.Must(uuid.NewV7()).String(),
			ReceiveWindow: 100,
			RunAdmission:  queue.UsageRunAdmission(meters),
			RunCounter:    queue.UsageRunCounter(meters),
		}),
		TxPool:             db,
		RedisClient:        client,
		PoolStatter:        stats,
		TriggerPoolStatter: triggerStats,
	})
	tb.Cleanup(server.Close)
	return &wireRig{server: server, db: env.DB, pool: pool, redis: client, bucket: bucket, log: wire}
}

// project creates a project with a job and an API key that may do anything in it.
func (r *wireRig) project(tb testing.TB, name string, quota bool) wireProject {
	tb.Helper()
	ctx := context.Background()
	setup := store.New(r.db.Pool)
	projectID := testutil.ID("trigger-wire-" + name)
	require.NoError(tb, setup.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-trigger-wire", Name: projectID}))
	if quota {
		_, err := r.db.Pool.Exec(ctx,
			`INSERT INTO project_settings (project_id, max_queued_runs, max_running_runs) VALUES ($1, 100000000, 100000000)`, projectID)
		require.NoError(tb, err)
	}
	job := testutil.MustCreateJob(tb, ctx, setup, &testutil.JobOpts{ProjectID: &projectID})
	raw := "strait_" + strings.ReplaceAll(uuid.Must(uuid.NewV7()).String(), "-", "") + strings.Repeat("0", 32)
	require.NoError(tb, setup.CreateAPIKey(ctx, &domain.APIKey{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: projectID, Name: "wire", KeyHash: crypto.HashAPIKey(raw),
		KeyPrefix: raw[:12], Scopes: []string{domain.PermissionAll},
	}))
	return wireProject{id: projectID, jobID: job.ID, key: raw}
}

// toWorkers makes the project's job one that workers of a queue run. Call it before the first trigger.
func (r *wireRig) toWorkers(tb testing.TB, project wireProject, queueName string) {
	tb.Helper()
	for _, sql := range []string{
		`UPDATE jobs SET dispatch_mode = 'worker', queue_name = $2 WHERE id = $1::uuid`,
		`UPDATE job_versions SET dispatch_mode = 'worker', queue_name = $2 WHERE job_id = $1::uuid`,
	} {
		_, err := r.db.Pool.Exec(tb.Context(), sql, project.jobID, queueName)
		require.NoError(tb, err)
	}
}

// post sends a request with the project's API key and leaves its round trips in the log.
func (r *wireRig) post(project wireProject, path, body, idempotencyKey string) *httptest.ResponseRecorder {
	r.log.reset()
	ctx := context.WithValue(context.Background(), wireRequestKey{}, true)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
	if strings.HasSuffix(path, "/bulk-trigger") {
		// The route takes a few requests a minute from one address.
		req.RemoteAddr = fmt.Sprintf("10.0.0.%d:1234", r.callers.Add(1))
	}
	req.Header.Set("Authorization", "Bearer "+project.key)
	req.Header.Set("Content-Type", "application/json")
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	rec := httptest.NewRecorder()
	publicidtest.Customer(r.server).ServeHTTP(rec, req)
	return rec
}

func (r *wireRig) trigger(project wireProject, idempotencyKey string) *httptest.ResponseRecorder {
	return r.post(project, "/v2/jobs/"+project.jobID+"/trigger", `{"payload":{"n":1}}`, idempotencyKey)
}

// standardBucket is the enqueue token bucket a server starts with.
var standardBucket = queue.BackpressureConfig{DefaultMaxTokens: 1000, DefaultRefillPerSec: 500, LocalLeaseSize: 32}

// wireCases are the single triggers whose round trips are fixed.
var wireCases = []struct {
	name            string
	quota, keyed    bool
	worker          bool
	postgres, redis int
}{
	{name: "no key", postgres: 1, redis: 1},
	{name: "idempotency key", keyed: true, postgres: 4, redis: 1},
	{name: "run quotas", quota: true, postgres: 3, redis: 1},
	{name: "run quotas and idempotency key", quota: true, keyed: true, postgres: 5, redis: 1},
	{name: "worker job", worker: true, postgres: 1, redis: 1},
	{name: "worker job and idempotency key", worker: true, keyed: true, postgres: 4, redis: 1},
}

// TestTriggerWireTrips fixes the round trips of a trigger whose caches are warm. Each is time the
// request waits, and each one to Postgres is time it holds a connection.
func TestTriggerWireTrips(t *testing.T) {
	bucket := standardBucket
	bucket.DefaultMaxTokens = 100_000
	rig := newWireRig(t, wireOptions{bucket: bucket})
	for _, c := range wireCases {
		t.Run("RUNS-430 "+c.name, func(t *testing.T) {
			project := rig.project(t, strings.ReplaceAll(c.name, " ", "-"), c.quota)
			if c.worker {
				rig.toWorkers(t, project, "gpu")
			}
			send := func(i int) {
				key := ""
				if c.keyed {
					key = fmt.Sprintf("%s-%d", c.name, i)
				}
				rec := rig.trigger(project, key)
				require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
			}
			// Every connection of the pool prepares the statements once, and the first runs take
			// the usage and token leases.
			for i := range 20 {
				send(i)
			}
			// A lease is refilled now and then, so the trigger is the cheapest of a few.
			var trips string
			postgres, reads := math.MaxInt, math.MaxInt
			for i := range 5 {
				send(100 + i)
				if sent := len(rig.log.of("pg")); sent < postgres {
					postgres, reads, trips = sent, len(rig.log.of("redis")), rig.log.String()
				}
			}
			t.Logf("%s\n%s", c.name, trips)
			assert.Equal(t, c.postgres, postgres, trips)
			assert.Equal(t, c.redis, reads, trips)
			if c.quota {
				_, held, locked := strings.Cut(trips, "pg_advisory_xact_lock($1::int")
				require.True(t, locked, trips)
				assert.LessOrEqual(t, strings.Count(held, " pg "), 3, "round trips under the project's admission lock: %s", trips)
				assert.NotContains(t, held, " redis ", "no cache is read under the lock")
			}
		})
	}
}

// Triggers that race for the last free places of a quota get exactly those places, though the lock
// and the count travel together.
func TestTriggerWire_QuotaIsExact(t *testing.T) {
	const places, callers = 7, 40
	rig := newWireRig(t, wireOptions{bucket: standardBucket, maxConns: 16})
	for _, keyed := range []bool{false, true} {
		t.Run(fmt.Sprintf("RUNS-431 %d triggers race for %d queued places, keyed=%t", callers, places, keyed), func(t *testing.T) {
			project := rig.project(t, fmt.Sprintf("exact-%t", keyed), true)
			_, err := rig.db.Pool.Exec(t.Context(),
				`UPDATE project_settings SET max_queued_runs = $2 WHERE project_id = $1`, project.id, places)
			require.NoError(t, err)

			var created, refused, busy atomic.Int64
			callersDone := tasks.New(t)
			for i := range callers {
				callersDone.Go(func() {
					key := ""
					if keyed {
						key = fmt.Sprintf("exact-%d", i)
					}
					for {
						rec := rig.trigger(project, key)
						switch {
						case rec.Code == http.StatusCreated:
							created.Add(1)
						case strings.Contains(rec.Body.String(), "queued quota exceeded"):
							refused.Add(1)
						case rec.Code == http.StatusTooManyRequests || rec.Code == http.StatusServiceUnavailable:
							// The lock or a connection was busy: the caller sends the trigger again.
							busy.Add(1)
							time.Sleep(5 * time.Millisecond)
							continue
						default:
							assert.Fail(t, "unexpected answer", "%d %s", rec.Code, rec.Body.String())
						}
						return
					}
				})
			}
			callersDone.Wait()
			t.Logf("busy answers: %d", busy.Load())

			var stored, events, claimed, kept int
			require.NoError(t, rig.db.Pool.QueryRow(t.Context(), `
				SELECT (SELECT count(*) FROM runs WHERE project_id = $1::uuid),
				       (SELECT count(*) FROM event_outbox WHERE project_id = $1::uuid AND topic = 'run.created'),
				       (SELECT count(*) FROM trigger_keys WHERE project_id = $1::uuid),
				       (SELECT count(*) FROM idempotency_keys WHERE project_id = $1::uuid)`, project.id).
				Scan(&stored, &events, &claimed, &kept))
			assert.Equal(t, int64(places), created.Load())
			assert.Equal(t, int64(callers-places), refused.Load())
			assert.Equal(t, places, stored)
			assert.Equal(t, places, events, "every run has its event")
			if keyed {
				assert.Equal(t, places, claimed, "a refused trigger leaves no key")
				assert.Equal(t, places, kept, "a refused trigger leaves no response")
			}
		})
	}
}

// BenchmarkTriggerWire reports what one trigger costs, alone and with eight callers.
func BenchmarkTriggerWire(b *testing.B) {
	bucket := queue.BackpressureConfig{DefaultMaxTokens: 1_000_000_000, DefaultRefillPerSec: 1_000_000, LocalLeaseSize: 32}
	for _, callers := range []int{1, 8} {
		for _, c := range wireCases {
			b.Run(fmt.Sprintf("%s/callers=%d", strings.ReplaceAll(c.name, " ", "_"), callers), func(b *testing.B) {
				rig := newWireRig(b, wireOptions{bucket: bucket, maxConns: 16})
				project := rig.project(b, "bench", c.quota)
				if c.worker {
					rig.toWorkers(b, project, "gpu")
				}
				var next atomic.Int64
				send := func() {
					key := ""
					if c.keyed {
						key = fmt.Sprintf("bench-%d", next.Add(1))
					}
					for rig.trigger(project, key).Code != http.StatusCreated {
						time.Sleep(time.Millisecond)
					}
				}
				for range 50 {
					send()
				}
				b.ReportAllocs()
				b.ResetTimer()
				var left atomic.Int64
				left.Store(int64(b.N))
				work := tasks.New(b)
				for range callers {
					work.Go(func() {
						for left.Add(-1) >= 0 {
							send()
						}
					})
				}
				work.Wait()
			})
		}
	}
}
