//go:build integration

package rest

import (
	"context"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
	"strait/internal/usage"
)

// TestAPIPoolSizeUnderLoad measures what the size of the API's connection pool does under
// load. It asserts nothing about speed and runs only when STRAIT_API_LOAD is set:
//
//	STRAIT_API_LOAD=1 go test -tags integration -run TestAPIPoolSizeUnderLoad -v ./internal/rest/
//
// STRAIT_API_LOAD_SIZES (default "18,20,28,34,50") are the pool sizes to compare.
// STRAIT_API_LOAD_CLIENTS (default 200) is the number of closed-loop clients, so a size of 2x
// or 5x the default is an overload of that factor. STRAIT_API_LOAD_ROUNDS (default 3),
// STRAIT_API_LOAD_NETS (default "near,far") and STRAIT_API_LOAD_OPS (default "trigger,read";
// "direct" is a trigger of a project with no run limit) narrow the run. STRAIT_API_LOAD_MAX_WAIT_MS sets DB_BACKPRESSURE_MAX_WAIT (default 75); 0
// sheds a full pool at once, as before the wait existed. STRAIT_API_LOAD_GATE=off turns the
// admission control off, to show what the database does without it.
// Clients are closed loops that wait 50ms after a 429 before they send the next request.
// "far" puts 1ms between the server and PostgreSQL, so that a request holds its connection
// while it waits for the network, as it does against a database on another machine.
func TestAPIPoolSizeUnderLoad(t *testing.T) {
	if os.Getenv("STRAIT_API_LOAD") == "" {
		t.Skip("set STRAIT_API_LOAD=1 to measure")
	}
	clients := 200
	if env := os.Getenv("STRAIT_API_LOAD_CLIENTS"); env != "" {
		n, err := strconv.Atoi(env)
		require.NoError(t, err)
		clients = n
	}
	const (
		warmup  = 2 * time.Second
		measure = 6 * time.Second
	)
	rounds, maxWait := 3, 75*time.Millisecond
	if env := os.Getenv("STRAIT_API_LOAD_ROUNDS"); env != "" {
		n, err := strconv.Atoi(env)
		require.NoError(t, err)
		rounds = n
	}
	if env := os.Getenv("STRAIT_API_LOAD_MAX_WAIT_MS"); env != "" {
		n, err := strconv.Atoi(env)
		require.NoError(t, err)
		maxWait = time.Duration(n) * time.Millisecond
	}
	wanted := func(env, name, all string) bool {
		list := all
		if v := os.Getenv(env); v != "" {
			list = v
		}
		return slices.Contains(strings.Split(list, ","), name)
	}
	sizes := []int{18, 20, 28, 34, 50}
	if env := os.Getenv("STRAIT_API_LOAD_SIZES"); env != "" {
		sizes = nil
		for field := range strings.SplitSeq(env, ",") {
			size, err := strconv.Atoi(field)
			require.NoError(t, err)
			sizes = append(sizes, size)
		}
	}

	ctx := context.Background()
	logger, output := slog.Default(), log.Writer()
	if os.Getenv("STRAIT_API_LOAD_LOGS") == "" {
		slog.SetDefault(slog.New(slog.DiscardHandler))
		log.SetOutput(io.Discard)
	}
	t.Cleanup(func() {
		slog.SetDefault(logger)
		log.SetOutput(output)
	})

	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-pool-load")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	// Runs left by an earlier measurement slow every later one.
	require.NoError(t, db.CleanTables(ctx))

	// Triggers are spread over projects so that no one row decides the result.
	setup := store.New(db.Pool)
	type target struct{ projectID, jobID string }
	targets := make([]target, 20)
	for i := range targets {
		projectID := testutil.ID("pool-load-" + strconv.Itoa(i))
		require.NoError(t, setup.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-pool-load", Name: projectID}))
		_, err := db.Pool.Exec(ctx,
			`INSERT INTO project_settings (project_id, max_queued_runs, max_running_runs) VALUES ($1, 100000000, 100000000)`, projectID)
		require.NoError(t, err)
		job := testutil.MustCreateJob(t, ctx, setup, &testutil.JobOpts{ProjectID: &projectID})
		targets[i] = target{projectID: projectID, jobID: job.ID}
	}

	// The projects of the "direct" op have no run limit, so their triggers take the direct path of
	// the admission guard, which holds no transaction of its own.
	directTargets := make([]target, 20)
	for i := range directTargets {
		projectID := testutil.ID("pool-load-direct-" + strconv.Itoa(i))
		require.NoError(t, setup.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-pool-load", Name: projectID}))
		job := testutil.MustCreateJob(t, ctx, setup, &testutil.JobOpts{ProjectID: &projectID})
		directTargets[i] = target{projectID: projectID, jobID: job.ID}
	}

	direct, err := pgxpool.ParseConfig(db.ConnStr)
	require.NoError(t, err)
	database := net.JoinHostPort(direct.ConnConfig.Host, strconv.Itoa(int(direct.ConnConfig.Port)))
	far := delayedListener(t, database, time.Millisecond)

	serve := func(t *testing.T, connString string, size int) (*Server, func()) {
		t.Helper()
		poolConfig, err := store.NewPoolConfig(&config.Config{DatabaseURL: connString, DBMaxConns: int32(size), DBMinConns: int32(size / 5)})
		require.NoError(t, err)
		pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
		require.NoError(t, err)
		meters, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool})
		require.NoError(t, err)
		srv := NewServer(ServerDeps{
			// The backpressure settings are the defaults of a server.
			Config: &config.Config{
				InternalSecret:                     "test-secret-value",
				JWTSigningKey:                      testJWTSigningKey,
				DBBackpressureSampleInterval:       100 * time.Millisecond,
				DBBackpressureAcquireWaitThreshold: 50 * time.Millisecond,
				DBBackpressureOccupancyThreshold:   0.9,
				// The read share and the wait are the defaults of a server.
				DBBackpressureReadOccupancyThreshold: 0.85,
				DBBackpressureMaxWait:                maxWait,
				DBBackpressureDisabled:               os.Getenv("STRAIT_API_LOAD_GATE") == "off",
			},
			Store: store.NewWithContextRouting(pool),
			Queue: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
				TickInterval:  10 * time.Millisecond,
				ConsumerName:  "pool-load-" + uuid.Must(uuid.NewV7()).String(),
				ReceiveWindow: 100,
				RunAdmission:  queue.UsageRunAdmission(meters),
			}),
			TxPool:      pool,
			PoolStatter: loadPoolStatter{pool},
		})
		return srv, func() {
			srv.Close()
			pool.Close()
		}
	}

	var seenCodes sync.Map
	request := func(srv *Server, method, path, projectID, body string) int {
		req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		publicidtest.Customer(srv).ServeHTTP(rec, req)
		if rec.Code >= http.StatusBadRequest {
			if _, seen := seenCodes.LoadOrStore(rec.Code, true); !seen {
				t.Logf("CODE %d %s", rec.Code, rec.Body.String())
			}
		}
		return rec.Code
	}
	trigger := func(srv *Server, n int) int {
		to := targets[n%len(targets)]
		return request(srv, http.MethodPost, "/v2/jobs/"+to.jobID+"/trigger", to.projectID, `{"payload":{"n":1}}`)
	}
	triggerDirect := func(srv *Server, n int) int {
		to := directTargets[n%len(directTargets)]
		return request(srv, http.MethodPost, "/v2/jobs/"+to.jobID+"/trigger", to.projectID, `{"payload":{"n":1}}`)
	}
	read := func(srv *Server, n int) int {
		from := targets[n%len(targets)]
		if n%2 == 0 {
			return request(srv, http.MethodGet, "/v2/jobs/"+from.jobID, from.projectID, "")
		}
		return request(srv, http.MethodGet, "/v2/runs?limit=20", from.projectID, "")
	}

	// Rows for the list reads, and the queue routes, before anything is timed.
	seeder, closeSeeder := serve(t, db.ConnStr, 10)
	for i := range 20 * len(targets) {
		require.Equal(t, http.StatusCreated, trigger(seeder, i))
	}
	closeSeeder()

	type sample struct {
		ok, shed, other int
		latencies       []time.Duration
		shedLatencies   []time.Duration
	}
	load := func(srv *Server, op func(*Server, int) int) (float64, sample) {
		perClient := make([]sample, clients)
		start := time.Now()
		from, until := start.Add(warmup), start.Add(warmup+measure)
		running := tasks.New(t)
		for c := range clients {
			running.Go(func() {
				mine := &perClient[c]
				for n := c; time.Now().Before(until); n += clients {
					began := time.Now()
					code := op(srv, n)
					counted := began.After(from) && began.Before(until)
					switch {
					case code == http.StatusTooManyRequests:
						if counted {
							mine.shed++
							mine.shedLatencies = append(mine.shedLatencies, time.Since(began))
						}
						time.Sleep(50 * time.Millisecond)
					case code < http.StatusBadRequest:
						if counted {
							mine.ok++
							mine.latencies = append(mine.latencies, time.Since(began))
						}
					default:
						if counted {
							mine.other++
						}
					}
				}
			})
		}
		running.Wait()
		var total sample
		for _, s := range perClient {
			total.ok, total.shed, total.other = total.ok+s.ok, total.shed+s.shed, total.other+s.other
			total.latencies = append(total.latencies, s.latencies...)
			total.shedLatencies = append(total.shedLatencies, s.shedLatencies...)
		}
		slices.Sort(total.latencies)
		slices.Sort(total.shedLatencies)
		return float64(total.ok) / measure.Seconds(), total
	}

	percentile := func(sorted []time.Duration, p int) time.Duration {
		if len(sorted) == 0 {
			return 0
		}
		return sorted[min(len(sorted)*p/100, len(sorted)-1)]
	}

	// Rounds are interleaved so that drift over the run falls on every size alike.
	for round := range rounds {
		for _, network := range []struct{ name, connString string }{{"near", db.ConnStr}, {"far", far(direct)}} {
			if !wanted("STRAIT_API_LOAD_NETS", network.name, "near,far") {
				continue
			}
			for _, op := range []struct {
				name string
				do   func(*Server, int) int
			}{{"trigger", trigger}, {"read", read}, {"direct", triggerDirect}} {
				if !wanted("STRAIT_API_LOAD_OPS", op.name, "trigger,read") {
					continue
				}
				for _, size := range sizes {
					srv, done := serve(t, network.connString, size)
					cpuBefore := postgresCPUTicks()
					rps, got := load(srv, op.do)
					cpu := postgresCPUSince(cpuBefore) / (warmup + measure).Seconds()
					done()
					t.Logf("LOAD round=%d net=%s op=%s conns=%d ok_rps=%.0f shed_pct=%.1f other=%d p50_ms=%.1f p99_ms=%.1f shed_p99_ms=%.1f db_cpu_cores=%.2f",
						round, network.name, op.name, size, rps,
						100*float64(got.shed)/float64(max(got.ok+got.shed+got.other, 1)), got.other,
						float64(percentile(got.latencies, 50).Microseconds())/1000,
						float64(percentile(got.latencies, 99).Microseconds())/1000,
						float64(percentile(got.shedLatencies, 99).Microseconds())/1000, cpu)
				}
			}
		}
	}
}

// loadPoolStatter gives the backpressure middleware the pool's numbers, as cmd/strait does.
type loadPoolStatter struct{ pool *pgxpool.Pool }

func (s loadPoolStatter) AcquiredConns() int32     { return s.pool.Stat().AcquiredConns() }
func (s loadPoolStatter) MaxConns() int32          { return s.pool.Stat().MaxConns() }
func (s loadPoolStatter) EmptyAcquireCount() int64 { return s.pool.Stat().EmptyAcquireCount() }
func (s loadPoolStatter) EmptyAcquireWaitTime() time.Duration {
	return s.pool.Stat().EmptyAcquireWaitTime()
}

// delayedListener forwards to target, holding what a client sends for delay, and returns
// how to turn a pool config's connection string into one that goes through it.
func delayedListener(t *testing.T, target string, delay time.Duration) func(*pgxpool.Config) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	forwarding := tasks.New(t)
	forwarding.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			type chunk struct {
				data []byte
				due  time.Time
			}
			held := make(chan chunk, 1024)
			forwarding.Go(func() {
				defer close(held)
				buf := make([]byte, 32<<10)
				for {
					n, err := client.Read(buf)
					if n > 0 {
						held <- chunk{data: slices.Clone(buf[:n]), due: time.Now().Add(delay)}
					}
					if err != nil {
						return
					}
				}
			})
			forwarding.Go(func() {
				defer func() { _ = server.Close() }()
				for next := range held {
					time.Sleep(time.Until(next.due))
					if _, err := server.Write(next.data); err != nil {
						_ = client.Close()
					}
				}
			})
			forwarding.Go(func() {
				defer func() { _ = client.Close() }()
				_, _ = io.Copy(client, server)
			})
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		forwarding.Wait()
	})
	return func(direct *pgxpool.Config) string {
		cc := direct.ConnConfig
		host, port, err := net.SplitHostPort(listener.Addr().String())
		require.NoError(t, err)
		return "postgres://" + cc.User + ":" + cc.Password + "@" + net.JoinHostPort(host, port) + "/" + cc.Database + "?sslmode=disable"
	}
}

// postgresCPUTicks is the CPU time, user plus system, in clock ticks, of every postgres
// process on the machine by process id. The database of the test runs in a container on the
// same kernel, so what a process used between two calls is what the database used in between.
func postgresCPUTicks() map[string]float64 {
	ticks := map[string]float64{}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return ticks
	}
	for _, entry := range entries {
		comm, err := os.ReadFile("/proc/" + entry.Name() + "/comm")
		if err != nil || !strings.HasPrefix(string(comm), "postgres") {
			continue
		}
		stat, err := os.ReadFile("/proc/" + entry.Name() + "/stat")
		if err != nil {
			continue
		}
		// The process name is in parentheses and may hold spaces: count fields after it.
		text := string(stat)
		fields := strings.Fields(text[strings.LastIndex(text, ")")+1:])
		if len(fields) < 13 {
			continue
		}
		user, _ := strconv.ParseFloat(fields[11], 64)
		system, _ := strconv.ParseFloat(fields[12], 64)
		ticks[entry.Name()] = user + system
	}
	return ticks
}

// postgresCPUSince is the CPU seconds the postgres processes used since before was taken. A
// process that started in between counts from zero. One that ended in between is not seen.
func postgresCPUSince(before map[string]float64) float64 {
	const ticksPerSecond = 100
	var used float64
	for pid, now := range postgresCPUTicks() {
		used += now - before[pid]
	}
	return used / ticksPerSecond
}
