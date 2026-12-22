//go:build integration

package rest

import (
	"context"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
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

// holdTracer times what a pool does for one request: how long the
// connection is held (BEGIN to COMMIT), how much of that is the server working on a
// statement, and how much is the application between statements.
type holdTracer struct {
	mu       sync.Mutex
	txConn   *pgx.Conn
	done     bool
	others   []string
	began    time.Time
	started  time.Time
	inSQL    time.Duration
	held     time.Duration
	trips    int
	slowest  string
	slowTime time.Duration
	steps    []string
	// batch holds the statements of the batch under way.
	batch []string
}

type tracedSQL struct{}

// inRequest reports whether a statement of conn belongs to the request's transaction
// window, and notes the ones that run on another connection inside it.
func (h *holdTracer) window(conn *pgx.Conn, sql string) (own bool) {
	if h.done || h.began.IsZero() {
		return false
	}
	if conn != h.txConn {
		h.others = append(h.others, strings.Join(strings.Fields(sql), " "))
		return false
	}
	return true
}

func (h *holdTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	h.mu.Lock()
	defer h.mu.Unlock()
	if strings.EqualFold(strings.TrimSpace(data.SQL), "begin") && h.began.IsZero() {
		h.began, h.txConn = time.Now(), conn
	}
	if h.window(conn, data.SQL) {
		h.started = time.Now()
	}
	return context.WithValue(ctx, tracedSQL{}, data.SQL)
}

func (h *holdTracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.done || conn != h.txConn {
		return
	}
	took := time.Since(h.started)
	h.inSQL += took
	h.trips++
	sql, _ := ctx.Value(tracedSQL{}).(string)
	sql = strings.Join(strings.Fields(sql), " ")
	if len(sql) > 110 {
		sql = sql[:110]
	}
	h.steps = append(h.steps, took.Round(time.Microsecond).String()+" "+sql)
	if took > h.slowTime {
		h.slowest, h.slowTime = sql, took
	}
	if data.CommandTag.String() == "COMMIT" {
		h.held, h.done = time.Since(h.began), true
	}
}

func (h *holdTracer) reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.began, h.txConn, h.done, h.others, h.held, h.inSQL, h.trips, h.slowest, h.slowTime, h.steps = time.Time{}, nil, false, nil, 0, 0, 0, "", 0, nil
	h.batch = nil
}

func (h *holdTracer) TraceBatchStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.began.IsZero() && strings.EqualFold(data.Batch.QueuedQueries[0].SQL, "begin") {
		h.began, h.txConn = time.Now(), conn
	}
	if h.window(conn, "(batch)") {
		h.started = time.Now()
	}
	return ctx
}

func (h *holdTracer) TraceBatchQuery(_ context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.done || conn != h.txConn {
		return
	}
	h.batch = append(h.batch, strings.Join(strings.Fields(data.SQL), " "))
}

func (h *holdTracer) TraceBatchEnd(_ context.Context, conn *pgx.Conn, _ pgx.TraceBatchEndData) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.done || conn != h.txConn {
		return
	}
	took := time.Since(h.started)
	h.inSQL += took
	h.trips++
	h.steps = append(h.steps, took.Round(time.Microsecond).String()+" "+strings.Join(h.batch, " | "))
	if took > h.slowTime {
		h.slowest, h.slowTime = strings.Join(h.batch, " | "), took
	}
	if slices.Contains(h.batch, "commit") {
		h.held, h.done = time.Since(h.began), true
	}
	h.batch = nil
}

var _ pgx.BatchTracer = (*holdTracer)(nil)

// connTimeHarness is a server on a small pool whose tracer follows one trigger at
// a time.
type connTimeHarness struct {
	tracer  *holdTracer
	trigger func() time.Duration
}

func newConnTimeHarness(tb testing.TB) *connTimeHarness {
	tb.Helper()
	ctx := context.Background()
	logger, output := slog.Default(), log.Writer()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	log.SetOutput(io.Discard)
	tb.Cleanup(func() {
		slog.SetDefault(logger)
		log.SetOutput(output)
	})
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "api-conn-time")
	require.NoError(tb, err)
	tb.Cleanup(func() { db.Cleanup(context.Background()) })
	require.NoError(tb, db.CleanTables(ctx))

	setup := store.New(db.Pool)
	projectID := testutil.ID("conn-time-project")
	require.NoError(tb, setup.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-conn-time", Name: projectID}))
	_, err = db.Pool.Exec(ctx,
		`INSERT INTO project_settings (project_id, max_queued_runs, max_running_runs) VALUES ($1, 100000000, 100000000)`, projectID)
	require.NoError(tb, err)
	job := testutil.MustCreateJob(tb, ctx, setup, &testutil.JobOpts{ProjectID: &projectID})

	tracer := &holdTracer{}
	cfg, err := pgxpool.ParseConfig(db.ConnStr)
	require.NoError(tb, err)
	cfg.MaxConns = 4
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(tb, err)
	tb.Cleanup(pool.Close)
	meters, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: pool})
	require.NoError(tb, err)
	srv := NewServer(ServerDeps{
		Config: &config.Config{InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey},
		Store:  store.NewWithContextRouting(pool),
		Queue: queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{
			TickInterval:  10 * time.Millisecond,
			ConsumerName:  "conn-time-" + uuid.Must(uuid.NewV7()).String(),
			ReceiveWindow: 100,
			RunAdmission:  queue.UsageRunAdmission(meters),
		}),
		TxPool: pool,
	})
	closeOnCleanup(tb, srv)

	trigger := func() time.Duration {
		tracer.reset()
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v2/jobs/"+job.ID+"/trigger", strings.NewReader(`{"payload":{"n":1}}`))
		req.Header.Set("X-Internal-Secret", "test-secret-value")
		req.Header.Set("X-Project-Id", projectID)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		began := time.Now()
		publicidtest.Customer(srv).ServeHTTP(rec, req)
		require.Equal(tb, http.StatusCreated, rec.Code, rec.Body.String())
		return time.Since(began)
	}
	return &connTimeHarness{tracer: tracer, trigger: trigger}
}

// TestTriggerRoundTrips holds the statements of a trigger's transaction to what
// it needs. Each one is time the connection is held and time a lock on the
// project's settings row is held, so the count is the budget a trigger spends.
func TestTriggerRoundTrips(t *testing.T) {
	h := newConnTimeHarness(t)
	for range 5 {
		h.trigger()
	}

	// The audit writer commits the events of the triggers before on the same pool, and the tracer follows
	// the first transaction it sees.
	var steps string
	for tries := 0; tries < 20 && !strings.Contains(steps, "run_slots"); tries++ {
		h.trigger()
		steps = strings.Join(h.tracer.steps, "\n")
	}
	t.Run("RUNS-292 a trigger with both run quotas counts the project's runs in one statement", func(t *testing.T) {
		const count = "SELECT unfinished.runs - running.runs, running.runs FROM"
		require.Equal(t, 1, strings.Count(steps, count), steps)
		// The slots of a project are found through its jobs and its workflows, both in that statement; no other
		// statement of the trigger reads them.
		var statement string
		for step := range strings.Lines(steps) {
			for sent := range strings.SplitSeq(step, " | ") {
				if strings.Contains(sent, count) {
					statement = sent
				}
			}
		}
		assert.Positive(t, strings.Count(statement, "JOIN run_slots"), statement)
		assert.Equal(t, strings.Count(statement, "run_slots"), strings.Count(steps, "run_slots"), steps)
	})
	t.Run("RUNS-293 a trigger sets its statement and lock timeouts in one statement", func(t *testing.T) {
		assert.Zero(t, strings.Count(steps, "SET LOCAL"), steps)
		assert.Equal(t, 1, strings.Count(steps, "set_config('statement_timeout', '250ms', true), set_config('lock_timeout', '200ms', true)"), steps)
	})
	t.Run("RUNS-294 a trigger transaction without caches is 7 round trips", func(t *testing.T) {
		assert.Equal(t, 7, h.tracer.trips, steps)
	})
}

// TestTriggerConnectionTime reports where one trigger's connection time goes. It asserts
// nothing and runs only when STRAIT_API_LOAD is set.
func TestTriggerConnectionTime(t *testing.T) {
	if os.Getenv("STRAIT_API_LOAD") == "" {
		t.Skip("set STRAIT_API_LOAD=1 to measure")
	}
	h := newConnTimeHarness(t)
	tracer := h.tracer
	for range 50 {
		h.trigger()
	}
	var request, held, inSQL time.Duration
	const runs = 200
	for range runs {
		request += h.trigger()
		held += tracer.held
		inSQL += tracer.inSQL
	}
	for i, step := range tracer.steps {
		t.Logf("step %02d %s", i+1, step)
	}
	for _, sql := range tracer.others {
		t.Logf("a second connection inside the transaction: %.160s", sql)
	}
	t.Logf("CONNTIME per trigger: request=%v held=%v of which sql=%v between_statements=%v round_trips=%d slowest=%q (%v)",
		(request / runs).Round(time.Microsecond), (held / runs).Round(time.Microsecond),
		(inSQL / runs).Round(time.Microsecond), ((held - inSQL) / runs).Round(time.Microsecond),
		tracer.trips, tracer.slowest, tracer.slowTime.Round(time.Microsecond))
}

// BenchmarkTriggerTransaction reports what one trigger costs its connection: the round
// trips of its transaction and how long it holds the connection, from BEGIN to COMMIT.
func BenchmarkTriggerTransaction(b *testing.B) {
	h := newConnTimeHarness(b)
	for range 50 {
		h.trigger()
	}

	var trips int
	var held time.Duration
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		h.trigger()
		trips += h.tracer.trips
		held += h.tracer.held
	}
	b.ReportMetric(float64(trips)/float64(b.N), "round_trips/op")
	b.ReportMetric(float64(held.Microseconds())/float64(b.N), "held_us/op")
}
