//go:build integration

package scheduler

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"
)

// The scale measurement drives one leader over many due schedules and reports how
// fast it fires them and how late each fire is. It runs only on request:
//
//	STRAIT_CRON_SCALE=10000 STRAIT_CRON_SCALE_SHAPE=same go test -tags integration \
//	  -run TestCronScaleMeasurement ./internal/scheduler/
//
// Shapes: same (every schedule due at one minute boundary), spread (schedules
// take one minute of the hour each, so a boundary has a sixtieth of them due;
// three boundaries are watched) and quota (50 projects, each allowed half its
// schedules queued, all due at one boundary).

type scaleTracer struct {
	mu    sync.Mutex
	stmts map[string]*scaleStmt
	trips atomic.Int64
	txs   atomic.Int64
}

type scaleStmt struct {
	count int64
	total time.Duration
}

type scaleClock struct{ last time.Time }

type scaleStart struct {
	name  string
	start time.Time
	clock *scaleClock
}

type scaleKey struct{}

func scaleName(sql string) string {
	sql = strings.Join(strings.Fields(sql), " ")
	// Statements that open with the same WITH clause differ by their target.
	if i := strings.Index(sql, "INSERT INTO "); i > 0 {
		sql = sql[i:]
	}
	if len(sql) > 70 {
		sql = sql[:70]
	}
	return sql
}

func (s *scaleTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	s.trips.Add(1)
	if conn.PgConn().TxStatus() == 'I' {
		s.txs.Add(1)
	}
	return context.WithValue(ctx, scaleKey{}, scaleStart{name: scaleName(data.SQL), start: time.Now()})
}

func (s *scaleTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {
	st, ok := ctx.Value(scaleKey{}).(scaleStart)
	if !ok {
		return
	}
	s.record(st.name, time.Since(st.start))
}

func (s *scaleTracer) TraceBatchStart(ctx context.Context, conn *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	s.trips.Add(1)
	if conn.PgConn().TxStatus() == 'I' {
		s.txs.Add(1)
	}
	return context.WithValue(ctx, scaleKey{}, scaleStart{name: "(batch)", start: time.Now(), clock: &scaleClock{last: time.Now()}})
}

// TraceBatchQuery charges each statement of a pipeline the time since the
// previous result was read, which is when the server finished it.
func (s *scaleTracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	st, ok := ctx.Value(scaleKey{}).(scaleStart)
	if !ok || st.clock == nil {
		return
	}
	now := time.Now()
	s.record("batch: "+scaleName(data.SQL), now.Sub(st.clock.last))
	st.clock.last = now
}

func (s *scaleTracer) TraceBatchEnd(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchEndData) {
	if st, ok := ctx.Value(scaleKey{}).(scaleStart); ok {
		s.record(st.name, time.Since(st.start))
	}
}

func (s *scaleTracer) record(name string, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stmts == nil {
		s.stmts = map[string]*scaleStmt{}
	}
	st := s.stmts[name]
	if st == nil {
		st = &scaleStmt{}
		s.stmts[name] = st
	}
	st.count++
	st.total += d
}

func (s *scaleTracer) top(t *testing.T, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.stmts))
	for name := range s.stmts {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool { return s.stmts[names[i]].total > s.stmts[names[j]].total })
	for _, name := range names[:min(n, len(names))] {
		st := s.stmts[name]
		t.Logf("  %8.0fms %6d calls  %s", float64(st.total.Microseconds())/1000, st.count, name)
	}
}

// scaleStore records, for every committed fire transaction, how late each
// schedule it took was. A transaction collects the due times its takes return and
// stamps them when it commits.
type scaleStore struct {
	*store.Queries

	// wave, when set, is the one due time that counts: a drain that outlasts a
	// minute meets the next boundary, whose fires are another wave.
	wave    time.Time
	mu      sync.Mutex
	lags    []time.Duration
	taken   int
	batches int
	last    time.Time
}

type scaleTx struct{ dues []time.Time }

type scaleTxKey struct{}

func (s *scaleStore) WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	rec := &scaleTx{}
	err := s.Queries.WithTx(context.WithValue(ctx, scaleTxKey{}, rec), fn)
	if err != nil {
		return err
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, due := range rec.dues {
		s.lags = append(s.lags, now.Sub(due))
	}
	s.taken += len(rec.dues)
	s.batches++
	if now.After(s.last) {
		s.last = now
	}
	return nil
}

func (s *scaleStore) note(ctx context.Context, due store.DueSchedules) {
	if rec, ok := ctx.Value(scaleTxKey{}).(*scaleTx); ok {
		for _, sched := range due.Schedules {
			if s.wave.IsZero() || sched.NextFireAt.Equal(s.wave) {
				rec.dues = append(rec.dues, sched.NextFireAt)
			}
		}
	}
}

func (s *scaleStore) TakeDueSchedules(ctx context.Context, system store.SystemScope, limit int) (store.DueSchedules, error) {
	due, err := s.Queries.TakeDueSchedules(ctx, system, limit)
	s.note(ctx, due)
	return due, err
}

func (s *scaleStore) TakeDueScheduleShard(ctx context.Context, system store.SystemScope, limit, shard, shards int) (store.DueSchedules, error) {
	due, err := s.Queries.TakeDueScheduleShard(ctx, system, limit, shard, shards)
	s.note(ctx, due)
	return due, err
}

func (s *scaleStore) progress() (taken int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.taken
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func TestCronScaleMeasurement(t *testing.T) {
	raw := os.Getenv("STRAIT_CRON_SCALE")
	if raw == "" {
		t.Skip("set STRAIT_CRON_SCALE=<schedules> to measure fire throughput and lag")
	}
	schedules, err := strconv.Atoi(raw)
	require.NoError(t, err)
	shape := os.Getenv("STRAIT_CRON_SCALE_SHAPE")
	if shape == "" {
		shape = "same"
	}
	projectCount := 10
	if shape == "quota" {
		projectCount = 50
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Minute)
	defer cancel()
	tdb := cleanSchedulerIntegrationDB(t, ctx)

	tracer := &scaleTracer{}
	cfg, err := pgxpool.ParseConfig(tdb.ConnStr)
	require.NoError(t, err)
	cfg.MaxConns = 25
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	seedCronScale(t, ctx, pool, schedules, projectCount, shape)
	_, err = pool.Exec(ctx, `ANALYZE schedules, jobs, runs, idempotency_keys`)
	require.NoError(t, err)

	previousLog := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { slog.SetDefault(previousLog) })

	// Every schedule waits for the boundary: schedules due at it fire then, with
	// the cron time of the boundary as the time they are late against.
	boundary := time.Now().Add(10 * time.Second).Truncate(time.Minute).Add(time.Minute)
	_, err = tdb.Pool.Exec(ctx, `
		UPDATE schedules s
		SET next_fire_at = $1::timestamptz + (CASE WHEN j.cron LIKE '* %' THEN 0
		    ELSE ((split_part(j.cron, ' ', 1)::int - $2::int) % 60 + 60) % 60 END) * INTERVAL '1 minute',
		    pending_since = NULL, attempts = 0
		FROM jobs j WHERE j.id = s.target_id`, boundary, boundary.Minute())
	require.NoError(t, err)

	st := &scaleStore{Queries: store.NewWithContextRouting(pool)}
	if shape != "spread" {
		st.wave = boundary
	}
	pq := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{})
	require.NoError(t, pq.PrepareRouteForJob(ctx, &domain.Job{}))
	cs := NewCronScheduler(st, pq, nil).WithAdvisoryLocker(st.Queries)
	if w := os.Getenv("STRAIT_CRON_SCALE_WORKERS"); w != "" {
		n, convErr := strconv.Atoi(w)
		require.NoError(t, convErr)
		cs.WithFireWorkers(n)
	}
	if b := os.Getenv("STRAIT_CRON_SCALE_BATCH"); b != "" {
		n, convErr := strconv.Atoi(b)
		require.NoError(t, convErr)
		cs.batchSize = n
	}

	runCtx, stop := context.WithCancel(ctx)
	var running conc.WaitGroup
	running.Go(func() { cs.Run(runCtx) })
	time.Sleep(time.Until(boundary.Add(-2 * time.Second)))

	st.mu.Lock()
	st.lags, st.taken, st.batches = nil, 0, 0
	st.mu.Unlock()
	tracer.mu.Lock()
	tracer.stmts = nil
	tracer.mu.Unlock()
	tracer.trips.Store(0)
	tracer.txs.Store(0)
	cpuBefore, wallBefore := cpuTime(), time.Now()
	probe := startAdmissionProbe(ctx, pool, projectIDs(t, ctx, tdb.Pool))

	deadline := time.Now().Add(30 * time.Minute)
	if shape == "spread" {
		// Three boundaries, each with its minute's share of the schedules.
		time.Sleep(time.Until(boundary.Add(2*time.Minute + 8*time.Second)))
	} else {
		for st.progress() < schedules && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		// The leader notices the end through its next call.
		time.Sleep(1500 * time.Millisecond)
	}
	cpu, wall := cpuTime()-cpuBefore, time.Since(wallBefore)
	waits := probe.stop()
	stop()
	running.Wait()

	st.mu.Lock()
	lags := slices.Clone(st.lags)
	last := st.last
	batches := st.batches
	fired := st.taken
	st.mu.Unlock()
	require.NotEmpty(t, lags)
	slices.Sort(lags)

	var runs, claimed int
	require.NoError(t, tdb.Pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM runs), (SELECT count(*) FROM idempotency_keys)`).Scan(&runs, &claimed))
	var dup int
	require.NoError(t, tdb.Pool.QueryRow(ctx, `SELECT count(*) - count(DISTINCT idempotency_key) FROM runs`).Scan(&dup))
	require.Zero(t, dup, "a schedule fired twice")
	require.GreaterOrEqual(t, claimed, fired, "every fire is decided once")
	switch shape {
	case "quota":
		var over int
		require.NoError(t, tdb.Pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT project_id FROM runs GROUP BY project_id HAVING count(*) > $1) o`,
			schedules/projectCount/2).Scan(&over))
		require.Zero(t, over, "a project went over its queued run quota")
		require.Equal(t, schedules/2, runs)
	default:
		require.GreaterOrEqual(t, runs, fired)
	}

	drain := last.Sub(boundary)
	p50, p99 := lags[len(lags)/2], lags[len(lags)*99/100]
	perSecond := float64(fired) / max(drain.Seconds(), 0.001)
	t.Logf("shape=%s schedules=%d fired=%d projects=%d batches=%d runs=%d", shape, schedules, fired, projectCount, batches, runs)
	t.Logf("fires_per_sec=%.0f lag p50=%s p99=%s max=%s", perSecond, p50, p99, lags[len(lags)-1])
	t.Logf("leader_cpu=%s over wall=%s round_trips_per_fire=%.3f transactions=%d",
		cpu, wall.Round(time.Millisecond), float64(tracer.trips.Load())/float64(fired), tracer.txs.Load())
	t.Logf("workers=%d batch=%d", cs.workers(), cs.batchLimit())
	if len(waits) > 0 {
		slices.Sort(waits)
		t.Logf("api_admission_lock_wait probes=%d p50=%s p99=%s max=%s", len(waits),
			waits[len(waits)/2], waits[len(waits)*99/100], waits[len(waits)-1])
	}
	tracer.top(t, 12)
	_, err = fmt.Fprintf(os.Stdout,
		"BenchmarkCronScale/%s-%d 1 %.0f fires/s %d p50-ns %d p99-ns %.0f cpu-us/fire %.4f roundtrips/fire\n",
		shape, schedules, perSecond, p50.Nanoseconds(), p99.Nanoseconds(),
		float64(cpu.Microseconds())/float64(fired), float64(tracer.trips.Load())/float64(fired))
	require.NoError(t, err)
}

// seedCronScale creates schedules jobs over the projects, each firing every
// minute. With quota, each project may hold half its schedules' runs queued.
func seedCronScale(t *testing.T, ctx context.Context, pool *pgxpool.Pool, schedules, projectCount int, shape string) {
	t.Helper()
	st := store.New(pool)
	projects := make([]string, projectCount)
	for i := range projects {
		project := &domain.Project{ID: uuid.Must(uuid.NewV7()).String(), OrgID: uuid.Must(uuid.NewV7()).String(), Name: "scale"}
		require.NoError(t, st.CreateProject(ctx, project))
		projects[i] = project.ID
		if shape == "quota" {
			_, err := pool.Exec(ctx, `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, $2)`,
				project.ID, schedules/projectCount/2)
			require.NoError(t, err)
		}
	}
	var group conc.WaitGroup
	next := atomic.Int64{}
	errs := make(chan error, 16)
	for range 16 {
		group.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= schedules {
					return
				}
				if err := st.CreateJob(ctx, &domain.Job{
					ID:          uuid.Must(uuid.NewV7()).String(),
					ProjectID:   projects[i%projectCount],
					Name:        "scale job",
					Slug:        "scale-job-" + strconv.Itoa(i),
					Cron:        scaleCron(shape, i),
					EndpointURL: "https://example.com/scale",
					MaxAttempts: 3,
					TimeoutSecs: 60,
					Enabled:     true,
				}); err != nil {
					select {
					case errs <- err:
					default:
					}
					return
				}
			}
		})
	}
	group.Wait()
	select {
	case err := <-errs:
		require.NoError(t, err)
	default:
	}
}

// scaleCron is the expression of schedule i: every minute, except in the spread
// shape, where schedules take one minute of the hour each.
func scaleCron(shape string, i int) string {
	if shape == "spread" {
		return strconv.Itoa(i%60) + " * * * *"
	}
	return "* * * * *"
}

func projectIDs(t *testing.T, ctx context.Context, pool *pgxpool.Pool) []string {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT id FROM projects`)
	require.NoError(t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return ids
}

// admissionProbe stands for API triggers: it keeps taking and releasing the
// admission lock of a project, and records how long the lock took to get.
type admissionProbe struct {
	cancel context.CancelFunc
	done   chan struct{}
	waits  []time.Duration
}

func startAdmissionProbe(ctx context.Context, pool *pgxpool.Pool, projects []string) *admissionProbe {
	ctx, cancel := context.WithCancel(ctx)
	p := &admissionProbe{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(p.done)
		for i := 0; ctx.Err() == nil; i++ {
			project := projects[i%len(projects)]
			start := time.Now()
			tx, err := pool.Begin(ctx)
			if err != nil {
				return
			}
			err = store.LockAdmission(ctx, tx, store.AdmissionLocks{ProjectID: project})
			// A refused lock is the longest wait there is, so it counts too.
			_ = err
			p.waits = append(p.waits, time.Since(start))
			_ = tx.Rollback(context.WithoutCancel(ctx))
			time.Sleep(25 * time.Millisecond)
		}
	}()
	return p
}

func (p *admissionProbe) stop() []time.Duration {
	p.cancel()
	<-p.done
	return p.waits
}
