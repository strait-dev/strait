//go:build integration

package events_test

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"
)

// BenchmarkRelayDrain drains a backlog of three events for each run, created,
// claimed and completed, of 20 jobs in 10 projects. "plain" projects have no
// target to deliver to, and "webhooks" ones a subscription to run.completed.
// RELAY_DRAIN_EVENTS sets the size of the backlog, 100,000 by default,
// RELAY_DRAIN_BATCH the batch size, and RELAY_DRAIN_STATEMENTS=1 logs the time
// of each statement. RELAY_DRAIN_RTT_US adds a network round trip. Run it with -benchtime=1x.
func BenchmarkRelayDrain(b *testing.B) {
	for _, hooks := range []bool{false, true} {
		name := "plain"
		if hooks {
			name = "webhooks"
		}
		b.Run(name, func(b *testing.B) { benchRelayDrain(b, hooks) })
	}
}

func benchRelayDrain(b *testing.B, hooks bool) {
	b.Helper()
	ctx := context.Background()
	backlog := envInt(b, "RELAY_DRAIN_EVENTS", 100_000)
	require.NoError(b, eventsDB.CleanTables(ctx))
	setup := benchQueries(b, store.New(eventsDB.Pool))
	projects := make([]string, 10)
	jobs := make([][2]string, len(projects))
	for i := range projects {
		projects[i] = testutil.ID("relay-drain-project-" + strconv.Itoa(i))
		require.NoError(b, setup.CreateProject(ctx, &domain.Project{
			ID: projects[i], OrgID: testutil.ID("relay-drain-org"), Name: "bench " + strconv.Itoa(i),
		}))
		for j := range jobs[i] {
			jobs[i][j] = testutil.MustCreateJob(b, ctx, setup, &testutil.JobOpts{ProjectID: &projects[i]}).ID
		}
		if hooks {
			require.NoError(b, setup.CreateWebhookSubscription(ctx, &domain.WebhookSubscription{
				ProjectID: projects[i], WebhookURL: "https://example.com/hook",
				EventTypes: []string{"run.completed"}, Secret: "whsec_test", Active: true,
			}))
		}
	}

	counter := &testutil.RoundTrips{LockStatement: "FOR UPDATE OF h"}
	timer := &statementTimer{RoundTrips: counter, spent: map[string]time.Duration{}, calls: map[string]int{}}
	pool := drainPool(b, ctx, timer)
	b.Cleanup(pool.Close)
	batch := envInt(b, "RELAY_DRAIN_BATCH", 0)
	relay, err := events.NewRelay(events.Config{
		Store:     events.NewStore(benchQueries(b, store.New(pool))),
		Dial:      func(context.Context) (events.Listener, error) { return nil, errors.New("not used by Drain") },
		BatchSize: batch,
		Logger:    slog.New(slog.DiscardHandler),
	})
	require.NoError(b, err)

	seed := func(n int) {
		now := time.Now().UTC()
		for start := 0; start < n; start += 3000 {
			rows := make([]events.Event, 0, 3000)
			for i := start; i < min(start+3000, n); i += 3 {
				project, run := projects[i%len(projects)], testutil.ID("relay-drain-run-"+strconv.Itoa(i)+now.String())
				for _, change := range [][2]string{
					{"run.created", "queued"}, {"run.state_changed", "running"}, {"run.state_changed", "completed"},
				} {
					rows = append(rows, events.Event{
						ProjectID: project, Topic: change[0], AggregateType: "run", AggregateID: run,
						Payload: map[string]any{
							"run_id": run, "job_id": jobs[i%len(projects)][i%2], "kind": "job", "project_id": project,
							"state": change[1], "attempt": 1, "created_at": now, "started_at": now,
							"finished_at": now.Add(time.Duration(i%2000) * time.Millisecond),
						},
					})
				}
			}
			require.NoError(b, pgx.BeginFunc(ctx, eventsDB.Pool, func(tx pgx.Tx) error { return events.Publish(ctx, tx, rows...) }))
		}
	}
	// The first pass creates the head and the signing key of each chain.
	seed(300)
	require.NoError(b, relay.Drain(ctx))

	var drained int
	var took time.Duration
	timer.reset()
	counter.Reset()
	for b.Loop() {
		b.StopTimer()
		seed(backlog)
		_, err := eventsDB.Pool.Exec(ctx, `ANALYZE event_outbox`)
		require.NoError(b, err)
		b.StartTimer()
		started := time.Now()
		require.NoError(b, relay.Drain(ctx))
		took += time.Since(started)
		drained += backlog
	}
	var left int
	require.NoError(b, eventsDB.Pool.QueryRow(ctx, `SELECT count(*) FROM event_outbox WHERE published_at IS NULL`).Scan(&left))
	require.Zero(b, left)
	// A pass is one transaction while no sink is owed anything.
	passes := counter.Commits()
	b.ReportMetric(float64(drained)/took.Seconds(), "events/s")
	b.ReportMetric(float64(counter.Count())/float64(passes), "rt/pass")
	b.ReportMetric(float64(counter.Statements())/float64(passes), "stmt/pass")
	b.ReportMetric(float64(passes), "passes")
	_, held := counter.Locked()
	b.ReportMetric(float64(held.Microseconds())/1000/float64(passes), "lock-ms/pass")
	if os.Getenv("RELAY_DRAIN_STATEMENTS") != "" {
		timer.log(b, took)
	}
}

// drainPool is a pool whose every write to the server first waits RELAY_DRAIN_RTT_US
// microseconds, the round trip to a database that is not on this machine.
func drainPool(b *testing.B, ctx context.Context, tracer pgx.QueryTracer) *pgxpool.Pool { //nolint:revive // b first, as in testutil
	b.Helper()
	cfg, err := pgxpool.ParseConfig(eventsDB.ConnStr)
	require.NoError(b, err)
	cfg.MaxConns = 4
	cfg.ConnConfig.Tracer = tracer
	if delay := time.Duration(envInt(b, "RELAY_DRAIN_RTT_US", 0)) * time.Microsecond; delay > 0 {
		dial := cfg.ConnConfig.DialFunc
		cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dial(ctx, network, addr)
			return delayedConn{Conn: conn, delay: delay}, err
		}
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(b, err)
	return pool
}

type delayedConn struct {
	net.Conn

	delay time.Duration
}

func (c delayedConn) Write(p []byte) (int, error) {
	time.Sleep(c.delay)
	return c.Conn.Write(p)
}

func envInt(tb testing.TB, name string, fallback int) int {
	tb.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	require.NoError(tb, err)
	return n
}

// statementTimer adds up the time from sending a statement to its end.
type statementTimer struct {
	*testutil.RoundTrips

	mu    sync.Mutex
	spent map[string]time.Duration
	calls map[string]int
}

type statementStart struct {
	sql string
	at  time.Time
}

type statementStartKey struct{}

func (t *statementTimer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return context.WithValue(t.RoundTrips.TraceQueryStart(ctx, conn, data), statementStartKey{}, statementStart{data.SQL, time.Now()})
}

func (t *statementTimer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	t.RoundTrips.TraceQueryEnd(ctx, conn, data)
	t.add(ctx)
}

func (t *statementTimer) TraceBatchStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	statements := make([]string, 0, len(data.Batch.QueuedQueries))
	for _, query := range data.Batch.QueuedQueries {
		statements = append(statements, brief(query.SQL))
	}
	return context.WithValue(t.RoundTrips.TraceBatchStart(ctx, conn, data), statementStartKey{},
		statementStart{"batch: " + strings.Join(statements, " | "), time.Now()})
}

func (t *statementTimer) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchEndData) {
	t.RoundTrips.TraceBatchEnd(ctx, conn, data)
	t.add(ctx)
}

func (t *statementTimer) add(ctx context.Context) {
	start, ok := ctx.Value(statementStartKey{}).(statementStart)
	if !ok {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.spent[brief(start.sql)] += time.Since(start.at)
	t.calls[brief(start.sql)]++
}

func (t *statementTimer) reset() {
	t.mu.Lock()
	defer t.mu.Unlock()
	clear(t.spent)
	clear(t.calls)
}

func (t *statementTimer) log(b *testing.B, took time.Duration) {
	b.Helper()
	t.mu.Lock()
	defer t.mu.Unlock()
	names := slices.SortedFunc(maps.Keys(t.spent), func(x, y string) int { return int(t.spent[y] - t.spent[x]) })
	var total time.Duration
	for _, name := range names {
		total += t.spent[name]
		b.Logf("%8.1fms %6d %s", float64(t.spent[name].Microseconds())/1000, t.calls[name], name)
	}
	b.Logf("statements %s of %s", total, took)
}

// brief is a statement in one line, cut to where it can be told apart.
func brief(sql string) string {
	line := strings.Join(strings.Fields(sql), " ")
	return line[:min(len(line), 150)]
}
