//go:build integration

package logdrain_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/logdrain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/wake"
)

const (
	loadDrains       = 20
	loadRunsPerDrain = 200
	loadEventsPerRun = 3
	loadLatency      = 10 * time.Millisecond
	loadWindow       = 90 * time.Second
	// loadInterval is what cmd/strait runs the log drain worker with.
	loadInterval = time.Second
)

// dbTrips counts the statements sent to Postgres.
type dbTrips struct{ n atomic.Int64 }

func (d *dbTrips) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	d.n.Add(1)
	return ctx
}

func (d *dbTrips) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// loadSink is a drain endpoint that remembers when each run first arrived.
type loadSink struct {
	mu       sync.Mutex
	first    map[string]time.Time
	requests int
	repeats  int
}

func (s *loadSink) server(b *testing.B, latency time.Duration) *httptest.Server {
	b.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var events []domain.RunEvent
		_ = json.Unmarshal(body, &events)
		select {
		case <-time.After(latency):
		case <-r.Context().Done():
			return
		}
		s.mu.Lock()
		s.requests++
		inRequest := map[string]bool{}
		for _, event := range events {
			if inRequest[event.RunID] {
				continue
			}
			inRequest[event.RunID] = true
			if _, seen := s.first[event.RunID]; seen {
				s.repeats++
				continue
			}
			s.first[event.RunID] = time.Now()
		}
		s.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	b.Cleanup(srv.Close)
	b.Cleanup(srv.CloseClientConnections)
	return srv
}

func (s *loadSink) arrivals(since time.Time) []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]time.Duration, 0, len(s.first))
	for _, at := range s.first {
		out = append(out, at.Sub(since))
	}
	slices.Sort(out)
	return out
}

// seedLoad creates the drains, their finished runs and their feed. The drain in
// the middle hangs when slow is set.
func seedLoad(b *testing.B, ctx context.Context, q *store.Queries, sink *loadSink, slow bool) int {
	b.Helper()
	require.NoError(b, testDB.CleanTables(ctx))
	fast := sink.server(b, loadLatency)
	hung := (&loadSink{first: map[string]time.Time{}}).server(b, time.Minute)
	system := store.NewSystemScope("log-drain-load")
	fastRuns := 0

	for i := range loadDrains + 1 {
		hangs := i == loadDrains/2
		if hangs && !slow {
			continue
		}
		projectID := testutil.ID("load-" + newID())
		require.NoError(b, q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-" + projectID, Name: "load"}))
		job := testutil.MustCreateJob(b, ctx, q, &testutil.JobOpts{ProjectID: &projectID})
		url := fast.URL
		if hangs {
			url = hung.URL
		}
		require.NoError(b, q.CreateLogDrain(ctx, &domain.LogDrain{
			ID: newID(), ProjectID: projectID, Name: "load", DrainType: "http",
			EndpointURL: url, AuthType: "none", Enabled: true,
		}))
		runIDs := make([]string, loadRunsPerDrain)
		feed := make([]store.OutboxLogDrainRun, loadRunsPerDrain)
		for r := range runIDs {
			runIDs[r] = newID()
			feed[r] = store.OutboxLogDrainRun{ProjectID: projectID, RunID: runIDs[r]}
		}
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, definition_id, project_id, state, finished_at)
			SELECT id, $2, $3, 'completed', now() - interval '1 minute' + (n || ' milliseconds')::interval
			FROM unnest($1::uuid[]) WITH ORDINALITY AS r(id, n)`, runIDs, job.ID, projectID)
		require.NoError(b, err)
		_, err = testDB.Pool.Exec(ctx, `
			INSERT INTO run_events (run_id, type, level, message)
			SELECT id, 'log', 'info', 'line' FROM unnest($1::uuid[]) AS id, generate_series(1, $2)`,
			runIDs, loadEventsPerRun)
		require.NoError(b, err)
		require.NoError(b, q.CreateOutboxLogDrainRuns(ctx, system, feed))
		if !hangs {
			fastRuns += loadRunsPerDrain
		}
	}
	return fastRuns
}

func BenchmarkLogDrain(b *testing.B) {
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(previous) })

	for _, scenario := range []struct {
		name string
		slow bool
	}{{name: "healthy"}, {name: "one_slow", slow: true}} {
		b.Run("EVT-198/"+scenario.name, func(b *testing.B) {
			ctx := context.Background()
			for b.Loop() {
				b.StopTimer()
				sink := &loadSink{first: map[string]time.Time{}}
				fastRuns := seedLoad(b, ctx, store.New(testDB.Pool), sink, scenario.slow)

				trips := &dbTrips{}
				config := testDB.Pool.Config()
				config.ConnConfig.Tracer = trips
				pool, err := pgxpool.NewWithConfig(ctx, config)
				require.NoError(b, err)

				run := func(until func() bool) {
					worker := logdrain.NewWorker(store.New(pool), logdrain.NewTestService(), loadInterval)
					runCtx, cancel := context.WithCancel(ctx)
					var running conc.WaitGroup
					running.Go(func() { worker.Run(runCtx) })
					deadline := time.Now().Add(loadWindow)
					for !until() && time.Now().Before(deadline) {
						time.Sleep(10 * time.Millisecond)
					}
					cancel()
					running.Wait()
				}

				start := time.Now()
				b.StartTimer()
				run(func() bool { return len(sink.arrivals(start)) >= fastRuns })
				b.StopTimer()

				arrived := sink.arrivals(start)
				require.NotEmpty(b, arrived)
				statements := trips.n.Load()
				requests := sink.requests
				last := arrived[len(arrived)-1]
				b.ReportMetric(float64(len(arrived))/float64(fastRuns)*100, "%delivered")
				b.ReportMetric(float64(len(arrived))/last.Seconds(), "runs/s")
				b.ReportMetric(float64(arrived[len(arrived)/2].Milliseconds()), "p50-ms")
				b.ReportMetric(float64(arrived[len(arrived)*99/100].Milliseconds()), "p99-ms")
				b.ReportMetric(float64(requests)/float64(len(arrived)), "requests/run")
				b.ReportMetric(float64(statements)/float64(len(arrived)), "pg-rt/run")

				// A restart: how many delivered runs are sent again.
				restarted := time.Now()
				run(func() bool { return time.Since(restarted) > 3*loadInterval })
				b.ReportMetric(float64(sink.repeats), "resent-after-restart")
				pool.Close()
				b.StartTimer()
			}
		})
	}
}

// trickleShape is how runs reach the feed: runs of them across drains, from
// producers that each commit one every `every`.
type trickleShape struct {
	drains, runs, producers int
	every                   time.Duration
}

var (
	// steadyTrickle is 100 runs a second across 20 drains.
	steadyTrickle = trickleShape{drains: loadDrains, runs: 1000, producers: 1, every: 10 * time.Millisecond}
	// highTrickle is 1,000 runs a second for 5 seconds across 100 drains, from 8
	// producers, as the finished runs of a busy node would come.
	highTrickle = trickleShape{drains: 100, runs: 5000, producers: 8, every: 8 * time.Millisecond}
)

// seedTrickle creates the drains and their finished runs, fed to none of them
// yet.
func seedTrickle(b *testing.B, ctx context.Context, q *store.Queries, url string, shape trickleShape) []store.OutboxLogDrainRun {
	b.Helper()
	require.NoError(b, testDB.CleanTables(ctx))
	jobs := make([]*domain.Job, 0, shape.drains)
	for range shape.drains {
		projectID := testutil.ID("load-" + newID())
		require.NoError(b, q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-" + projectID, Name: "load"}))
		jobs = append(jobs, testutil.MustCreateJob(b, ctx, q, &testutil.JobOpts{ProjectID: &projectID}))
		require.NoError(b, q.CreateLogDrain(ctx, &domain.LogDrain{
			ID: newID(), ProjectID: projectID, Name: "load", DrainType: "http",
			EndpointURL: url, AuthType: "none", Enabled: true,
		}))
	}
	feed := make([]store.OutboxLogDrainRun, shape.runs)
	for i := range feed {
		job := jobs[i%len(jobs)]
		feed[i] = store.OutboxLogDrainRun{ProjectID: job.ProjectID, RunID: newID()}
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, definition_id, project_id, state, finished_at) VALUES ($1, $2, $3, 'completed', now())`,
			feed[i].RunID, job.ID, job.ProjectID)
		require.NoError(b, err)
		_, err = testDB.Pool.Exec(ctx, `
			INSERT INTO run_events (run_id, type, level, message)
			SELECT $1, 'log', 'info', 'line' FROM generate_series(1, $2)`, feed[i].RunID, loadEventsPerRun)
		require.NoError(b, err)
	}
	return feed
}

// BenchmarkLogDrainTrickle feeds 100 runs a second across 20 drains, one commit
// each, and reports the time from the commit to the endpoint.
func BenchmarkLogDrainTrickle(b *testing.B) {
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(previous) })

	b.Run("EVT-195/trickle", func(b *testing.B) { benchTrickle(b, steadyTrickle) })
	b.Run("EVT-195/rate_1000_per_s", func(b *testing.B) { benchTrickle(b, highTrickle) })
}

func benchTrickle(b *testing.B, shape trickleShape) {
	b.Helper()
	ctx := context.Background()
	system := store.NewSystemScope("log-drain-load")
	for b.Loop() {
		b.StopTimer()
		sink := &loadSink{first: map[string]time.Time{}}
		feed := seedTrickle(b, ctx, store.New(testDB.Pool), sink.server(b, loadLatency).URL, shape)
		// The feed is written as the server writes, so its commits wake.
		feeder := store.New(testutil.WakingPool(b, testDB.ConnStr))

		trips := &dbTrips{}
		config := testDB.Pool.Config()
		config.ConnConfig.Tracer = trips
		pool, err := pgxpool.NewWithConfig(ctx, config)
		require.NoError(b, err)
		worker := logdrain.NewWorker(store.New(pool), logdrain.NewTestService(), loadInterval)
		runCtx, cancel := context.WithCancel(ctx)
		var running conc.WaitGroup
		running.Go(func() { worker.Run(runCtx) })
		// As cmd/strait wires it: a notification wakes the worker.
		listener, err := pgx.Connect(ctx, testDB.ConnStr)
		require.NoError(b, err)
		_, err = listener.Exec(ctx, "LISTEN "+wake.LogDrainQueue)
		require.NoError(b, err)
		running.Go(func() {
			for {
				if _, err := listener.WaitForNotification(runCtx); err != nil {
					return
				}
				worker.Wake()
			}
		})

		fedAt := make(map[string]time.Time, len(feed))
		var fedMu sync.Mutex
		var producers conc.WaitGroup
		b.StartTimer()
		for p := range shape.producers {
			producers.Go(func() {
				ticker := time.NewTicker(shape.every)
				defer ticker.Stop()
				for i := p; i < len(feed); i += shape.producers {
					<-ticker.C
					err := feeder.CreateOutboxLogDrainRuns(ctx, system, []store.OutboxLogDrainRun{feed[i]})
					fedMu.Lock()
					fedAt[feed[i].RunID] = time.Now()
					fedMu.Unlock()
					require.NoError(b, err)
				}
			})
		}
		producers.Wait()
		deadline := time.Now().Add(loadWindow)
		for len(sink.arrivals(time.Now())) < len(feed) && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		b.StopTimer()
		cancel()
		running.Wait()
		statements := trips.n.Load()
		pool.Close()
		require.NoError(b, listener.Close(ctx))

		sink.mu.Lock()
		waits := make([]time.Duration, 0, len(sink.first))
		for id, at := range sink.first {
			waits = append(waits, at.Sub(fedAt[id]))
		}
		requests := sink.requests
		sink.mu.Unlock()
		slices.Sort(waits)
		require.Len(b, waits, len(feed))
		b.ReportMetric(float64(waits[len(waits)/2].Milliseconds()), "p50-ms")
		b.ReportMetric(float64(waits[len(waits)*99/100].Milliseconds()), "p99-ms")
		b.ReportMetric(float64(requests)/float64(len(waits)), "requests/run")
		b.ReportMetric(float64(statements)/float64(len(waits)), "pg-rt/run")
		b.StartTimer()
	}
}
