//go:build integration

package events_test

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/netfault"
)

// realWarehouse is a ClickHouse server behind a proxy that a test can break.
type realWarehouse struct {
	proxy    *netfault.Proxy
	exporter *clickhouse.Exporter
	// reads goes around the proxy.
	reads *clickhouse.Client
	// analytics answers the reads of the API, through the proxy.
	analytics *clickhouse.AnalyticsStore
}

func startWarehouse(t *testing.T) realWarehouse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.Background())) })
	connect := func(address string) *clickhouse.Client {
		client, err := clickhouse.New(clickhouse.Config{URL: address, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, client.Close()) })
		return client
	}
	direct, err := url.Parse(server.URL)
	require.NoError(t, err)
	proxy, err := netfault.New(direct.Host)
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	proxied := *direct
	proxied.Host = proxy.Addr()

	w := realWarehouse{proxy: proxy, reads: connect(server.URL)}
	require.NoError(t, clickhouse.CreateSchema(ctx, w.reads))
	behind := connect(proxied.String())
	w.analytics = clickhouse.NewAnalyticsStore(behind, nil)
	w.exporter = clickhouse.NewExporter(behind, clickhouse.ExporterConfig{Enabled: true}, slog.New(slog.DiscardHandler))
	return w
}

func (w realWarehouse) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	row, err := w.reads.QueryRow(context.Background(), query, args...)
	require.NoError(t, err)
	var n uint64
	require.NoError(t, row.Scan(&n))
	return int(n)
}

// fixture empties both databases: every fixture has the same project.
func (w realWarehouse) fixture(t *testing.T) outboxFixture {
	t.Helper()
	f := newOutboxFixture(t)
	for _, table := range []string{"run_analytics", "run_events", "run_stats_daily", "cost_daily"} {
		require.NoError(t, w.reads.Exec(f.ctx, "TRUNCATE TABLE "+table))
	}
	return f
}

// assertHasOnce checks that ClickHouse has the runs and their timelines, each row
// once, and that the daily tables count each run once.
func (w realWarehouse) assertHasOnce(t *testing.T, f outboxFixture, runIDs ...string) {
	t.Helper()
	assert.Equal(t, len(runIDs), w.count(t, `SELECT count() FROM run_analytics WHERE project_id = ?`, f.project))
	assert.Equal(t, len(runIDs), w.count(t, `SELECT uniqExact(run_id) FROM run_analytics WHERE project_id = ?`, f.project))
	assert.Equal(t, len(runIDs), w.count(t, `SELECT sum(total) FROM run_stats_daily WHERE project_id = ?`, f.project))
	assert.Equal(t, len(runIDs), w.count(t, `SELECT sum(run_count) FROM cost_daily WHERE project_id = ?`, f.project))
	timeline := len(f.timelineIDs(t, runIDs...))
	assert.Equal(t, timeline, w.count(t, `SELECT count() FROM run_events WHERE project_id = ?`, f.project))
	assert.Equal(t, timeline, w.count(t, `SELECT uniqExact(event_id) FROM run_events WHERE project_id = ?`, f.project))
	assert.Zero(t, f.unexported(t))
	assert.Zero(t, f.count(t, `SELECT count(*) FROM event_export_batch`), "no batch is left open")
	assert.Zero(t, f.count(t, `SELECT count(*) FROM event_export_dead`))
}

// heldStore holds every insert until it is released, as a slow store does, and
// notes the batches.
type heldStore struct {
	events.Analytics

	arrived  atomic.Int64
	released chan struct{}
	onInsert func(batch clickhouse.Batch)
}

func (s *heldStore) Insert(ctx context.Context, batch clickhouse.Batch, records []any) error {
	s.arrived.Add(1)
	if s.onInsert != nil {
		s.onInsert(batch)
	}
	select {
	case <-s.released:
		return s.Analytics.Insert(ctx, batch, records)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// deafStore loses the answer of one insert that is in, counted from one.
type deafStore struct {
	events.Analytics

	lose, inserts int
}

func (s *deafStore) Insert(ctx context.Context, batch clickhouse.Batch, records []any) error {
	s.inserts++
	if err := s.Analytics.Insert(ctx, batch, records); err != nil {
		return err
	}
	if s.inserts == s.lose {
		return errors.New("connection reset by peer")
	}
	return nil
}

func TestExportToClickHouse(t *testing.T) {
	w := startWarehouse(t)
	logLine := domain.RunEvent{Type: domain.EventLog, Level: "info", Message: "a"}

	t.Run("EVT-216 EVT-231 a batch goes out under its token and is marked after it is in", func(t *testing.T) {
		f := w.fixture(t)
		scope, err := store.NewProjectScope(f.project)
		require.NoError(t, err)
		staging := &domain.Environment{Name: "staging", Slug: "staging"}
		require.NoError(t, f.queries.CreateEnvironment(f.ctx, scope, staging))
		job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &f.project})
		job.EnvironmentID = staging.ID
		require.NoError(t, f.queries.CreateJob(f.ctx, job))
		runs := []string{f.completedRun(t, job, logLine, logLine).ID, f.completedRun(t, job).ID}

		held := &heldStore{Analytics: w.exporter, released: make(chan struct{})}
		close(held.released)
		held.onInsert = func(batch clickhouse.Batch) {
			assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_export_batch WHERE batch_id = $1`, batch.Token),
				"the batch is written down before it is sent")
			assert.Positive(t, f.count(t, `SELECT count(*) FROM event_outbox
				WHERE exported_at IS NULL AND id = ANY(SELECT unnest(event_ids) FROM event_export_batch)`), "and not marked yet")
		}
		relay, _ := f.relay(t, func(c *events.Config) { c.Analytics, c.TimelinePageSize = held, 2 })
		require.NoError(t, relay.Drain(f.ctx))
		require.NoError(t, relay.ExportPending(f.ctx))

		assert.Greater(t, held.arrived.Load(), int64(2), "the timelines take more than one page")
		w.assertHasOnce(t, f, runs...)
		for _, table := range []string{"run_analytics", "run_events"} {
			assert.Zero(t, w.count(t, `SELECT count() FROM `+table+` WHERE project_id = ? AND environment_id != ?`, f.project, staging.ID), table)
		}
	})

	t.Run("EVT-046 DUR-069 INS-090 a successor sends a batch again that was in, and nothing lands twice", func(t *testing.T) {
		// The run rows, and then the first and the second page of the timeline.
		for lose := 1; lose <= 3; lose++ {
			f := w.fixture(t)
			run := f.completedRun(t, f.job, logLine, logLine)
			relay, _ := f.relay(t, func(c *events.Config) {
				c.Analytics, c.TimelinePageSize = &deafStore{Analytics: w.exporter, lose: lose}, 2
			})
			require.NoError(t, relay.Drain(f.ctx))
			require.ErrorContains(t, relay.ExportPending(f.ctx), "connection reset")
			assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_export_batch WHERE batch_id IS NOT NULL`))

			successor, _ := f.relay(t, func(c *events.Config) { c.Analytics, c.TimelinePageSize = w.exporter, 2 })
			require.NoError(t, successor.ExportPending(f.ctx))
			w.assertHasOnce(t, f, run.ID)
		}
	})

	// database/sql sends a statement again by itself when its connection breaks,
	// and the relay never learns of it.
	t.Run("EVT-045 INS-090 an insert the driver sends again lands once", func(t *testing.T) {
		for _, table := range []string{"run_analytics", "run_events"} {
			f := w.fixture(t)
			run := f.completedRun(t, f.job, logLine)
			relay, _ := f.relay(t, func(c *events.Config) { c.Analytics = w.exporter })
			require.NoError(t, relay.Drain(f.ctx))
			lost := w.proxy.CutAnswer("INSERT INTO " + table)
			if err := relay.ExportPending(f.ctx); err != nil {
				require.NoError(t, relay.ExportPending(f.ctx))
			}
			select {
			case <-lost:
			default:
				require.Fail(t, "no answer was lost", table)
			}
			w.assertHasOnce(t, f, run.ID)
		}
	})

	t.Run("INS-091 a finished run is in the analytics within 60 seconds at p99, with the shipped intervals", func(t *testing.T) {
		f := w.fixture(t)
		relay, _ := f.relay(t, func(c *events.Config) { c.Analytics = w.exporter })
		f.run(t, relay)

		const runs = 100
		finished := make([]time.Time, 0, runs)
		lags := make([]time.Duration, 0, runs)
		// see notes the runs the answer has that it did not have before. Runs are exported in the order they ended.
		see := func() {
			summary, err := w.analytics.GetRunSummary(f.ctx, f.project, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
			require.NoError(t, err)
			for now := time.Now(); len(lags) < min(summary.Total, len(finished)); {
				lags = append(lags, now.Sub(finished[len(lags)]))
			}
		}
		for range runs {
			f.completedRun(t, f.job, logLine)
			finished = append(finished, time.Now())
			see()
			time.Sleep(50 * time.Millisecond)
		}
		require.Eventually(t, func() bool { see(); return len(lags) == runs }, 60*time.Second, 50*time.Millisecond)

		slices.Sort(lags)
		p50, p99 := lags[runs/2], lags[runs*99/100-1]
		t.Logf("export lag of %d runs: p50 %s, p99 %s, longest %s", runs, p50, p99, lags[runs-1])
		assert.Less(t, p99, 60*time.Second)
	})

	t.Run("INS-089 the daily answers count each run once when its batch is sent again", func(t *testing.T) {
		f := w.fixture(t)
		run := f.completedRun(t, f.job)
		// The batch is in, and the relay never hears it.
		deaf, _ := f.relay(t, func(c *events.Config) { c.Analytics = &deafStore{Analytics: w.exporter, lose: 1} })
		require.NoError(t, deaf.Drain(f.ctx))
		require.ErrorContains(t, deaf.ExportPending(f.ctx), "connection reset")
		again, _ := f.relay(t, func(c *events.Config) { c.Analytics = w.exporter })
		require.NoError(t, again.ExportPending(f.ctx))
		w.assertHasOnce(t, f, run.ID)

		today := time.Now().UTC().Truncate(24 * time.Hour)
		timeline, err := w.analytics.GetRunTimeline(f.ctx, f.project, today.AddDate(0, 0, -7), today.AddDate(0, 0, 1), "day")
		require.NoError(t, err)
		require.Len(t, timeline, 1)
		assert.Equal(t, 1, timeline[0].Total)
		assert.Equal(t, 1, timeline[0].Completed)
	})

	t.Run("INS-092 reads say ClickHouse is down, and count the backlog once it is up", func(t *testing.T) {
		f := w.fixture(t)
		total := func() (int, error) {
			summary, err := w.analytics.GetRunSummary(f.ctx, f.project, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
			if err != nil {
				return 0, err
			}
			return summary.Total, nil
		}
		relay, _ := f.relay(t, func(c *events.Config) { c.Analytics, c.ExportInterval = w.exporter, 20*time.Millisecond })
		f.run(t, relay)
		runs := []string{f.completedRun(t, f.job, logLine).ID}
		require.Eventually(t, func() bool { n, err := total(); return err == nil && n == 1 }, 20*time.Second, 20*time.Millisecond)

		w.proxy.Refuse()
		t.Cleanup(w.proxy.Heal)
		for range 5 {
			runs = append(runs, f.completedRun(t, f.job, logLine).ID)
		}
		f.waitPublished(t, 20*time.Second)
		_, err := total()
		require.ErrorIs(t, err, clickhouse.ErrUnavailable)

		w.proxy.Heal()
		require.Eventually(t, func() bool { n, err := total(); return err == nil && n == len(runs) }, 60*time.Second, 50*time.Millisecond)
		require.Eventually(t, func() bool { return f.unexported(t) == 0 }, 60*time.Second, 50*time.Millisecond)
		w.assertHasOnce(t, f, runs...)
	})

	t.Run("EVT-224 rows wait out an outage and are all exported after it", func(t *testing.T) {
		f := w.fixture(t)
		runs := []string{f.completedRun(t, f.job, logLine).ID}
		w.proxy.Refuse()
		t.Cleanup(w.proxy.Heal)
		relay, _ := f.relay(t, func(c *events.Config) { c.Analytics, c.ExportInterval = w.exporter, 20*time.Millisecond })
		f.run(t, relay)
		require.Eventually(t, func() bool { return f.count(t, `SELECT count(*) FROM event_export_batch`) == 1 }, 20*time.Second, 20*time.Millisecond)

		for range 3 {
			runs = append(runs, f.completedRun(t, f.job, logLine).ID)
		}
		f.waitPublished(t, 20*time.Second)
		assert.GreaterOrEqual(t, f.unexported(t), len(runs), "an outage marks nothing")
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_export_dead`), "and sets nothing aside")

		w.proxy.Heal()
		require.Eventually(t, func() bool { return f.unexported(t) == 0 }, 60*time.Second, 50*time.Millisecond)
		w.assertHasOnce(t, f, runs...)
	})

	t.Run("EVT-225 a slow store holds back the export and nothing else", func(t *testing.T) {
		f := w.fixture(t)
		f.subscribe(t, "slow", true, domain.WebhookEventRunCompleted)
		held := &heldStore{Analytics: w.exporter, released: make(chan struct{})}
		relay, sinks := f.relay(t, func(c *events.Config) { c.Analytics, c.ExportInterval = held, 20*time.Millisecond })
		f.run(t, relay)
		first := f.completedRun(t, f.job, logLine)
		require.Eventually(t, func() bool { return held.arrived.Load() > 0 }, 20*time.Second, 20*time.Millisecond)

		second := f.completedRun(t, f.job, logLine)
		f.waitPublished(t, 10*time.Second)
		assert.NotEmpty(t, sinks.statuses(t, second.ID), "the run's stream is live")
		assert.Equal(t, 2, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE project_id = $1`, f.project))
		assert.GreaterOrEqual(t, f.unexported(t), 2)
		assert.Equal(t, int64(1), held.arrived.Load(), "one insert at a time")

		close(held.released)
		require.Eventually(t, func() bool { return f.unexported(t) == 0 }, 30*time.Second, 50*time.Millisecond)
		w.assertHasOnce(t, f, first.ID, second.ID)
	})

	t.Run("DUR-069 a batch whose project was deleted ends", func(t *testing.T) {
		f := w.fixture(t)
		gone := uuid.Must(uuid.NewV7()).String()
		f.exec(t, `INSERT INTO event_export_batch (batch_id, kind, event_ids, row_ids) VALUES (uuidv7(), 'timeline', ARRAY[$1::uuid], ARRAY[$1::uuid])`, gone)
		run := f.completedRun(t, f.job)
		relay, _ := f.relay(t, func(c *events.Config) { c.Analytics = w.exporter })
		require.NoError(t, relay.Drain(f.ctx))
		require.NoError(t, relay.ExportPending(f.ctx))
		require.NoError(t, relay.ExportPending(f.ctx))
		w.assertHasOnce(t, f, run.ID)
	})
}
