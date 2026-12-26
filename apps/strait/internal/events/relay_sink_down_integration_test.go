//go:build integration

package events_test

import (
	"context"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/store"
	"strait/internal/testutil"
)

func (f outboxFixture) addLogDrain(t *testing.T) {
	t.Helper()
	f.exec(t, `INSERT INTO log_drains (project_id, name, endpoint_url) VALUES ($1, 'drain', 'https://example.com/logs')`, f.project)
}

// limitedStore is the store of the relay with the lock timeout the server's pool has, shorter.
func (f outboxFixture) limitedStore(t *testing.T, tracer pgx.QueryTracer) events.Store {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(eventsDB.ConnStr)
	require.NoError(t, err)
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "300"
	cfg.ConnConfig.Tracer = tracer
	pool, err := pgxpool.NewWithConfig(f.ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	queries := store.New(pool)
	key, err := store.DeriveAuditSigningKey("outbox-test-secret")
	require.NoError(t, err)
	queries.SetAuditSigningKey(key)
	return events.NewStore(queries)
}

// A locked table is the outage a migration or a stuck session causes: every write waits. The test holds the lock and
// moves the relay's clock, so nothing waits an hour.
func TestEVT239_ALockedSinkHoldsBackNoOther(t *testing.T) {
	tables := map[string]string{
		"webhooks":      "webhook_deliveries",
		"notifications": "notification_deliveries",
		"log drains":    "log_drain_feed",
		"job stats":     "run_stats",
	}
	for name, locked := range tables {
		t.Run(name, func(t *testing.T) {
			f := newOutboxFixture(t)
			f.addDeliveryTargets(t, f.project)
			f.addLogDrain(t)
			clock := time.Now()
			relay, live := f.relay(t, func(c *events.Config) {
				c.Store = f.limitedStore(t, nil)
				c.Now = func() time.Time { return clock }
			})
			for range 3 {
				f.finishedRun(t, f.job)
			}
			lock, err := eventsDB.Pool.Begin(f.ctx)
			require.NoError(t, err)
			defer func() { _ = lock.Rollback(context.Background()) }()
			_, err = lock.Exec(f.ctx, `LOCK TABLE `+locked+` IN ACCESS EXCLUSIVE MODE`)
			require.NoError(t, err)

			started := time.Now()
			require.NoError(t, relay.Drain(f.ctx))
			assert.Less(t, time.Since(started), 5*time.Second)

			assert.Zero(t, f.pending(t))
			assert.Len(t, live.envelopes(t), 6, "two live updates for each run, sent once")
			for _, table := range tables {
				if table != locked && table != "run_stats" {
					assert.Equal(t, 3, f.count(t, `SELECT count(*) FROM `+table), table)
				}
			}
			assert.Equal(t, 6, f.count(t, `SELECT count(*) FROM record_entries WHERE actor_id = 'system:events'`))
			assert.Equal(t, 3, f.count(t, `SELECT count(*) FROM event_sink_owed WHERE attempts = 0 AND failed_at IS NULL`))

			// An hour later the table is still locked, and nothing is given up on.
			clock = clock.Add(time.Hour)
			// The event is published by itself: the end of a job run names webhook_deliveries in its own statement, for
			// the webhook of its job, so it waits for a table that is locked whole.
			late := uuid.Must(uuid.NewV7()).String()
			f.publish(t, events.Event{
				ProjectID: f.project, Topic: "run.state_changed", AggregateType: "run", AggregateID: late,
				Payload: map[string]any{"run_id": late, "job_id": f.job.ID, "project_id": f.project, "state": "canceled", "attempt": 1},
			})
			require.NoError(t, relay.Drain(f.ctx))
			assert.Equal(t, 4, f.count(t, `SELECT count(*) FROM event_sink_owed WHERE attempts = 0 AND failed_at IS NULL`))
			require.NoError(t, lock.Rollback(f.ctx))

			clock = clock.Add(time.Minute)
			require.NoError(t, relay.Drain(f.ctx))
			assert.Zero(t, f.count(t, `SELECT count(*) FROM event_sink_owed`))
			for _, table := range []string{"webhook_deliveries", "notification_deliveries", "log_drain_feed"} {
				assert.Equal(t, 4, f.count(t, `SELECT count(*) FROM `+table), table)
			}
			assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE run_id = $1`, late))
			assert.Equal(t, 4, f.count(t, `SELECT COALESCE(sum(runs), 0)::int FROM run_stats WHERE outcome = 'canceled' AND span_secs = 3600`), "a run is counted once")
		})
	}
}

// The rows of all sinks go out in one round trip, whose error does not say whose
// they were. The sink that refused its rows, and no other, must still be the one that is owed.
func TestEVT239_ARefusedWriteIsOwedByItsOwnSink(t *testing.T) {
	for sink, table := range map[string]string{
		"webhook deliveries":      "webhook_deliveries",
		"notification deliveries": "notification_deliveries",
		"job stats":               "run_stats",
		"log drain feed":          "log_drain_feed",
		"audit":                   "record_entries",
	} {
		t.Run(sink, func(t *testing.T) {
			f := newOutboxFixture(t)
			f.addDeliveryTargets(t, f.project)
			f.addLogDrain(t)
			for range 3 {
				f.finishedRun(t, f.job)
			}
			f.exec(t, `CREATE OR REPLACE FUNCTION refuse_sink_rows() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'refused'; END $$`)
			f.exec(t, `CREATE TRIGGER refuse_sink_rows BEFORE INSERT ON `+table+` FOR EACH ROW EXECUTE FUNCTION refuse_sink_rows()`)
			t.Cleanup(func() { f.exec(t, `DROP FUNCTION refuse_sink_rows() CASCADE`) })

			relay, live := f.relay(t)
			require.NoError(t, relay.Drain(f.ctx))

			assert.Zero(t, f.pending(t))
			assert.Len(t, live.envelopes(t), 6, "two live updates for each run, sent once")
			owed := f.count(t, `SELECT count(*) FROM event_sink_owed WHERE sink = $1`, sink)
			assert.Positive(t, owed)
			assert.Equal(t, owed, f.count(t, `SELECT count(*) FROM event_sink_owed`), "no other sink is owed anything")
			assert.Zero(t, f.count(t, `SELECT count(*) FROM `+table), "%s took nothing", table)
		})
	}
}

// The round trips of a pass are what limits the relay on a database that is not on
// its own machine, so they must not grow with the events or with the sinks.
func TestRelayPassRoundTrips_EVT240(t *testing.T) {
	for _, runs := range []int{2, 40} {
		t.Run(strconv.Itoa(runs)+" runs", func(t *testing.T) {
			f := newOutboxFixture(t)
			f.addDeliveryTargets(t, f.project)
			f.addLogDrain(t)
			counter := &testutil.RoundTrips{}
			relay, _ := f.relay(t, func(c *events.Config) { c.Store = f.limitedStore(t, counter) })
			f.finishedRun(t, f.job)
			require.NoError(t, relay.Drain(f.ctx))
			for range runs {
				f.finishedRun(t, f.job)
			}
			counter.Reset()

			require.NoError(t, relay.Drain(f.ctx))

			assert.Zero(t, f.pending(t))
			// The fence taken by Drain, the pass, the look for owed events and the pass that finds nothing.
			assert.Equal(t, int64(4), counter.Commits())
			// One of them sends the rows of the sinks before the live updates go out (EVT-039).
			assert.LessOrEqual(t, counter.Count(), int64(19))
		})
	}
}

func TestEVT239_AnOwedEventWaitsForItsTurnOnPostgres(t *testing.T) {
	f := newOutboxFixture(t)
	f.addDeliveryTargets(t, f.project)
	f.exec(t, `UPDATE webhook_subscriptions SET event_types = ARRAY['*']`)
	clock := time.Now()
	relay, _ := f.relay(t, func(c *events.Config) { c.Now = func() time.Time { return clock } })
	run := uuid.Must(uuid.NewV7()).String()
	state := func(run, state string) events.Event {
		return events.Event{
			ProjectID: f.project, Topic: "run.state_changed", AggregateType: "run", AggregateID: run,
			Payload: map[string]any{"run_id": run, "job_id": f.job.ID, "project_id": f.project, "state": state, "attempt": 1},
		}
	}
	f.exec(t, `ALTER TABLE webhook_deliveries ADD CONSTRAINT owed_test_refuse CHECK (payload->>'status' <> 'running') NOT VALID`)
	t.Cleanup(func() {
		_, err := eventsDB.Pool.Exec(context.Background(), `ALTER TABLE webhook_deliveries DROP CONSTRAINT IF EXISTS owed_test_refuse`)
		require.NoError(t, err)
	})

	f.publish(t, state(run, "running"), state(uuid.Must(uuid.NewV7()).String(), "completed"))
	require.NoError(t, relay.Drain(f.ctx))
	f.publish(t, state(run, "completed"))
	require.NoError(t, relay.Drain(f.ctx))

	assert.Zero(t, f.pending(t))
	assert.Equal(t, 2, f.count(t, `SELECT count(*) FROM event_sink_owed WHERE aggregate_id = $1 AND sink = 'webhook deliveries'`, run))
	assert.Zero(t, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE run_id = $1`, run), "the later event waits behind the first")
	assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_sink_owed WHERE last_error = 'webhook deliveries: database error 23514' AND attempts = 1`))

	f.exec(t, `ALTER TABLE webhook_deliveries DROP CONSTRAINT owed_test_refuse`)
	clock = clock.Add(time.Minute)
	require.NoError(t, relay.Drain(f.ctx))
	rows, err := eventsDB.Pool.Query(f.ctx, `SELECT payload->>'status' FROM webhook_deliveries WHERE run_id = $1 ORDER BY created_at, (payload->>'seq')::bigint`, run)
	require.NoError(t, err)
	statuses, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Equal(t, []string{"running", "completed"}, statuses)
}

// countingDrain counts the Record entries handed to the audit log drain.
type countingDrain struct{ entries int }

func (d *countingDrain) Enqueue(_ context.Context, entries ...domain.AuditEvent) {
	d.entries += len(entries)
}

// The relay pays for a batch, not for an event: what it sends to PostgreSQL for 500 events is what it sends for one.
func TestEVT240_ABacklogOfTenThousandEventsToEverySink(t *testing.T) {
	const batch, backlog = 500, 10_000
	f := newOutboxFixture(t)
	f.addDeliveryTargets(t, f.project)
	f.exec(t, `UPDATE webhook_subscriptions SET event_types = ARRAY['*']`)
	f.addLogDrain(t)

	passes, exports := &testutil.RoundTrips{ScopedOnly: true}, &testutil.RoundTrips{ScopedOnly: true}
	live, analytics, drain, barrier := &relaySinks{}, &warehouse{}, &countingDrain{}, &flakyBarrier{}
	newRelay := func(counter *testutil.RoundTrips) *events.Relay {
		relay, err := events.NewRelay(events.Config{
			Store: f.limitedStore(t, counter), Dial: f.relayConfig(live).Dial,
			Realtime: live, Cache: live, Barrier: barrier, Analytics: analytics, Drain: drain,
			BatchSize: batch, Logger: slog.New(slog.DiscardHandler),
		})
		require.NoError(t, err)
		return relay
	}
	publisher, exporter := newRelay(passes), newRelay(exports)

	published := 0
	publish := func(n int) {
		for n > 0 {
			size := min(n, 1000)
			finished := make([]events.Event, size)
			for i := range finished {
				run := uuid.Must(uuid.NewV7()).String()
				finished[i] = events.Event{
					ProjectID: f.project, Topic: "run.state_changed", AggregateType: "run", AggregateID: run,
					Payload: map[string]any{"run_id": run, "job_id": f.job.ID, "project_id": f.project, "state": "completed", "attempt": 1},
				}
			}
			f.publish(t, finished...)
			published += size
			n -= size
		}
	}
	// drained returns the statements it takes to publish the events.
	drained := func(n int) int64 {
		publish(n)
		passes.Reset()
		require.NoError(t, publisher.Drain(passes.Scope(f.ctx)))
		return passes.Statements()
	}
	exported := func() int64 {
		exports.Reset()
		require.NoError(t, exporter.ExportPending(exports.Scope(f.ctx)))
		return exports.Statements()
	}

	// The first pass also handles what the fixture's own changes wrote.
	drained(1)
	exported()
	one := drained(1)
	exportOne := exported()
	full := drained(batch)
	exportFull := exported()
	two := drained(2 * batch)
	exported()
	exported()
	all := drained(backlog)

	t.Logf("statements: %d for 1 event, %d for %d, %d for %d, %d for %d; an export %d and %d",
		one, full, batch, two, 2*batch, all, backlog, exportOne, exportFull)
	assert.Equal(t, one, full, "a pass of 500 events costs what a pass of one does")
	perBatch := two - full
	assert.Equal(t, full+(backlog/batch-1)*perBatch, all, "and each of twenty passes the same")
	assert.LessOrEqual(t, perBatch, int64(22), "BEGIN, savepoint and COMMIT included, and the two reads that filter webhooks by run")
	assert.Equal(t, exportOne, exportFull, "an export of 500 costs what an export of one does")
	for i := range backlog / batch {
		require.Equal(t, exportFull, exported(), "export %d", i)
	}

	assert.Zero(t, f.pending(t))
	assert.Zero(t, f.unexported(t))
	assert.Zero(t, f.count(t, `SELECT count(*) FROM event_sink_owed`))
	for _, table := range []string{"webhook_deliveries", "notification_deliveries", "log_drain_feed"} {
		assert.Equal(t, published, f.count(t, `SELECT count(*) FROM `+table), table)
	}
	assert.Equal(t, published, f.count(t, `SELECT COALESCE(sum(runs), 0)::int FROM run_stats WHERE outcome = 'completed' AND span_secs = 3600`))
	assert.Equal(t, published, f.count(t, `SELECT count(*) FROM record_entries WHERE actor_id = 'system:events'`))
	assert.Equal(t, published, drain.entries)
	assert.Len(t, live.envelopes(t), published)
	assert.Len(t, analytics.runs, published)
}
