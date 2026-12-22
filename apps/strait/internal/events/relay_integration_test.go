//go:build integration

package events_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"strait/internal/domain"
	"strait/internal/events"
	"strait/internal/publicid"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// relaySinks records what the relay broadcasts.
type relaySinks struct {
	mu            sync.Mutex
	messages      []pubsub.PubSubMessage
	runStreams    []pubsub.PubSubMessage
	invalidations []string
}

func (s *relaySinks) PublishBatch(_ context.Context, messages []pubsub.PubSubMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Feed messages and the ones for a run's own stream are asserted apart.
	for _, message := range messages {
		if strings.HasPrefix(message.Channel, domain.RunStreamChannel("")) {
			s.runStreams = append(s.runStreams, message)
			continue
		}
		s.messages = append(s.messages, message)
	}
	return nil
}

func (s *relaySinks) PublishInvalidations(_ context.Context, stale []domain.CacheInvalidation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entry := range stale {
		s.invalidations = append(s.invalidations, entry.Namespace+"/"+entry.Key)
	}
	return nil
}

type relayEnvelope struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	Record    struct {
		RunID string `json:"run_id"`
		State string `json:"status"`
	} `json:"record"`
	channel string
}

func (s *relaySinks) envelopes(t *testing.T) []relayEnvelope {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]relayEnvelope, len(s.messages))
	for i, message := range s.messages {
		require.NoError(t, json.Unmarshal(message.Data, &out[i]))
		out[i].channel = message.Channel
	}
	return out
}

func (f outboxFixture) relayConfig(sinks *relaySinks) events.Config {
	return events.Config{
		Store: events.NewStore(f.queries),
		Dial: func(ctx context.Context) (events.Listener, error) {
			listener, err := store.DialOutboxListener(ctx, eventsDB.ConnStr)
			if err != nil {
				return nil, err
			}
			return listener, nil
		},
		Realtime: sinks,
		Cache:    sinks,
		Logger:   slog.New(slog.DiscardHandler),
	}
}

func (f outboxFixture) relay(t *testing.T, configure ...func(*events.Config)) (*events.Relay, *relaySinks) {
	t.Helper()
	sinks := &relaySinks{}
	cfg := f.relayConfig(sinks)
	for _, apply := range configure {
		apply(&cfg)
	}
	relay, err := events.NewRelay(cfg)
	require.NoError(t, err)
	return relay, sinks
}

// run starts the relay and stops it when the test ends.
func (f outboxFixture) run(t *testing.T, relay *events.Relay) {
	t.Helper()
	ctx, cancel := context.WithCancel(f.ctx)
	wg := tasks.New(t)
	wg.Go(func() { assert.NoError(t, relay.Run(ctx)) })
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
}

// pending counts unpublished events. The run audit entries a pass writes
// announce themselves with events of their own, which the next pass publishes,
// so those are left out.
func (f outboxFixture) pending(t *testing.T) int {
	t.Helper()
	return f.count(t, `SELECT count(*) FROM event_outbox WHERE published_at IS NULL AND topic <> 'record.appended'`)
}

func (f outboxFixture) waitPublished(t *testing.T, within time.Duration) {
	t.Helper()
	require.Eventually(t, func() bool { return f.pending(t) == 0 }, within, 20*time.Millisecond)
}

func (f outboxFixture) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := eventsDB.Pool.Exec(f.ctx, query, args...)
	require.NoError(t, err)
}

// finishedRun creates a run and cancels it, which publishes two events.
func (f outboxFixture) finishedRun(t *testing.T, job *domain.Job) *domain.JobRun {
	t.Helper()
	run := testutil.MustCreateRun(t, f.ctx, f.queries, job, nil)
	require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, domain.RunStateQueued, domain.RunStateCanceled, nil))
	return run
}

// addDeliveryTargets adds a webhook subscription and a notification channel.
func (f outboxFixture) addDeliveryTargets(t *testing.T, project string) {
	t.Helper()
	require.NoError(t, f.queries.CreateWebhookSubscription(f.ctx, &domain.WebhookSubscription{
		ProjectID: project, WebhookURL: "https://example.com/" + project,
		EventTypes: []string{"run.canceled"}, Secret: "whsec_test", Active: true,
	}))
	require.NoError(t, f.queries.CreateNotificationChannel(f.ctx, &domain.NotificationChannel{
		ProjectID: project, ChannelType: "webhook", Name: "ops",
		Config: json.RawMessage(`{"url":"https://example.com/notify"}`), Enabled: true,
	}))
}

// breakNotifications makes every notification delivery insert fail.
func (f outboxFixture) breakNotifications(t *testing.T) func() {
	t.Helper()
	f.exec(t, `
		CREATE OR REPLACE FUNCTION outbox_test_refuse() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'refused with secret hunter2'; END $$`)
	f.exec(t, `
		CREATE TRIGGER outbox_test_refuse BEFORE INSERT ON notification_deliveries
		FOR EACH ROW EXECUTE FUNCTION outbox_test_refuse()`)
	var once sync.Once
	repair := func() {
		once.Do(func() {
			_, err := eventsDB.Pool.Exec(context.Background(), `DROP TRIGGER outbox_test_refuse ON notification_deliveries`)
			require.NoError(t, err)
		})
	}
	t.Cleanup(repair)
	return repair
}

func TestRelayWake(t *testing.T) {
	t.Run("EVT-016 a commit wakes the relay within a second", func(t *testing.T) {
		f := newOutboxFixture(t)
		// A long poll leaves the notification as the only way to be woken.
		relay, sinks := f.relay(t, func(c *events.Config) { c.PollInterval = 30 * time.Second })
		f.run(t, relay)
		f.publish(t, f.event("warm-up"))
		f.waitPublished(t, time.Minute)

		started := time.Now()
		f.publish(t, f.event("run-1"))
		require.Eventually(t, func() bool { return len(sinks.envelopes(t)) == 2 }, 5*time.Second, 5*time.Millisecond)
		assert.Less(t, time.Since(started), time.Second)
	})

	t.Run("EVT-016 events committed while a pass runs are published without the poll", func(t *testing.T) {
		f := newOutboxFixture(t)
		// A long poll leaves the notification as the only way to be woken, and
		// the session makes no pass only to confirm that the last one was enough.
		relay, _ := f.relay(t, func(c *events.Config) { c.PollInterval = time.Minute })
		f.run(t, relay)
		f.publish(t, f.event("warm-up"))
		f.waitPublished(t, time.Minute)

		const events = 200
		for i := range events {
			f.publish(t, f.event("stream-"+strconv.Itoa(i)))
			if i%7 == 0 {
				time.Sleep(time.Millisecond)
			}
		}

		f.waitPublished(t, 20*time.Second)
	})

	t.Run("EVT-017 a lost notification is covered by the poll", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.exec(t, `ALTER TABLE event_outbox DISABLE TRIGGER event_outbox_notify`)
		t.Cleanup(func() {
			_, err := eventsDB.Pool.Exec(context.Background(), `ALTER TABLE event_outbox ENABLE TRIGGER event_outbox_notify`)
			require.NoError(t, err)
		})
		relay, _ := f.relay(t)
		f.run(t, relay)
		f.publish(t, f.event("warm-up"))
		f.waitPublished(t, time.Minute)

		f.publish(t, f.event("run-1"))
		f.waitPublished(t, time.Second)
	})

	t.Run("EVT-018 waiting rows drain in seq order at start", func(t *testing.T) {
		f := newOutboxFixture(t)
		for _, id := range []string{"run-1", "run-2", "run-3"} {
			f.publish(t, f.event(id))
		}
		relay, sinks := f.relay(t)
		f.run(t, relay)
		f.waitPublished(t, 10*time.Second)

		envelopes := sinks.envelopes(t)
		order := make([]string, 0, len(envelopes))
		for _, envelope := range envelopes {
			order = append(order, envelope.Record.RunID)
		}
		assert.Equal(t, []string{"run-1", "run-2", "run-3"}, order)
	})

	t.Run("EVT-019 DB-076 a dropped listen session reconnects and drains", func(t *testing.T) {
		f := newOutboxFixture(t)
		relay, _ := f.relay(t, func(c *events.Config) { c.PollInterval = 200 * time.Millisecond })
		f.run(t, relay)
		sessions := `SELECT count(*) FROM pg_stat_activity
			WHERE application_name = 'strait-outbox-relay' AND datname = current_database()`
		require.Eventually(t, func() bool { return f.count(t, sessions) == 1 }, 10*time.Second, 20*time.Millisecond)

		f.exec(t, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE application_name = 'strait-outbox-relay' AND datname = current_database()`)
		f.publish(t, f.event("written-during-the-gap"))

		f.waitPublished(t, 15*time.Second)
		require.Eventually(t, func() bool { return f.count(t, sessions) == 1 }, 10*time.Second, 20*time.Millisecond)
	})

	t.Run("EVT-024 EVT-025 one session at a time holds the leader lock", func(t *testing.T) {
		f := newOutboxFixture(t)
		first, err := store.DialOutboxListener(f.ctx, eventsDB.ConnStr)
		require.NoError(t, err)
		second, err := store.DialOutboxListener(f.ctx, eventsDB.ConnStr)
		require.NoError(t, err)
		t.Cleanup(func() { _ = second.Close(context.Background()) })

		leads, err := first.TryLead(f.ctx)
		require.NoError(t, err)
		require.True(t, leads)
		leads, err = second.TryLead(f.ctx)
		require.NoError(t, err)
		assert.False(t, leads)

		require.NoError(t, first.Close(f.ctx))
		require.Eventually(t, func() bool {
			leads, err := second.TryLead(f.ctx)
			return err == nil && leads
		}, 5*time.Second, 20*time.Millisecond)
	})

	t.Run("O1 EVT-047 a session that lost the lock cannot fence off its successor", func(t *testing.T) {
		f := newOutboxFixture(t)
		system := store.NewSystemScope("test")
		first, err := store.DialOutboxListener(f.ctx, eventsDB.ConnStr)
		require.NoError(t, err)
		t.Cleanup(func() { _ = first.Close(context.Background()) })
		leads, err := first.TryLead(f.ctx)
		require.NoError(t, err)
		require.True(t, leads)
		require.NoError(t, first.Listen(f.ctx))

		f.exec(t, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE application_name = 'strait-outbox-relay' AND datname = current_database()`)

		second, err := store.DialOutboxListener(f.ctx, eventsDB.ConnStr)
		require.NoError(t, err)
		t.Cleanup(func() { _ = second.Close(context.Background()) })
		require.Eventually(t, func() bool {
			leads, err := second.TryLead(f.ctx)
			return err == nil && leads
		}, 5*time.Second, 20*time.Millisecond)
		successor, err := second.TakeFence(f.ctx, system)
		require.NoError(t, err)

		_, err = first.TakeFence(f.ctx, system)
		require.Error(t, err)
		require.NoError(t, f.queries.WithTxQueries(f.ctx, func(q *store.Queries) error {
			held, err := q.HoldOutboxFence(f.ctx, system, successor)
			assert.True(t, held)
			return err
		}))
	})

	t.Run("EVT-025 a replaced relay writes nothing", func(t *testing.T) {
		f := newOutboxFixture(t)
		var stale int64
		require.NoError(t, f.queries.WithTxQueries(f.ctx, func(q *store.Queries) error {
			var err error
			stale, err = q.AcquireOutboxFence(f.ctx, store.NewSystemScope("test"))
			return err
		}))
		require.NoError(t, f.queries.WithTxQueries(f.ctx, func(q *store.Queries) error {
			_, err := q.AcquireOutboxFence(f.ctx, store.NewSystemScope("test"))
			return err
		}))
		require.NoError(t, f.queries.WithTxQueries(f.ctx, func(q *store.Queries) error {
			held, err := q.HoldOutboxFence(f.ctx, store.NewSystemScope("test"), stale)
			assert.False(t, held)
			return err
		}))
	})
}

func TestRelayBatchesAndBursts(t *testing.T) {
	insert := func(t *testing.T, f outboxFixture, n int) {
		t.Helper()
		f.exec(t, `
			INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
			SELECT $1, 'run.state_changed', 'run', 'run-' || i, jsonb_build_object('run_id', 'run-' || i, 'state', 'queued')
			FROM generate_series(1, $2) AS i`, f.project, n)
	}
	for name, n := range map[string]int{
		"EVT-020 nothing pending":              0,
		"EVT-021 499 rows":                     499,
		"EVT-021 500 rows":                     500,
		"EVT-021 501 rows":                     501,
		"EVT-022 a burst of 10000 rows drains": 10_000,
	} {
		t.Run(name, func(t *testing.T) {
			f := newOutboxFixture(t)
			if n > 0 {
				insert(t, f, n)
			}
			relay, sinks := f.relay(t)

			require.NoError(t, relay.Drain(f.ctx))

			assert.Zero(t, f.pending(t))
			envelopes := sinks.envelopes(t)
			require.Len(t, envelopes, n)
			for i, envelope := range envelopes {
				require.Equal(t, "run-"+strconv.Itoa(i+1), envelope.Record.RunID)
			}
		})
	}
}

func TestRelaySinksOnPostgres(t *testing.T) {
	t.Run("EVT-027 one delivery row per match and the event marked", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.addDeliveryTargets(t, f.project)
		run := f.finishedRun(t, f.job)
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE run_id = $1`, run.ID))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM notification_deliveries`))
		assert.Zero(t, f.pending(t))
		assert.NotEmpty(t, sinks.envelopes(t))
	})

	t.Run("audit continuity: creation and end of a run leave one entry each", func(t *testing.T) {
		f := newOutboxFixture(t)
		run := f.finishedRun(t, f.job)
		relay, _ := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))
		require.NoError(t, relay.Drain(f.ctx))

		rows, err := eventsDB.Pool.Query(f.ctx, `
			SELECT action FROM record_entries WHERE subject_type = 'run' AND subject_id = $1 AND project_id = $2
			ORDER BY action`, run.ID, f.project)
		require.NoError(t, err)
		actions, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		assert.Equal(t, []string{"run.canceled", "run.created"}, actions)
	})

	t.Run("EVT-035 a job change reaches the invalidation bus", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.exec(t, `UPDATE jobs SET name = 'renamed' WHERE id = $1`, f.job.ID)
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		assert.Contains(t, sinks.invalidations, "worker_job/"+f.job.ID)
	})

	t.Run("EVT-038 one project's run reaches only its own targets", func(t *testing.T) {
		f := newOutboxFixture(t)
		other, _ := f.newProject(t, "b")
		f.addDeliveryTargets(t, f.project)
		f.addDeliveryTargets(t, other)
		f.clearOutbox(t)
		f.finishedRun(t, f.job)
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE project_id = $1`, f.project))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE project_id = $1`, other))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM notification_deliveries WHERE project_id = $1`, other))
		for _, envelope := range sinks.envelopes(t) {
			assert.Equal(t, domain.RealtimeChannel(f.project, domain.RealtimeRuns), envelope.channel)
		}
	})

	t.Run("EVT-027 EVT-038 a finished run is fed to the log drains of its project only", func(t *testing.T) {
		f := newOutboxFixture(t)
		other, otherJob := f.newProject(t, "drain-b")
		require.NoError(t, f.queries.CreateLogDrain(f.ctx, &domain.LogDrain{
			ID: uuid.NewString(), ProjectID: f.project, Name: "siem", DrainType: "http",
			EndpointURL: "https://logs.example.com", AuthType: "none", Enabled: true,
		}))
		f.clearOutbox(t)
		run := f.finishedRun(t, f.job)
		f.finishedRun(t, otherJob)
		relay, _ := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))
		require.NoError(t, relay.Drain(f.ctx))

		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM log_drain_feed WHERE project_id = $1 AND run_id = $2`, f.project, run.ID))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM log_drain_feed`))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM log_drain_feed WHERE project_id = $1`, other))
		assert.Zero(t, f.pending(t))
	})

	t.Run("EVT-012 the sink span joins the publisher trace", func(t *testing.T) {
		f := newOutboxFixture(t)
		recorder := tracetest.NewSpanRecorder()
		provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
		previous := otel.GetTracerProvider()
		otel.SetTracerProvider(provider)
		t.Cleanup(func() { otel.SetTracerProvider(previous) })

		ctx, span := provider.Tracer("test").Start(f.ctx, "publisher")
		require.NoError(t, pgx.BeginFunc(ctx, eventsDB.Pool, func(tx pgx.Tx) error {
			return events.Publish(ctx, tx, f.event("run-1"))
		}))
		span.End()
		relay, _ := f.relay(t)
		require.NoError(t, relay.Drain(f.ctx))

		joined := false
		for _, ended := range recorder.Ended() {
			if ended.Name() == "events.Deliver" && ended.SpanContext().TraceID() == span.SpanContext().TraceID() {
				joined = true
			}
		}
		assert.True(t, joined)
	})
}

func TestRelayOrderOnPostgres(t *testing.T) {
	t.Run("EVT-052 EVT-057 one aggregate is published in commit order", func(t *testing.T) {
		f := newOutboxFixture(t)
		run := f.finishedRun(t, f.job)
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		envelopes := sinks.envelopes(t)
		states := make([]string, 0, len(envelopes))
		for _, envelope := range envelopes {
			require.Equal(t, publicid.Encode(domain.IDPrefixRun, run.ID), envelope.Record.RunID)
			states = append(states, envelope.Record.State)
		}
		assert.Equal(t, []string{"queued", "canceled"}, states)
	})

	t.Run("EVT-054 a lower seq that commits later is not skipped", func(t *testing.T) {
		f := newOutboxFixture(t)
		slow, err := eventsDB.Pool.Begin(f.ctx)
		require.NoError(t, err)
		defer func() { _ = slow.Rollback(f.ctx) }()
		require.NoError(t, events.Publish(f.ctx, slow, f.event("slow")))
		f.publish(t, f.event("fast"))
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))
		require.NoError(t, slow.Commit(f.ctx))
		require.NoError(t, relay.Drain(f.ctx))

		require.Len(t, sinks.envelopes(t), 2)
		assert.Zero(t, f.pending(t))
	})

	t.Run("EVT-055 a backing-off row holds back its aggregate", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.publish(t, f.event("held"))
		f.exec(t, `UPDATE event_outbox SET attempts = 1, next_attempt_at = now() + interval '1 hour'`)
		f.publish(t, f.event("held"), f.event("free"))
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		envelopes := sinks.envelopes(t)
		require.Len(t, envelopes, 1)
		assert.Equal(t, "free", envelopes[0].Record.RunID)
		assert.Equal(t, 2, f.pending(t))
	})

	t.Run("EVT-064 an hour-old backlog drains with its event times", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.publish(t, f.event("run-1"), f.event("run-2"))
		f.exec(t, `UPDATE event_outbox SET created_at = now() - interval '1 hour'`)
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		envelopes := sinks.envelopes(t)
		require.Len(t, envelopes, 2)
		assert.Equal(t, "run-1", envelopes[0].Record.RunID)
		assert.WithinDuration(t, time.Now().Add(-time.Hour), envelopes[0].Timestamp, 5*time.Minute)
	})
}

func TestRelayAppendFallbackOnPostgres(t *testing.T) {
	t.Run("EVT-060 EVT-239 an entry the record refuses is owed alone", func(t *testing.T) {
		f := newOutboxFixture(t)
		runs := []string{testutil.ID("relay-fallback-a"), testutil.ID("relay-fallback-b"), testutil.ID("relay-fallback-c")}
		published := make([]events.Event, len(runs))
		for i, run := range runs {
			published[i] = events.Event{
				ProjectID: f.project, Topic: "run.created", AggregateType: "run", AggregateID: run,
				Payload: map[string]any{"run_id": run, "project_id": f.project, "state": "queued", "attempt": 1},
			}
		}
		f.publish(t, published...)
		// The Record already has an entry under the second event's id, so that
		// event's own entry can never be stored.
		var refused string
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx,
			`SELECT id FROM event_outbox WHERE aggregate_id = $1`, runs[1]).Scan(&refused))
		require.NoError(t, f.queries.AppendAuditEvents(f.ctx, &domain.AuditEvent{
			ID: refused, ProjectID: f.project, ActorType: "system", Action: domain.AuditActionJobCreated, ResourceType: "job",
		}))
		relay, sinks := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		assert.Equal(t, 2, f.count(t,
			`SELECT count(*) FROM record_entries WHERE project_id = $1 AND actor_id = 'system:events'`, f.project))
		assert.Equal(t, 3, f.count(t,
			`SELECT count(*) FROM event_outbox WHERE topic = 'run.created' AND published_at IS NOT NULL`))
		var lastError string
		var attempts int
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx,
			`SELECT last_error, attempts FROM event_sink_owed WHERE event_id = $1`, refused).Scan(&lastError, &attempts))
		assert.Equal(t, "audit: database error 23505", lastError)
		assert.Equal(t, 1, attempts)
		assert.Len(t, sinks.envelopes(t), 3)
		verification, err := f.queries.VerifyAuditChain(f.ctx, f.project)
		require.NoError(t, err)
		assert.True(t, verification.Valid, verification.Error)
		assert.Equal(t, 3, verification.EventsChecked)
	})
}

func TestRelayFailureOnPostgres(t *testing.T) {
	lastError := func(t *testing.T, f outboxFixture) (attempts int, message string, failed bool) {
		t.Helper()
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx, `
			SELECT attempts, last_error, failed_at IS NOT NULL FROM event_outbox WHERE last_error IS NOT NULL`).
			Scan(&attempts, &message, &failed))
		return attempts, message, failed
	}
	due := func(t *testing.T, f outboxFixture) {
		t.Helper()
		f.exec(t, `UPDATE event_outbox SET next_attempt_at = now() WHERE next_attempt_at IS NOT NULL`)
	}

	// A payload version the relay does not know fails the event for every sink.
	version := func(t *testing.T, f outboxFixture, run *domain.JobRun, version int) {
		t.Helper()
		f.exec(t, `UPDATE event_outbox SET version = $2 WHERE aggregate_id = $1 AND topic = 'run.state_changed'`, run.ID, version)
	}

	t.Run("EVT-034 EVT-059 an event that fails as a whole writes nothing and is retried", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.addDeliveryTargets(t, f.project)
		run := f.finishedRun(t, f.job)
		version(t, f, run, 99)
		relay, _ := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		attempts, message, failed := lastError(t, f)
		assert.Equal(t, 1, attempts)
		assert.Equal(t, "event version: failed", message)
		assert.False(t, failed)
		assert.Zero(t, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE run_id = $1`, run.ID))
		assert.Equal(t, 1, f.pending(t))

		version(t, f, run, 1)
		due(t, f)
		require.NoError(t, relay.Drain(f.ctx))

		assert.Zero(t, f.pending(t))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE run_id = $1`, run.ID))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM notification_deliveries`))
	})

	t.Run("EVT-062 EVT-239 a sink that refuses its rows is owed them and keeps no secret", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.addDeliveryTargets(t, f.project)
		run := f.finishedRun(t, f.job)
		repair := f.breakNotifications(t)
		clock := time.Now()
		relay, _ := f.relay(t, func(c *events.Config) { c.Now = func() time.Time { return clock } })

		require.NoError(t, relay.Drain(f.ctx))

		var message string
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx, `SELECT last_error FROM event_sink_owed`).Scan(&message))
		assert.Equal(t, "notification deliveries: database error P0001", message)
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE run_id = $1`, run.ID))
		assert.Zero(t, f.pending(t))

		repair()
		clock = clock.Add(time.Minute)
		require.NoError(t, relay.Drain(f.ctx))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM notification_deliveries`))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_sink_owed`))
	})

	t.Run("EVT-060 EVT-061 a poison row is given up on and kept", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.addDeliveryTargets(t, f.project)
		version(t, f, f.finishedRun(t, f.job), 99)
		relay, _ := f.relay(t, func(c *events.Config) { c.MaxAttempts = 2 })

		require.NoError(t, relay.Drain(f.ctx))
		due(t, f)
		f.publish(t, f.event("unrelated"))
		require.NoError(t, relay.Drain(f.ctx))

		attempts, _, failed := lastError(t, f)
		assert.Equal(t, 2, attempts)
		assert.True(t, failed)
		assert.Equal(t, 1, f.pending(t), "only the poison row is left")

		_, err := f.queries.PruneOutbox(f.ctx, store.NewSystemScope("test"), time.Now().Add(-24*time.Hour), time.Now().Add(-14*24*time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_outbox WHERE failed_at IS NOT NULL`))
	})

	t.Run("EVT-063 the backlog reports the oldest unpublished age", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.publish(t, f.event("run-1"))
		f.exec(t, `UPDATE event_outbox SET created_at = now() - interval '2 minutes'`)

		backlog, err := f.queries.ReadOutboxBacklog(f.ctx, store.NewSystemScope("test"))

		require.NoError(t, err)
		assert.EqualValues(t, 1, backlog.Pending)
		assert.GreaterOrEqual(t, backlog.OldestAge, 2*time.Minute)
	})
}

// flakyBarrier is a BarrierWriter that refuses while down is set.
type flakyBarrier struct {
	mu      sync.Mutex
	down    bool
	written []string
}

func (b *flakyBarrier) WriteBarrier(_ context.Context, namespace, key string, version int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.down {
		return errors.New("redis refused the write")
	}
	b.written = append(b.written, fmt.Sprintf("%s/%s@%d", namespace, key, version))
	return nil
}

func (b *flakyBarrier) set(down bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.down = down
}

func (b *flakyBarrier) writes() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.written...)
}

// FAILOPEN-RELAY-9: removing a member commits an outbox row in the same
// statement, and the relay writes the barrier from it once Redis takes writes,
// however long that is.
func TestRelayWritesBarrierForRemovedMember(t *testing.T) {
	f := newOutboxFixture(t)
	roleID := uuid.Must(uuid.NewV7()).String()
	f.exec(t, `INSERT INTO project_roles (id, project_id, name) VALUES ($1, $2, 'viewer')`, roleID, f.project)
	f.exec(t, `INSERT INTO project_member_roles (project_id, user_id, role_id) VALUES ($1, 'user-1', $2)`, f.project, roleID)
	f.clearOutbox(t)

	require.NoError(t, f.queries.RemoveMemberRole(f.ctx, f.project, "user-1"))
	require.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_outbox WHERE topic = 'cache.member_permission'`),
		"the removal and its event commit together")

	barrier := &flakyBarrier{down: true}
	relay, _ := f.relay(t, func(c *events.Config) { c.Barrier = barrier })

	require.NoError(t, relay.Drain(f.ctx))
	require.Equal(t, 1, f.pending(t), "the row stays pending while Redis refuses the write")
	assert.Empty(t, barrier.writes())

	barrier.set(false)
	f.exec(t, `UPDATE event_outbox SET next_attempt_at = now() - interval '1 second' WHERE published_at IS NULL`)
	require.NoError(t, relay.Drain(f.ctx))

	assert.Zero(t, f.pending(t))
	require.Len(t, barrier.writes(), 1)
	assert.Contains(t, barrier.writes()[0], "permission/"+f.project+"\x00user-1@")
}

// entryDrain keeps the Record entries the relay handed over.
type entryDrain struct {
	mu      sync.Mutex
	entries []domain.AuditEvent
}

func (d *entryDrain) Enqueue(_ context.Context, entries ...domain.AuditEvent) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.entries = append(d.entries, entries...)
}

func (d *entryDrain) seen() []domain.AuditEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]domain.AuditEvent(nil), d.entries...)
}

func TestRelayRunEntriesCostNoRecordEvent(t *testing.T) {
	t.Run("REC-106 the entries a pass appends reach the log drain without an event of their own", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.finishedRun(t, f.job)
		drain := &entryDrain{}
		relay, _ := f.relay(t, func(c *events.Config) { c.Drain = drain })

		require.NoError(t, relay.Drain(f.ctx))

		stored := f.count(t,
			`SELECT count(*) FROM record_entries WHERE project_id = $1 AND actor_id = 'system:events'`, f.project)
		require.Positive(t, stored, "the run's events append audit entries")
		var forwarded []string
		for _, entry := range drain.seen() {
			if entry.ActorID == "system:events" {
				forwarded = append(forwarded, entry.ID)
			}
		}
		assert.Len(t, forwarded, stored, "each appended entry reaches the drain once")
		assert.Len(t, slicesCompactSorted(forwarded), stored, "no entry is forwarded twice")
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_outbox WHERE topic = 'record.appended' AND aggregate_id = $1`, f.project),
			"the relay's own appends write no record.appended row")
	})

	t.Run("REC-106 a relay without a drain appends the same entries and still writes no event", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.finishedRun(t, f.job)
		relay, _ := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		assert.Positive(t, f.count(t,
			`SELECT count(*) FROM record_entries WHERE project_id = $1 AND actor_id = 'system:events'`, f.project))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM event_outbox WHERE topic = 'record.appended' AND aggregate_id = $1`, f.project))
		verification, err := f.queries.VerifyAuditChain(f.ctx, f.project)
		require.NoError(t, err)
		assert.True(t, verification.Valid, verification.Error)
	})

	t.Run("REC-106 an append by anyone else still writes its event", func(t *testing.T) {
		f := newOutboxFixture(t)
		require.NoError(t, f.queries.AppendAuditEvents(f.ctx, &domain.AuditEvent{
			ProjectID: f.project, ActorType: "system", Action: domain.AuditActionJobCreated, ResourceType: "job",
		}))

		assert.Equal(t, 1, f.count(t,
			`SELECT count(*) FROM event_outbox WHERE topic = 'record.appended' AND aggregate_id = $1`, f.project))
	})
}

func slicesCompactSorted(ids []string) []string {
	sorted := append([]string(nil), ids...)
	slices.Sort(sorted)
	return slices.Compact(sorted)
}
