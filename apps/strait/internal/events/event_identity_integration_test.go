//go:build integration

package events_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/migrations"
)

func (f outboxFixture) subscribe(t *testing.T, label string, active bool, types ...string) *domain.WebhookSubscription {
	t.Helper()
	sub := &domain.WebhookSubscription{
		ProjectID: f.project, WebhookURL: "https://example.com/" + label, EventTypes: types, Secret: "whsec_" + label, Active: active,
	}
	require.NoError(t, f.queries.CreateWebhookSubscription(f.ctx, sub))
	// The insert may not take the state of a subscription that starts off.
	f.exec(t, `UPDATE webhook_subscriptions SET active = $2 WHERE id = $1`, sub.ID, active)
	return sub
}

// walk creates a run in the first state and moves it through the rest.
func (f outboxFixture) walk(t *testing.T, states ...domain.RunStateName) *domain.JobRun {
	t.Helper()
	run := testutil.MustCreateRun(t, f.ctx, f.queries, f.job, &testutil.RunOpts{Status: &states[0]})
	for i, to := range states[1:] {
		fields := map[string]any{}
		if reason := testutil.FailureReasonFor(to); reason != domain.FailureReasonNone {
			fields["failure_reason"] = reason
		}
		require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, states[i], to, fields), "%s to %s", states[i], to)
	}
	return run
}

type sentBody struct {
	EventID string `json:"event_id"`
	RunID   string `json:"run_id"`
	Seq     int64  `json:"seq"`
	Status  string `json:"status"`
	Type    string `json:"type"`
	Version int    `json:"version"`
}

// sent is the body of each delivery of a subscription, in the order of its events.
func (f outboxFixture) sent(t *testing.T, subscriptionID string) []sentBody {
	t.Helper()
	rows, err := eventsDB.Pool.Query(f.ctx,
		`SELECT payload FROM webhook_deliveries WHERE subscription_id = $1 ORDER BY (payload->>'seq')::bigint`, subscriptionID)
	require.NoError(t, err)
	bodies, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (sentBody, error) {
		var raw []byte
		if err := row.Scan(&raw); err != nil {
			return sentBody{}, err
		}
		var body sentBody
		err := json.Unmarshal(raw, &body)
		return body, err
	})
	require.NoError(t, err)
	return bodies
}

// finalWalks reaches each final state by moves of the state machine.
var finalWalks = map[domain.RunStateName][]domain.RunStateName{
	domain.RunStateCompleted:  {domain.RunStateQueued, domain.RunStateRunning, domain.RunStateCompleted},
	domain.RunStateFailed:     {domain.RunStateQueued, domain.RunStateRunning, domain.RunStateFailed},
	domain.RunStateTimedOut:   {domain.RunStateQueued, domain.RunStateRunning, domain.RunStateTimedOut},
	domain.RunStateExpired:    {domain.RunStateQueued, domain.RunStateExpired},
	domain.RunStateCanceled:   {domain.RunStateQueued, domain.RunStateCanceled},
	domain.RunStateDeadLetter: {domain.RunStateQueued, domain.RunStateRunning, domain.RunStateDeadLetter},
}

func TestRelayDeliveryTargetsOnPostgres(t *testing.T) {
	t.Run("EVT-029 an inactive subscription and a disabled channel get no delivery", func(t *testing.T) {
		f := newOutboxFixture(t)
		active := f.subscribe(t, "active", true, domain.WebhookEventRunCanceled)
		f.subscribe(t, "inactive", false, domain.WebhookEventRunCanceled)
		channel := func(name string, enabled bool) string {
			ch := &domain.NotificationChannel{
				ProjectID: f.project, ChannelType: "webhook", Name: name,
				Config: json.RawMessage(`{"url":"https://example.com/notify"}`), Enabled: enabled,
			}
			require.NoError(t, f.queries.CreateNotificationChannel(f.ctx, ch))
			f.exec(t, `UPDATE notification_channels SET enabled = $2 WHERE id = $1`, ch.ID, enabled)
			return ch.ID
		}
		enabled := channel("enabled", true)
		channel("disabled", false)
		run := f.finishedRun(t, f.job)
		relay, _ := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM webhook_deliveries`))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM webhook_deliveries WHERE subscription_id = $1 AND run_id = $2`, active.ID, run.ID))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM notification_deliveries`))
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM notification_deliveries WHERE channel_id = $1`, enabled))
		assert.Zero(t, f.pending(t))
	})

	t.Run("EVT-030 a state that is not final reaches no subscription for final states", func(t *testing.T) {
		f := newOutboxFixture(t)
		final := f.subscribe(t, "final", true, lo.Map(domain.FinalRunStates(),
			func(s domain.RunStateName, _ int) string { return domain.RunEventType(s) })...)
		running := f.subscribe(t, "running", true, domain.RunEventType(domain.RunStateRunning))
		f.walk(t, domain.RunStateQueued, domain.RunStateRunning)
		relay, _ := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		assert.Empty(t, f.sent(t, final.ID))
		assert.Len(t, f.sent(t, running.ID), 1, "the event itself was delivered")
		assert.Zero(t, f.pending(t))
	})

	require.Len(t, finalWalks, len(domain.FinalRunStates()))
	for state, walk := range finalWalks {
		t.Run("EVT-031 one delivery for each matching subscription when a run ends "+string(state), func(t *testing.T) {
			f := newOutboxFixture(t)
			byName := f.subscribe(t, "by-name", true, domain.RunEventType(state))
			wildcard := f.subscribe(t, "wildcard", true, "*")
			otherState := lo.Ternary(state == domain.RunStateCompleted, domain.RunStateTimedOut, domain.RunStateCompleted)
			mismatch := f.subscribe(t, "mismatch", true, domain.RunEventType(otherState))
			run := f.walk(t, walk...)
			relay, _ := f.relay(t)

			require.NoError(t, relay.Drain(f.ctx))
			require.NoError(t, relay.Drain(f.ctx))

			named := f.sent(t, byName.ID)
			require.Len(t, named, 1)
			assert.Equal(t, run.ID, named[0].RunID)
			assert.Equal(t, string(state), named[0].Status)
			assert.Equal(t, domain.RunEventType(state), named[0].Type)
			ends := lo.Filter(f.sent(t, wildcard.ID), func(b sentBody, _ int) bool { return b.Status == string(state) })
			require.Len(t, ends, 1)
			wantType := domain.RunEventType(state)
			if alias, ok := map[domain.RunStateName]string{
				domain.RunStateDeadLetter: domain.WebhookEventRunFailed, domain.RunStateExpired: domain.WebhookEventRunCanceled,
			}[state]; ok {
				wantType = alias
			}
			assert.Equal(t, wantType, ends[0].Type)
			assert.Empty(t, f.sent(t, mismatch.ID))
		})
	}

	t.Run("EVT-033 three matching subscriptions get a delivery each, with its own secret and attempts", func(t *testing.T) {
		f := newOutboxFixture(t)
		secrets := map[string]string{}
		for _, label := range []string{"one", "two", "three"} {
			secrets[f.subscribe(t, label, true, domain.WebhookEventRunCanceled).ID] = "whsec_" + label
		}
		f.finishedRun(t, f.job)
		relay, _ := f.relay(t)
		require.NoError(t, relay.Drain(f.ctx))

		claimed, err := f.queries.ClaimDueWebhookDeliveries(f.ctx, domain.WebhookClaim{Limit: 10, Lease: time.Minute})
		require.NoError(t, err)
		require.Len(t, claimed, 3)
		assert.Len(t, lo.UniqBy(claimed, func(d domain.WebhookDelivery) string { return d.ID }), 3)
		for _, d := range claimed {
			current, _, _, err := f.queries.GetWebhookSubscriptionSecrets(f.ctx, d.SubscriptionID)
			require.NoError(t, err)
			assert.Equal(t, secrets[d.SubscriptionID], current)
			assert.Zero(t, d.Attempts)
			delete(secrets, d.SubscriptionID)
		}
		assert.Empty(t, secrets, "every subscription has its delivery")

		failed := claimed[0]
		retryAt := time.Now().Add(time.Hour)
		failed.Attempts, failed.LastError, failed.NextRetryAt = 1, "refused", &retryAt
		written, err := f.queries.UpdateClaimedWebhookDeliveries(f.ctx, []*domain.WebhookDelivery{&failed})
		require.NoError(t, err)
		require.Equal(t, []string{failed.ID}, written)
		assert.Equal(t, 1, f.count(t, `SELECT attempts FROM webhook_deliveries WHERE id = $1`, failed.ID))
		assert.Zero(t, f.count(t, `SELECT sum(attempts) FROM webhook_deliveries WHERE id <> $1`, failed.ID))
	})

	t.Run("EVT-250 every move publishes one event, and a subscriber sees it as run.<state>", func(t *testing.T) {
		f := newOutboxFixture(t)
		subs := map[domain.RunStateName]*domain.WebhookSubscription{}
		for _, state := range domain.RunStates() {
			subs[state] = f.subscribe(t, string(state), true, domain.RunEventType(state))
		}
		walks := [][]domain.RunStateName{{
			domain.RunStateScheduled, domain.RunStateQueued, domain.RunStateRunning, domain.RunStateWaiting, domain.RunStateRunning,
			domain.RunStatePaused, domain.RunStateQueued, domain.RunStateRunning, domain.RunStateCompleted,
		}}
		for state, walk := range finalWalks {
			if state != domain.RunStateCompleted {
				walks = append(walks, walk)
			}
		}
		entered := map[domain.RunStateName]int{}
		for _, walk := range walks {
			run := f.walk(t, walk...)
			for _, state := range walk {
				entered[state]++
			}
			rows, err := eventsDB.Pool.Query(f.ctx, `SELECT payload->>'state' FROM event_outbox
				WHERE topic = 'run.state_changed' AND aggregate_id = $1 ORDER BY seq`, run.ID)
			require.NoError(t, err)
			states, err := pgx.CollectRows(rows, pgx.RowTo[domain.RunStateName])
			require.NoError(t, err)
			assert.Equal(t, walk[1:], states, "one event for each move, in order")
		}
		require.Len(t, entered, len(domain.RunStates()), "the walks visit every state")
		relay, _ := f.relay(t)

		require.NoError(t, relay.Drain(f.ctx))

		for state, sub := range subs {
			// A subscription to failed or canceled also hears of a dead letter or an expiry, under its own name.
			also := map[domain.RunStateName]domain.RunStateName{
				domain.RunStateFailed: domain.RunStateDeadLetter, domain.RunStateCanceled: domain.RunStateExpired,
			}[state]
			got := map[string]int{}
			for _, body := range f.sent(t, sub.ID) {
				assert.Equal(t, "run."+string(state), body.Type)
				got[body.Status]++
			}
			want := map[string]int{string(state): entered[state]}
			if also != "" {
				want[string(also)] = entered[also]
			}
			assert.Equal(t, want, got, state)
		}
	})
}

func TestWebhookBodyNamesItsEvent(t *testing.T) {
	t.Run("EVT-058 EVT-121 the body carries the event's public id, number and version", func(t *testing.T) {
		f := newOutboxFixture(t)
		sub := f.subscribe(t, "identity", true, domain.RunEventType(domain.RunStateRunning), domain.WebhookEventRunCompleted)
		run := f.walk(t, finalWalks[domain.RunStateCompleted]...)
		relay, _ := f.relay(t)
		require.NoError(t, relay.Drain(f.ctx))

		rows, err := eventsDB.Pool.Query(f.ctx, `SELECT id::text, seq, version FROM event_outbox
			WHERE topic = 'run.state_changed' AND aggregate_id = $1 ORDER BY seq`, run.ID)
		require.NoError(t, err)
		type outboxRow struct {
			ID      string
			Seq     int64
			Version int
		}
		published, err := pgx.CollectRows(rows, pgx.RowToStructByPos[outboxRow])
		require.NoError(t, err)
		require.Len(t, published, 2)
		want := lo.Map(published, func(row outboxRow, i int) sentBody {
			status := []string{"running", "completed"}[i]
			return sentBody{
				EventID: domain.PublicEventID(row.ID), RunID: run.ID, Seq: row.Seq, Status: status, Type: "run." + status, Version: 1,
			}
		})
		assert.Equal(t, want, f.sent(t, sub.ID))
	})

	// The table keeps a body as jsonb, which orders keys by length and then by bytes. A receiver may hash the
	// bytes, so this order is the contract.
	t.Run("EVT-121 the bytes a worker sends have their keys in one order", func(t *testing.T) {
		f := newOutboxFixture(t)
		f.subscribe(t, "bytes", true, domain.WebhookEventRunCanceled)
		runs := []string{f.finishedRun(t, f.job).ID, f.finishedRun(t, f.job).ID}
		relay, _ := f.relay(t)
		require.NoError(t, relay.Drain(f.ctx))
		claimed, err := f.queries.ClaimDueWebhookDeliveries(f.ctx, domain.WebhookClaim{Limit: 10, Lease: time.Minute})
		require.NoError(t, err)
		require.Len(t, claimed, len(runs))

		for _, d := range claimed {
			var body struct {
				Seq       int64  `json:"seq"`
				Timestamp string `json:"timestamp"`
			}
			require.NoError(t, json.Unmarshal(d.Payload, &body))
			want := fmt.Sprintf(`{"seq": %d, "kind": "job", "type": "run.canceled", "error": "", "job_id": %[2]q, "result": null, "run_id": %[3]q, `+
				`"status": "canceled", "target": {"id": %[2]q, "kind": "job", "version_id": %[4]q}, "attempt": 1, "version": 1, "event_id": %[5]q, "timestamp": %[6]q, "project_id": %[7]q}`,
				body.Seq, f.job.ID, d.RunID, f.job.VersionID, domain.PublicEventID(d.EventID), body.Timestamp, f.project)
			assert.Equal(t, want, string(d.Payload))
		}
	})
}

func TestEventVersionColumn(t *testing.T) {
	versionSQL := func(t *testing.T, direction string) string {
		t.Helper()
		files, err := migrations.FS.ReadDir(".")
		require.NoError(t, err)
		file, found := lo.Find(files, func(e fs.DirEntry) bool {
			return len(e.Name()) > 7 && e.Name()[7:] == "event_outbox_version."+direction+".sql"
		})
		require.True(t, found)
		sql, err := migrations.FS.ReadFile(file.Name())
		require.NoError(t, err)
		return string(sql)
	}
	errRollback := errors.New("leave the schema as it was")

	t.Run("EVT-121 the migration gives every partition and every row there is version 1", func(t *testing.T) {
		f := newOutboxFixture(t)
		err := pgx.BeginFunc(f.ctx, eventsDB.Pool, func(tx pgx.Tx) error {
			_, err := tx.Exec(f.ctx, versionSQL(t, "down"))
			require.NoError(t, err)
			// One row in a day partition and one in the default partition, as the release before wrote them.
			for _, id := range []string{uuid.Must(uuid.NewV7()).String(), "ffffffff-0000-7000-8000-000000000001"} {
				_, err = tx.Exec(f.ctx, `INSERT INTO event_outbox (id, project_id, topic, aggregate_type, aggregate_id, payload)
					VALUES ($1, $2, 'run.created', 'run', 'old', '{}')`, id, f.project)
				require.NoError(t, err)
			}
			_, err = tx.Exec(f.ctx, versionSQL(t, "up"))
			require.NoError(t, err)

			var rows, partitions, without int
			require.NoError(t, tx.QueryRow(f.ctx, `SELECT count(*), count(DISTINCT tableoid) FROM event_outbox
				WHERE aggregate_id = 'old' AND version = 1`).Scan(&rows, &partitions))
			assert.Equal(t, 2, rows)
			assert.Equal(t, 2, partitions)
			require.NoError(t, tx.QueryRow(f.ctx, `SELECT count(*) FROM pg_inherits i
				WHERE i.inhparent = 'event_outbox'::regclass AND NOT EXISTS (
					SELECT 1 FROM pg_attribute a JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
					WHERE a.attrelid = i.inhrelid AND a.attname = 'version' AND a.attnotnull
					  AND pg_get_expr(d.adbin, d.adrelid) = '1')`).Scan(&without))
			assert.Zero(t, without, "partitions without the column and its default")
			return errRollback
		})
		require.ErrorIs(t, err, errRollback)
	})

	t.Run("EVT-121 a partition made later takes the version of its parent", func(t *testing.T) {
		f := newOutboxFixture(t)
		day := time.Date(2098, 5, 6, 0, 0, 0, 0, time.UTC)
		system := store.NewSystemScope("test")
		require.NoError(t, f.queries.EnsureOutboxPartitions(f.ctx, system, day, 0))
		t.Cleanup(func() { _, _ = eventsDB.Pool.Exec(context.Background(), `DROP TABLE IF EXISTS event_outbox_p20980506`) })
		id := domain.RetentionCutoffID(day.Add(time.Hour)).String()
		f.exec(t, `INSERT INTO event_outbox (id, project_id, topic, aggregate_type, aggregate_id, payload)
			VALUES ($1, $2, 'run.created', 'run', 'later', '{}')`, id, f.project)

		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_outbox_p20980506 WHERE id = $1 AND version = 1`, id))
		require.NoError(t, f.queries.WithTxQueries(f.ctx, func(q *store.Queries) error {
			pending, err := q.ListPendingOutboxEvents(f.ctx, system, 10)
			require.NoError(t, err)
			require.Len(t, pending, 1)
			assert.Equal(t, 1, pending[0].Version)
			return nil
		}))
	})
}

func TestRelayFeedsADrainTheEvent(t *testing.T) {
	t.Run("EVT-121 a drained line reads the id, number and version of the event that ended the run", func(t *testing.T) {
		f := newOutboxFixture(t)
		drain := &domain.LogDrain{
			ID: domain.NewIDString(), ProjectID: f.project, Name: "siem", DrainType: "http",
			EndpointURL: "https://logs.example.com", AuthType: "none", Enabled: true,
		}
		require.NoError(t, f.queries.CreateLogDrain(f.ctx, drain))
		run := f.finishedRun(t, f.job)
		relay, _ := f.relay(t)
		require.NoError(t, relay.Drain(f.ctx))
		var (
			eventID string
			seq     int64
		)
		require.NoError(t, eventsDB.Pool.QueryRow(f.ctx, `SELECT id::text, seq FROM event_outbox
			WHERE topic = 'run.state_changed' AND aggregate_id = $1`, run.ID).Scan(&eventID, &seq))
		system := store.NewSystemScope("test")
		read := func() []domain.LogDrainEvent {
			claims, err := f.queries.ClaimLogDrains(f.ctx, system, 10, 10, time.Minute, 7*24*time.Hour)
			require.NoError(t, err)
			require.Len(t, claims, 1)
			lines, err := f.queries.ListLogDrainBatch(f.ctx, system, claims[0], 10)
			require.NoError(t, err)
			require.NotEmpty(t, lines)
			return lines
		}

		// The outbox row goes after a day and the feed row after seven.
		f.clearOutbox(t)
		for _, line := range read() {
			assert.Equal(t, eventID, line.EventID)
			assert.Equal(t, seq, line.EventSeq)
			assert.Equal(t, 1, line.EventVersion)
		}

		// As an instance of the release before fed it.
		f.exec(t, `UPDATE log_drain_feed SET event_id = NULL, event_seq = NULL`)
		f.exec(t, `UPDATE log_drain_cursors SET lease_owner = NULL, lease_until = NULL`)
		for _, line := range read() {
			assert.Empty(t, line.EventID)
			assert.Zero(t, line.EventSeq)
			assert.Equal(t, 1, line.EventVersion)
		}
	})
}
