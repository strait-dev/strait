//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestOutboxSinkStatements(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	system := store.NewSystemScope("test")

	project := testutil.ID("outbox-sinks-" + newID())
	other := testutil.ID("outbox-sinks-other-" + newID())

	subscribe := func(projectID string, active bool) *domain.WebhookSubscription {
		sub := &domain.WebhookSubscription{
			ProjectID: projectID, WebhookURL: "https://example.com/" + newID(), EventTypes: []string{"run.completed"},
			Secret: "secret", Active: true,
		}
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub))
		if !active {
			_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_subscriptions SET active = FALSE WHERE id = $1`, sub.ID)
			require.NoError(t, err)
		}
		return sub
	}
	channel := func(projectID string, enabled bool) *domain.NotificationChannel {
		ch := &domain.NotificationChannel{
			ProjectID: projectID, ChannelType: domain.ChannelTypeWebhook, Name: "channel-" + newID(),
			Config: []byte(`{"url":"https://example.com/notify"}`), Enabled: enabled,
		}
		require.NoError(t, q.CreateNotificationChannel(ctx, ch))
		return ch
	}
	sub := subscribe(project, true)
	subscribe(project, false)
	subscribe(other, true)
	ch := channel(project, true)
	channel(project, false)
	channel(other, true)

	job := mustCreateJob(t, ctx, q, project)
	run := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, run))
	_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET result = '{"n":1}', error = 'boom' WHERE id = $1`, run.ID)
	require.NoError(t, err)

	count := func(t *testing.T, query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}
	delivery := func(eventType, key string, changedAt time.Time) store.OutboxWebhookDelivery {
		due := time.Now()
		return store.OutboxWebhookDelivery{
			Delivery: domain.WebhookDelivery{
				SubscriptionID: sub.ID, RunID: run.ID, JobID: job.ID, ProjectID: project, WebhookURL: sub.WebhookURL,
				RetryPolicy: domain.WebhookRetryPolicyExponential, Status: domain.WebhookStatusPending, MaxAttempts: 3,
				NextRetryAt: &due, Payload: json.RawMessage(`{"type":"` + eventType + `"}`), DedupeKey: key,
			},
			EventType: eventType,
			ChangedAt: changedAt,
		}
	}

	t.Run("EVT-038 EVT-249 targets are the live ones of the projects asked for", func(t *testing.T) {
		targets, err := q.ListOutboxSinkTargets(ctx, system, []string{project})
		require.NoError(t, err)

		assert.Equal(t, []store.OutboxWebhookTarget{{
			ID: sub.ID, ProjectID: project, URL: sub.WebhookURL, EventTypes: []string{"run.completed"},
		}}, targets.Webhooks)
		assert.Equal(t, []store.OutboxChannelTarget{{ID: ch.ID, ProjectID: project, Type: ch.ChannelType}}, targets.Channels)
	})

	t.Run("EVT-209 webhook deliveries of a taken dedupe key are skipped", func(t *testing.T) {
		changed := time.Now().Add(-time.Hour)
		rows := []store.OutboxWebhookDelivery{
			delivery("run.completed", "event:a:"+sub.ID, changed),
			delivery("run.completed", "event:a:"+sub.ID, changed),
		}
		require.NoError(t, q.CreateOutboxWebhookDeliveries(ctx, system, rows))
		require.NoError(t, q.CreateOutboxWebhookDeliveries(ctx, system, rows[:1]))

		assert.Equal(t, 1, count(t, `
			SELECT count(*) FROM webhook_deliveries
			WHERE dedupe_key = $1 AND project_id = $2 AND run_id = $3 AND job_id = $4 AND subscription_id = $5
			  AND status = 'pending' AND attempts = 0 AND max_attempts = 3 AND next_retry_at IS NOT NULL
			  AND payload_size_bytes = octet_length(payload::text) AND webhook_retry_policy = $6`,
			"event:a:"+sub.ID, project, run.ID, job.ID, sub.ID, domain.WebhookRetryPolicyExponential))
	})

	t.Run("EVT-027 a delivery written with the state change is not written again", func(t *testing.T) {
		var changed time.Time
		require.NoError(t, q.WithTxQueries(ctx, func(tx *store.Queries) error {
			written := delivery("run.failed", "", time.Time{}).Delivery
			if err := tx.CreateWebhookDelivery(ctx, &written); err != nil {
				return err
			}
			changed = written.CreatedAt
			return nil
		}))

		require.NoError(t, q.CreateOutboxWebhookDeliveries(ctx, system, []store.OutboxWebhookDelivery{
			delivery("run.failed", "event:b:"+sub.ID, changed),
			delivery("run.canceled", "event:c:"+sub.ID, changed),
		}))

		assert.Equal(t, 1, count(t, `SELECT count(*) FROM webhook_deliveries WHERE run_id = $1 AND payload->>'type' = 'run.failed'`, run.ID))
		assert.Equal(t, 1, count(t, `SELECT count(*) FROM webhook_deliveries WHERE run_id = $1 AND payload->>'type' = 'run.canceled'`, run.ID))
	})

	t.Run("EVT-179 EVT-209 notification deliveries of a taken dedupe key are skipped", func(t *testing.T) {
		due := time.Now()
		row := domain.NotificationDelivery{
			ChannelID: ch.ID, ProjectID: project, EventType: "run.completed", Payload: json.RawMessage(`{"run_id":"x"}`),
			Status: "pending", MaxAttempts: 5, NextRetryAt: &due, DedupeKey: "event:a:" + ch.ID,
		}
		require.NoError(t, q.CreateOutboxNotificationDeliveries(ctx, system, []domain.NotificationDelivery{row, row}))
		require.NoError(t, q.CreateOutboxNotificationDeliveries(ctx, system, []domain.NotificationDelivery{row}))

		assert.Equal(t, 1, count(t, `
			SELECT count(*) FROM notification_deliveries
			WHERE dedupe_key = $1 AND project_id = $2 AND channel_id = $3 AND status = 'pending' AND max_attempts = 5`,
			"event:a:"+ch.ID, project, ch.ID))
	})

	t.Run("EVT-027 a result is read only for the runs asked for", func(t *testing.T) {
		without, err := q.ListOutboxRunDetails(ctx, system, []string{run.ID}, nil, false)
		require.NoError(t, err)
		assert.Nil(t, without[run.ID].Result)
		assert.Equal(t, "boom", without[run.ID].Error)

		with, err := q.ListOutboxRunDetails(ctx, system, []string{run.ID}, []string{run.ID, "not-a-uuid"}, false)
		require.NoError(t, err)
		assert.JSONEq(t, `{"n":1}`, string(with[run.ID].Result))
	})

	t.Run("DB-024 the statements refuse a missing scope", func(t *testing.T) {
		var missing store.SystemScope
		_, err := q.ListOutboxSinkTargets(ctx, missing, []string{project})
		require.ErrorIs(t, err, store.ErrMissingScope)
		require.ErrorIs(t, q.CreateOutboxWebhookDeliveries(ctx, missing, nil), store.ErrMissingScope)
		assert.ErrorIs(t, q.CreateOutboxNotificationDeliveries(ctx, missing, nil), store.ErrMissingScope)
	})
}

// A relay that is behind writes the deliveries of a project that has many newer
// ones. The search for the delivery of an event wait must not read those for each
// delivery of a run.
func TestOutboxWebhookDeliveriesReadNoNewerDeliveries(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	project := testutil.ID("outbox-newer-" + newID())
	job := mustCreateJob(t, ctx, q, project)
	sub := &domain.WebhookSubscription{
		ProjectID: project, WebhookURL: "https://example.com/hook", EventTypes: []string{"run.completed"}, Secret: "secret", Active: true,
	}
	require.NoError(t, q.CreateWebhookSubscription(ctx, sub))

	const newer, written = 1000, 50
	due, changed := time.Now(), time.Now().Add(-time.Hour)
	deliveries := func(n int, name string) []store.OutboxWebhookDelivery {
		rows := make([]store.OutboxWebhookDelivery, n)
		for i := range rows {
			rows[i] = store.OutboxWebhookDelivery{
				Delivery: domain.WebhookDelivery{
					SubscriptionID: sub.ID, RunID: newID(), JobID: job.ID, ProjectID: project, WebhookURL: sub.WebhookURL,
					RetryPolicy: domain.WebhookRetryPolicyExponential, Status: domain.WebhookStatusPending, MaxAttempts: 3,
					NextRetryAt: &due, Payload: json.RawMessage(`{"type":"run.completed"}`), DedupeKey: name + strconv.Itoa(i),
				},
				EventType: "run.completed",
				ChangedAt: changed.Add(time.Duration(i) * time.Microsecond),
			}
		}
		return rows
	}
	system := store.NewSystemScope("test")
	require.NoError(t, q.CreateOutboxWebhookDeliveries(ctx, system, deliveries(newer, "newer:")))

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	rowsRead := func() (n int) {
		t.Helper()
		require.NoError(t, tx.QueryRow(ctx, `SELECT seq_tup_read + COALESCE(idx_tup_fetch, 0)
			FROM pg_stat_xact_user_tables WHERE relname = 'webhook_deliveries'`).Scan(&n))
		return n
	}
	before := rowsRead()
	require.NoError(t, store.New(tx).CreateOutboxWebhookDeliveries(ctx, system, deliveries(written, "event:")))
	read := rowsRead() - before

	var inserted int
	require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM webhook_deliveries WHERE dedupe_key LIKE 'event:%'`).Scan(&inserted))
	assert.Equal(t, written, inserted)
	assert.Less(t, read, newer, "EVT-240 rows read to write %d deliveries", written)
}
