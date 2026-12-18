//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// purgeFixture is a project deleted long enough ago for the purge to take, with
// the rows the claims lease.
type purgeFixture struct {
	t         *testing.T
	q         *store.Queries
	projectID string
	scope     store.ProjectScope
	job       *domain.Job
	run       *domain.JobRun
}

func newPurgeFixture(t *testing.T) *purgeFixture {
	t.Helper()
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	projectID := testutil.ID("project-purge-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-purge-order", Name: "purge-order"}))
	job := testutil.MustCreateJob(t, ctx, q, &testutil.JobOpts{ProjectID: &projectID, WebhookURL: new("https://example.com/hook")})
	run := testutil.MustCreateRun(t, ctx, q, job, nil)
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	return &purgeFixture{t: t, q: q, projectID: projectID, scope: scope, job: job, run: run}
}

// softDelete marks the project deleted long ago, so a purge batch takes it.
func (f *purgeFixture) softDelete() {
	f.t.Helper()
	_, err := testDB.Pool.Exec(context.Background(),
		`UPDATE projects SET deleted_at = now() - interval '1 year' WHERE id = $1`, f.projectID)
	require.NoError(f.t, err)
}

func (f *purgeFixture) webhookDeliveries(n int) []string {
	f.t.Helper()
	ids := make([]string, n)
	for i := range n {
		at := time.Now().UTC().Add(-time.Duration(n-i) * time.Second)
		d := &domain.WebhookDelivery{
			RunID: f.run.ID, JobID: f.job.ID, WebhookURL: "https://purge.example.com/hook",
			Status: domain.WebhookStatusPending, MaxAttempts: 5, NextRetryAt: &at,
		}
		require.NoError(f.t, f.q.CreateWebhookDelivery(context.Background(), d))
		ids[i] = d.ID
	}
	return ids
}

func (f *purgeFixture) notificationDeliveries(n int) []string {
	f.t.Helper()
	ctx := context.Background()
	ch := &domain.NotificationChannel{
		ProjectID: f.projectID, ChannelType: domain.ChannelTypeWebhook, Name: "ch", Config: []byte(`{}`), Enabled: true,
	}
	require.NoError(f.t, f.q.CreateNotificationChannel(ctx, ch))
	ids := make([]string, n)
	for i := range n {
		d := &domain.NotificationDelivery{
			ChannelID: ch.ID, ProjectID: f.projectID, EventType: domain.NotificationEventApprovalRequested,
			Payload: json.RawMessage(`{}`), Status: "pending", MaxAttempts: 3,
		}
		require.NoError(f.t, f.q.CreateNotificationDelivery(ctx, d))
		ids[i] = d.ID
	}
	return ids
}

// purge runs batches of up to limit rows until the project is gone.
func (f *purgeFixture) purge(limit int) error {
	for range 10_000 {
		batch, err := f.q.PurgeProjectBatch(context.Background(), f.scope, time.Now().UTC(), limit)
		if err != nil {
			return err
		}
		if batch.Done {
			return nil
		}
	}
	return errors.New("the purge did not finish")
}

func (f *purgeFixture) deadlocks() int {
	f.t.Helper()
	return f.count(`SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()`)
}

func (f *purgeFixture) count(query string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, testDB.Pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

func TestPurgeProjectBatch_BesideClaims(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-132 a purge takes the rows of a claim in id order and does not deadlock with a claim holding the lower one", func(t *testing.T) {
		f := newPurgeFixture(t)
		ids := f.webhookDeliveries(2)
		const low, high = "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-0000000000ff"
		// The higher id is written first, so a delete that walks the heap
		// meets the higher id before the lower one.
		for i, id := range []string{high, low} {
			_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_deliveries SET id = $2 WHERE id = $1`, ids[i], id)
			require.NoError(t, err)
		}
		var heap []string
		rows, err := testDB.Pool.Query(ctx, `SELECT id::text FROM webhook_deliveries ORDER BY ctid`)
		require.NoError(t, err)
		for rows.Next() {
			var id string
			require.NoError(t, rows.Scan(&id))
			heap = append(heap, id)
		}
		rows.Close()
		require.Equal(t, []string{high, low}, heap, "the rows must sit in the heap higher id first for this test to mean anything")
		f.softDelete()

		// A claim holds the lower row and goes on to the higher one.
		claim, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = claim.Rollback(ctx) })
		_, err = claim.Exec(ctx, `SELECT 1 FROM webhook_deliveries WHERE id = $1 FOR UPDATE`, low)
		require.NoError(t, err)

		deadlocksBefore := f.deadlocks()
		purged := make(chan error, 1)
		go func() { purged <- f.purge(1000) }()

		require.Eventually(t, func() bool {
			return f.count(`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`) > 0
		}, 10*time.Second, 20*time.Millisecond, "the purge never waited for the row the claim holds")

		_, err = claim.Exec(ctx, `SELECT 1 FROM webhook_deliveries WHERE id = $1 FOR UPDATE`, high)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
			require.NotEqual(t, "40P01", pgErr.Code, "the claim and the purge waited on each other")
		}
		require.NoError(t, err)
		require.NoError(t, claim.Commit(ctx))

		select {
		case err := <-purged:
			require.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Fatal("the purge stayed blocked after the claim committed")
		}
		assert.Zero(t, f.count(`SELECT count(*) FROM webhook_deliveries WHERE project_id = $1`, f.projectID))
		// The purge retries a batch that loses a deadlock, so only the server's
		// count shows that none was found.
		assert.Equal(t, deadlocksBefore, f.deadlocks(), "the claim and the purge deadlocked and one was aborted")
	})

	t.Run("EVT-132 a purge running beside nodes that claim and settle fails no statement and sends no delivery twice", func(t *testing.T) {
		f := newPurgeFixture(t)
		webhooks := f.webhookDeliveries(120)
		notifications := f.notificationDeliveries(120)
		f.softDelete()

		deadlocksBefore := f.deadlocks()
		var (
			nodes   = tasks.New(t)
			stop    atomic.Bool
			settled sends
		)
		webhookNode := func() {
			for !stop.Load() {
				got, err := f.q.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 9, PerHost: 9})
				if err != nil {
					t.Errorf("unexpected error: %v", err)
					return
				}
				now := time.Now().UTC()
				batch := lo.Map(got, func(d domain.WebhookDelivery, _ int) *domain.WebhookDelivery {
					d.Status, d.Attempts, d.DeliveredAt = domain.WebhookStatusDelivered, d.Attempts+1, &now
					return &d
				})
				written, err := f.q.UpdateClaimedWebhookDeliveries(ctx, batch)
				require.NoError(t, err)
				settled.add(written...)
			}
		}
		notificationNode := func() {
			for !stop.Load() {
				got, err := f.q.ClaimPendingNotificationDeliveries(ctx, store.NotificationRoom{Total: 9}, time.Minute)
				if err != nil {
					t.Errorf("unexpected error: %v", err)
					return
				}
				for _, d := range got {
					now := time.Now().UTC()
					d.Status, d.Attempts, d.DeliveredAt = "delivered", d.Attempts+1, &now
					ok, err := f.q.UpdateClaimedNotificationDelivery(ctx, &d)
					require.NoError(t, err)
					if ok {
						settled.add(d.ID)
					}
				}
			}
		}
		for range 2 {
			nodes.Go(webhookNode)
			nodes.Go(notificationNode)
		}

		// Small batches, so the purge meets the claims many times.
		require.NoError(t, f.purge(25))
		stop.Store(true)
		nodes.Wait()

		for _, id := range append(webhooks, notifications...) {
			assert.LessOrEqual(t, settled.n[id], 1, "a delivery was settled %d times: %s", settled.n[id], id)
		}
		assert.Zero(t, f.count(`SELECT count(*) FROM webhook_deliveries WHERE project_id = $1`, f.projectID))
		assert.Zero(t, f.count(`SELECT count(*) FROM notification_deliveries WHERE project_id = $1`, f.projectID))
		assert.Equal(t, deadlocksBefore, f.deadlocks(), "a statement was aborted as the loser of a deadlock")
	})
}
