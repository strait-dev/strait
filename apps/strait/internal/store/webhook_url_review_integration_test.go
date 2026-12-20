//go:build integration

package store_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

const reviewedURL = "https://new.example.com/hook?token=secret"

// reviewFixture is a project that reviews new webhook URLs and has one subscription made since.
type reviewFixture struct {
	t     *testing.T
	q     *store.Queries
	scope store.ProjectScope
	sub   *domain.WebhookSubscription
}

func newReviewFixture(t *testing.T) *reviewFixture {
	t.Helper()
	q := mustStore(t)
	mustClean(t, context.Background())
	f := &reviewFixture{t: t, q: q, scope: scopedProject(newID())}
	changed, err := q.SetWebhookURLReview(context.Background(), f.scope, true, "user:admin")
	require.NoError(t, err)
	require.True(t, changed)
	f.sub = subscribe(t, q, f.scope.ProjectID(), reviewedURL)
	return f
}

// waiting returns the URLs that wait for an approval.
func (f *reviewFixture) waiting() []domain.WaitingWebhookURL {
	f.t.Helper()
	review, err := f.q.GetWebhookURLReview(context.Background(), f.scope)
	require.NoError(f.t, err)
	return review.Waiting
}

// begin opens a transaction that the test ends by hand.
func (f *reviewFixture) begin() pgx.Tx {
	f.t.Helper()
	tx, err := testDB.Pool.Begin(context.Background())
	require.NoError(f.t, err)
	f.t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

// awaitLockWait returns once some statement of this database waits for a lock.
func awaitLockWait(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		var n int
		err := testDB.Pool.QueryRow(context.Background(), `
			SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&n)
		return err == nil && n > 0
	}, 10*time.Second, 10*time.Millisecond)
}

var (
	parked = deliveryFacts{Status: domain.WebhookStatusPending, WaitingFor: domain.WebhookWaitingForURLApproval}
	ready  = deliveryFacts{Status: domain.WebhookStatusPending, Due: true}
)

func TestWebhookURLReview_Races(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-149 an approval releases a delivery that was being written", func(t *testing.T) {
		f := newReviewFixture(t)
		first := queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
		require.Equal(t, parked, factsOf(t, first))
		url := f.waiting()[0]

		writer := f.begin()
		second := queueFor(t, store.New(writer), f.sub, domain.WebhookStatusPending)
		wg := tasks.New(t)
		approved := make(chan error, 1)
		wg.Go(func() {
			_, err := f.q.ApproveWebhookURL(ctx, f.scope, url.ID, "user:admin")
			approved <- err
		})
		select {
		case err := <-approved:
			require.Failf(t, "the approval did not wait for the writer", "error: %v", err)
		case <-time.After(200 * time.Millisecond):
		}
		require.NoError(t, writer.Commit(ctx))
		require.NoError(t, <-approved)
		wg.Wait()

		assert.Equal(t, ready, factsOf(t, first))
		assert.Equal(t, ready, factsOf(t, second))
		assert.Empty(t, f.waiting())
	})

	t.Run("EVT-149 a delivery written during an approval does not wait", func(t *testing.T) {
		f := newReviewFixture(t)
		queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
		url := f.waiting()[0]

		approval := f.begin()
		_, err := store.New(approval).ApproveWebhookURL(ctx, f.scope, url.ID, "user:admin")
		require.NoError(t, err)
		wg := tasks.New(t)
		written := make(chan error, 1)
		late := &domain.WebhookDelivery{
			SubscriptionID: f.sub.ID, WebhookURL: f.sub.WebhookURL, Status: domain.WebhookStatusPending,
			MaxAttempts: 5, NextRetryAt: new(time.Now().UTC()),
		}
		wg.Go(func() { written <- f.q.CreateWebhookDelivery(ctx, late) })
		awaitLockWait(t)
		require.NoError(t, approval.Commit(ctx))
		require.NoError(t, <-written)
		wg.Wait()

		assert.Equal(t, ready, factsOf(t, late.ID))
	})

	t.Run("EVT-088 EVT-149 an approval that loses to the delete sends nothing", func(t *testing.T) {
		f := newReviewFixture(t)
		id := queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
		url := f.waiting()[0]

		deletion := f.begin()
		require.NoError(t, store.New(deletion).DeleteWebhookSubscription(ctx, f.scope, f.sub.ID))
		wg := tasks.New(t)
		approved := make(chan error, 1)
		wg.Go(func() {
			_, err := f.q.ApproveWebhookURL(ctx, f.scope, url.ID, "user:admin")
			approved <- err
		})
		awaitLockWait(t)
		require.NoError(t, deletion.Commit(ctx))
		require.NoError(t, <-approved)
		wg.Wait()

		assert.Equal(t, deliveryFacts{Status: domain.WebhookStatusCanceled}, factsOf(t, id))
		_, err := f.q.ApproveWebhookURL(ctx, f.scope, url.ID, "user:admin")
		require.ErrorIs(t, err, store.ErrWebhookURLNotWaiting)
	})

	t.Run("EVT-088 EVT-149 a delete that comes after the approval cancels what it released", func(t *testing.T) {
		f := newReviewFixture(t)
		id := queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
		url := f.waiting()[0]

		approval := f.begin()
		_, err := store.New(approval).ApproveWebhookURL(ctx, f.scope, url.ID, "user:admin")
		require.NoError(t, err)
		wg := tasks.New(t)
		deleted := make(chan error, 1)
		wg.Go(func() { deleted <- f.q.DeleteWebhookSubscription(ctx, f.scope, f.sub.ID) })
		awaitLockWait(t)
		require.NoError(t, approval.Commit(ctx))
		require.NoError(t, <-deleted)
		wg.Wait()

		assert.Equal(t, deliveryFacts{Status: domain.WebhookStatusCanceled}, factsOf(t, id))
	})
}

func TestWebhookURLReview_StaysInItsProject(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-149 a project approves only its own waiting URLs", func(t *testing.T) {
		f := newReviewFixture(t)
		id := queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
		url := f.waiting()[0]
		other := scopedProject(newID())
		_, err := f.q.SetWebhookURLReview(ctx, other, true, "user:other")
		require.NoError(t, err)
		theirs := queueFor(t, f.q, subscribe(t, f.q, other.ProjectID(), reviewedURL), domain.WebhookStatusPending)

		for _, scope := range []store.ProjectScope{scopedProject(newID()), other} {
			_, err = f.q.ApproveWebhookURL(ctx, scope, url.ID, "user:other")
			require.ErrorIs(t, err, store.ErrWebhookURLNotWaiting)
		}
		review, err := f.q.GetWebhookURLReview(ctx, other)
		require.NoError(t, err)
		require.Len(t, review.Waiting, 1)
		assert.NotEqual(t, url.ID, review.Waiting[0].ID, "the same URL has another id in each project")
		_, err = f.q.ApproveWebhookURL(ctx, other, review.Waiting[0].ID, "user:other")
		require.NoError(t, err)

		assert.Equal(t, ready, factsOf(t, theirs))
		assert.Equal(t, parked, factsOf(t, id), "the same URL of another project still waits")
		_, err = f.q.SetWebhookURLReview(ctx, other, false, "user:other")
		require.NoError(t, err)
		assert.Equal(t, parked, factsOf(t, id))
	})
}

// A delivery that waits for an approval is in none of the indexes the claim reads.
func TestWebhookURLReview_ClaimIgnoresWaiting(t *testing.T) {
	ctx := context.Background()
	f := newReviewFixture(t)
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO webhook_deliveries (project_id, webhook_url, status, next_retry_at)
		SELECT $1, $2, 'pending', now() - interval '1 hour' FROM generate_series(1, 3000)`, f.scope.ProjectID(), reviewedURL)
	require.NoError(t, err)
	other := subscribe(t, f.q, newID(), "https://other.example.com/hook")
	due := queueFor(t, f.q, other, domain.WebhookStatusPending)
	_, err = testDB.Pool.Exec(ctx, `ANALYZE webhook_deliveries`)
	require.NoError(t, err)

	tx := f.begin()
	rowsRead := func() (n int) {
		require.NoError(t, tx.QueryRow(ctx, `SELECT seq_tup_read + COALESCE(idx_tup_fetch, 0)
			FROM pg_stat_xact_user_tables WHERE relname = 'webhook_deliveries'`).Scan(&n))
		return n
	}
	before := rowsRead()
	got, err := store.New(tx).ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 50, PerHost: 10})
	require.NoError(t, err)

	t.Run("EVT-149 a long waiting backlog is not read by the claim", func(t *testing.T) {
		assert.Equal(t, []string{due}, claimedIDs(got))
		assert.Less(t, rowsRead()-before, 20)
		waiting := f.waiting()
		require.Len(t, waiting, 1)
		assert.EqualValues(t, 3000, waiting[0].Deliveries)
		backlog, err := f.q.CountPendingWebhookDeliveries(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, 1, backlog)
	})
}

// Without the column nothing could find a parked delivery again, so the down migration sends it.
func TestWebhookURLReview_DownMigration(t *testing.T) {
	ctx := context.Background()
	t.Run("EVT-149 a rollback of the migration strands no waiting delivery", func(t *testing.T) {
		f := newReviewFixture(t)
		id := queueFor(t, f.q, f.sub, domain.WebhookStatusPending)
		require.Equal(t, parked, factsOf(t, id))
		down, err := os.ReadFile("../../migrations/000135_webhook_url_review.down.sql")
		require.NoError(t, err)

		tx := f.begin()
		_, err = tx.Exec(ctx, string(down))
		require.NoError(t, err)
		var due bool
		require.NoError(t, tx.QueryRow(ctx, `SELECT status = 'pending' AND next_retry_at IS NOT NULL FROM webhook_deliveries WHERE id = $1`, id).Scan(&due))
		assert.True(t, due)
	})
}

func isolationWebhookURLReview(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	_, err := q.SetWebhookURLReview(ctx, owner, true, "user:owner")
	require.NoError(t, err)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			review, err := q.GetWebhookURLReview(ctx, scope)
			return err == nil && review.Enabled, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			_, err := q.SetWebhookURLReview(ctx, scope, true, "user:other")
			return err
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			_, err := q.SetWebhookURLReview(ctx, scope, false, "user:other")
			return err
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}

// isolationWebhookURLApproval has the approval of a URL that was in use when the review started.
func isolationWebhookURLApproval(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	sub := subscribe(t, q, owner.ProjectID(), reviewedURL)
	row := isolationWebhookURLReview(t, ctx, q, owner)
	row.get = nil
	row.update = func(ctx context.Context, scope store.ProjectScope) error {
		if _, err := q.SetWebhookURLReview(ctx, scope, true, "user:other"); err != nil {
			return err
		}
		queueFor(t, q, subscribe(t, q, scope.ProjectID(), sub.WebhookURL), domain.WebhookStatusPending)
		review, err := q.GetWebhookURLReview(ctx, scope)
		if err != nil {
			return err
		}
		_, err = q.ApproveWebhookURL(ctx, scope, review.Waiting[0].ID, "user:other")
		return err
	}
	return row
}
