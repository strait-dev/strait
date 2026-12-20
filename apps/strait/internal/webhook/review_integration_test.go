//go:build integration

package webhook_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func (l *lifecycle) setReview(enabled bool) {
	l.t.Helper()
	changed, err := l.st.SetWebhookURLReview(context.Background(), l.scope, enabled, "user:admin")
	require.NoError(l.t, err)
	require.True(l.t, changed)
}

// moveTo points the subscription at a new URL of the same endpoint, as a delete and a create do.
func (l *lifecycle) moveTo(path string) {
	l.t.Helper()
	ctx := context.Background()
	require.NoError(l.t, l.st.DeleteWebhookSubscription(ctx, l.scope, l.sub.ID))
	l.sub = &domain.WebhookSubscription{
		ProjectID: l.sub.ProjectID, WebhookURL: l.end.URL + path, EventTypes: l.sub.EventTypes, Secret: lifecycleSecret, Active: true,
	}
	require.NoError(l.t, l.st.CreateWebhookSubscription(ctx, l.sub))
}

func (l *lifecycle) review() *domain.WebhookURLReview {
	l.t.Helper()
	review, err := l.st.GetWebhookURLReview(context.Background(), l.scope)
	require.NoError(l.t, err)
	return review
}

func (l *lifecycle) assertWaits(id string) {
	l.t.Helper()
	d := l.delivery(id)
	assert.Equal(l.t, domain.WebhookStatusPending, d.Status)
	assert.Equal(l.t, domain.WebhookWaitingForURLApproval, d.WaitingFor)
	assert.Zero(l.t, d.Attempts)
}

func TestWebhookURLReview(t *testing.T) {
	ctx := context.Background()

	t.Run("EVT-149 the review is off by default", func(t *testing.T) {
		l := newLifecycle(t)
		l.answer()
		l.work()
		assert.False(t, l.review().Enabled)
		l.awaitStatus(l.queue(), domain.WebhookStatusDelivered)
	})

	t.Run("EVT-149 a new URL waits for the approval and an old one does not", func(t *testing.T) {
		l := newLifecycle(t)
		l.answer()
		l.work()
		l.setReview(true)
		l.awaitStatus(l.queue(), domain.WebhookStatusDelivered)

		l.moveTo("/changed")
		first, second := l.queue(), l.queue()
		l.st.awaitPasses(t, 5)
		l.assertWaits(first)
		l.assertWaits(second)
		assert.Len(t, l.end.received(), 1)

		review := l.review()
		require.Len(t, review.Waiting, 1)
		assert.Equal(t, l.sub.WebhookURL, review.Waiting[0].WebhookURL)
		assert.EqualValues(t, 2, review.Waiting[0].Deliveries)
		assert.Equal(t, first, review.Waiting[0].OldestDeliveryID)

		approved, err := l.st.ApproveWebhookURL(ctx, l.scope, review.Waiting[0].ID, "user:admin")
		require.NoError(t, err)
		assert.Equal(t, l.sub.WebhookURL, approved.WebhookURL)
		for _, id := range []string{first, second, l.queue()} {
			assert.Equal(t, 1, l.awaitStatus(id, domain.WebhookStatusDelivered).Attempts)
		}
		assert.Empty(t, l.review().Waiting)
	})

	t.Run("EVT-149 turning the review off lets what waits go", func(t *testing.T) {
		l := newLifecycle(t)
		l.answer()
		l.setReview(true)
		l.moveTo("/changed")
		id := l.queue()
		l.assertWaits(id)
		l.setReview(false)
		l.work()
		l.awaitStatus(id, domain.WebhookStatusDelivered)

		l.setReview(true)
		assert.Equal(t, domain.WebhookStatusPending, l.delivery(l.queue()).Status, "the URL in use is approved again")
		assert.Empty(t, l.review().Waiting)
	})

	t.Run("EVT-149 a retry and a replay to a URL nobody approved wait too", func(t *testing.T) {
		l := newLifecycle(t)
		l.setReview(true)
		l.moveTo("/changed")
		dead := l.queue()
		_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_deliveries SET status = 'dead', waiting_for = NULL WHERE id = $1`, dead)
		require.NoError(t, err)

		replayed, err := l.st.ReplayWebhookDeliveryScoped(ctx, l.scope, dead)
		require.NoError(t, err)
		assert.Equal(t, domain.WebhookWaitingForURLApproval, replayed.WaitingFor)
		retried, err := l.st.RetryWebhookDeliveryScoped(ctx, l.scope, dead)
		require.NoError(t, err)
		assert.Equal(t, domain.WebhookWaitingForURLApproval, retried.WaitingFor)
		l.assertWaits(dead)
		l.assertWaits(replayed.ID)
	})

	t.Run("EVT-149 the repair of stuck deliveries and the retention leave a waiting one", func(t *testing.T) {
		l := newLifecycle(t)
		l.setReview(true)
		l.moveTo("/changed")
		id := l.queue()
		_, err := testDB.Pool.Exec(ctx, `UPDATE webhook_deliveries SET created_at = now() - interval '1 year', updated_at = now() - interval '1 year' WHERE id = $1`, id)
		require.NoError(t, err)
		_, err = l.st.ResetStuckWebhookDeliveries(ctx)
		require.NoError(t, err)
		_, err = l.st.DeleteOldWebhookDeliveries(ctx, time.Now().UTC(), 10)
		require.NoError(t, err)
		l.assertWaits(id)
	})
}

// Every place where a customer sets a webhook URL counts as in use when the review is turned on, and
// a URL set there later waits.
func TestWebhookURLReview_EverySource(t *testing.T) {
	ctx := context.Background()
	l := newLifecycle(t)
	projectID := l.scope.ProjectID()

	job := testutil.MustCreateJob(t, ctx, l.st.Queries, &testutil.JobOpts{ProjectID: &projectID, WebhookURL: new("https://job.example.com/hook")})
	run := testutil.MustCreateRun(t, ctx, l.st.Queries, job, nil)
	wait := func(url string) *domain.EventTrigger {
		w := &domain.EventTrigger{
			ID: newID(), EventKey: "key-" + newID(), ProjectID: projectID, SourceType: domain.EventSourceJobRun, JobRunID: run.ID,
			Status: domain.EventTriggerStatusWaiting, RequestedAt: time.Now().UTC(), ExpiresAt: time.Now().UTC().Add(time.Hour),
			TimeoutSecs: 3600, NotifyURL: url, NotifyStatus: "pending",
		}
		require.NoError(t, l.st.CreateEventTrigger(ctx, w))
		return w
	}
	wait("https://wait.example.com/hook")
	require.NoError(t, l.st.CreatePipeline(ctx, &domain.Pipeline{ProjectID: projectID, Name: "p", Slug: "p", Enabled: true}, domain.PipelineStep{
		StepRef: "s", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "k", EventNotifyURL: "https://step.example.com/hook",
	}))

	needsApproval := func(url string) (needs bool) {
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT webhook_url_needs_approval($1, $2)`, projectID, url).Scan(&needs))
		return needs
	}
	l.setReview(true)

	for source, url := range map[string]string{
		"subscription": l.sub.WebhookURL, "job": "https://job.example.com/hook",
		"wait": "https://wait.example.com/hook", "pipeline step": "https://step.example.com/hook",
	} {
		t.Run("EVT-149 the URL of a "+source+" in use is approved when the review starts", func(t *testing.T) {
			assert.False(t, needsApproval(url))
			assert.True(t, needsApproval(url+"?changed"))
		})
	}

	t.Run("EVT-149 a delivery of each source waits when its URL is new", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET webhook_url = 'https://job.example.com/changed' WHERE id = $1`, job.ID)
		require.NoError(t, err)
		require.NoError(t, l.st.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateCanceled, nil))
		var ofJob string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT id::text FROM webhook_deliveries WHERE run_id = $1 AND job_id = $2`, run.ID, job.ID).Scan(&ofJob))
		l.assertWaits(ofJob)

		w := wait("https://wait.example.com/changed")
		ofWait := &domain.WebhookDelivery{
			EventTriggerID: w.ID, WebhookURL: w.NotifyURL, Status: domain.WebhookStatusPending, MaxAttempts: 3,
			NextRetryAt: new(time.Now().UTC()), Payload: json.RawMessage(`{}`),
		}
		require.NoError(t, l.st.CreateWebhookDelivery(ctx, ofWait))
		l.assertWaits(ofWait.ID)

		urls := lo.Map(l.review().Waiting, func(u domain.WaitingWebhookURL, _ int) string { return u.WebhookURL })
		assert.ElementsMatch(t, []string{"https://job.example.com/changed", w.NotifyURL}, urls)
		claimed, err := l.st.Queries.ClaimDueWebhookDeliveries(ctx, domain.WebhookClaim{Limit: 10, PerHost: 10})
		require.NoError(t, err)
		assert.Empty(t, claimed)
	})
}
