//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// The writes a request makes by an id it was given take the caller's scope. A
// scope of another project changes nothing, whatever the handler checked first.
func TestScopedWritesByIDHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	job := mustCreateJob(t, ctx, q, owner.ProjectID())

	rowText := func(t *testing.T, table, id string) string {
		t.Helper()
		var row string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COALESCE((SELECT to_jsonb(x)::text FROM `+table+` x WHERE id = $1), '')`, id).Scan(&row))
		return row
	}

	// refused runs a write under the other project and requires the row to be
	// exactly as it was.
	refused := func(t *testing.T, table, id string, notFound error, write func(store.ProjectScope) error) {
		t.Helper()
		before := rowText(t, table, id)
		require.NotEmpty(t, before)
		require.ErrorIs(t, write(other), notFound)
		assert.Equal(t, before, rowText(t, table, id))
	}

	t.Run("DB-009 delete an event subscription", func(t *testing.T) {
		source := &domain.EventSource{ProjectID: owner.ProjectID(), Name: "source-" + newID()}
		require.NoError(t, q.CreateEventSource(ctx, source))
		sub := &domain.EventSubscription{SourceID: source.ID, TargetType: "job", TargetID: job.ID, Enabled: true}
		require.NoError(t, q.CreateEventSubscription(ctx, sub))

		_, err := q.GetEventSubscription(ctx, other, sub.ID)
		require.ErrorIs(t, err, store.ErrEventSubscriptionNotFound, "DB-002 get from another project")
		listed, err := q.ListEventSubscriptionsBySource(ctx, other, source.ID)
		require.NoError(t, err)
		assert.Empty(t, listed, "DB-002 list from another project")
		got, err := q.GetEventSubscription(ctx, owner, sub.ID)
		require.NoError(t, err)
		assert.Equal(t, sub.ID, got.ID)
		listed, err = q.ListEventSubscriptionsBySource(ctx, owner, source.ID)
		require.NoError(t, err)
		assert.Len(t, listed, 1)

		refused(t, "event_subscriptions", sub.ID, store.ErrEventSubscriptionNotFound, func(s store.ProjectScope) error {
			return q.DeleteEventSubscription(ctx, s, sub.ID)
		})
		require.NoError(t, q.DeleteEventSubscription(ctx, owner, sub.ID))
		assert.Empty(t, rowText(t, "event_subscriptions", sub.ID))
	})

	t.Run("DB-009 delete a job dependency", func(t *testing.T) {
		upstream := mustCreateJob(t, ctx, q, owner.ProjectID())
		dep := &domain.JobDependency{JobID: job.ID, DependsOnJobID: upstream.ID, Condition: "completed"}
		require.NoError(t, q.CreateJobDependency(ctx, dep))

		_, err := q.GetJobDependency(ctx, other, dep.ID)
		require.ErrorIs(t, err, store.ErrJobDependencyNotFound, "DB-002 get from another project")
		got, err := q.GetJobDependency(ctx, owner, dep.ID)
		require.NoError(t, err)
		assert.Equal(t, dep.ID, got.ID)

		refused(t, "job_dependencies", dep.ID, store.ErrJobDependencyNotFound, func(s store.ProjectScope) error {
			return q.DeleteJobDependency(ctx, s, dep.ID)
		})
		require.NoError(t, q.DeleteJobDependency(ctx, owner, dep.ID))
		assert.Empty(t, rowText(t, "job_dependencies", dep.ID))
	})

	t.Run("DB-008 rotate and delete a webhook subscription", func(t *testing.T) {
		sub := &domain.WebhookSubscription{
			ProjectID: owner.ProjectID(), WebhookURL: "https://example.com/hook", EventTypes: []string{"run.completed"},
			Secret: "secret", Active: true,
		}
		require.NoError(t, q.CreateWebhookSubscription(ctx, sub))

		refused(t, "webhook_subscriptions", sub.ID, store.ErrWebhookSubscriptionNotFound, func(s store.ProjectScope) error {
			return q.RotateWebhookSecret(ctx, s, sub.ID, "stolen", time.Now().Add(time.Hour))
		})
		refused(t, "webhook_subscriptions", sub.ID, store.ErrWebhookSubscriptionNotFound, func(s store.ProjectScope) error {
			return q.DeleteWebhookSubscription(ctx, s, sub.ID)
		})
		require.NoError(t, q.RotateWebhookSecret(ctx, owner, sub.ID, "rotated", time.Now().Add(time.Hour)))
		require.NoError(t, q.DeleteWebhookSubscription(ctx, owner, sub.ID))
		assert.Empty(t, rowText(t, "webhook_subscriptions", sub.ID))
	})

	t.Run("DB-008 retry a webhook delivery", func(t *testing.T) {
		run := mustCreateRun(t, ctx, q, job)
		delivery := &domain.WebhookDelivery{
			RunID: run.ID, JobID: job.ID, WebhookURL: "https://example.com/hook",
			Status: domain.WebhookStatusFailed, Attempts: 3, MaxAttempts: 3,
		}
		require.NoError(t, q.CreateWebhookDelivery(ctx, delivery))

		before := rowText(t, "webhook_deliveries", delivery.ID)
		_, err := q.RetryWebhookDeliveryScoped(ctx, other, delivery.ID)
		require.ErrorIs(t, err, store.ErrWebhookDeliveryNotFound)
		assert.Equal(t, before, rowText(t, "webhook_deliveries", delivery.ID))

		retried, err := q.RetryWebhookDeliveryScoped(ctx, owner, delivery.ID)
		require.NoError(t, err)
		assert.Equal(t, delivery.ID, retried.ID)
		_, err = q.RetryWebhookDeliveryScoped(ctx, owner, delivery.ID)
		require.ErrorIs(t, err, store.ErrWebhookDeliveryNotRetriable, "a pending delivery is in scope but cannot be retried")
	})

	t.Run("DB-008 change a run", func(t *testing.T) {
		dead := baseRun(job, newID())
		dead.Status = domain.RunStateDeadLetter
		dead.FailureReason = domain.FailureReasonJobError
		require.NoError(t, q.CreateRun(ctx, dead))
		later := time.Now().Add(time.Hour)
		delayed := baseRun(job, newID())
		delayed.Status = domain.RunStateScheduled
		delayed.ScheduledAt = &later
		delayed.IdempotencyKey = "key-" + newID()
		require.NoError(t, q.CreateRun(ctx, delayed))

		refused(t, "runs", delayed.ID, store.ErrRunNotFound, func(s store.ProjectScope) error {
			return q.UpdateRunDebugMode(ctx, s, delayed.ID, true)
		})
		refused(t, "runs", delayed.ID, store.ErrRunNotFound, func(s store.ProjectScope) error {
			return q.RescheduleRun(ctx, s, delayed.ID, time.Now().Add(2*time.Hour), nil)
		})
		refused(t, "runs", delayed.ID, store.ErrRunNotFound, func(s store.ProjectScope) error {
			return q.ResetRunIdempotencyKey(ctx, s, delayed.ID)
		})
		refused(t, "runs", dead.ID, store.ErrRunNotFound, func(s store.ProjectScope) error {
			return q.UnmaskDLQRun(ctx, s, dead.ID)
		})
		refused(t, "runs", dead.ID, store.ErrRunNotFound, func(s store.ProjectScope) error {
			return q.PurgeDLQRun(ctx, s, dead.ID)
		})

		require.NoError(t, q.UpdateRunDebugMode(ctx, owner, delayed.ID, true))
		require.NoError(t, q.RescheduleRun(ctx, owner, delayed.ID, time.Now().Add(2*time.Hour), nil))
		require.NoError(t, q.ResetRunIdempotencyKey(ctx, owner, delayed.ID))
		require.NoError(t, q.UnmaskDLQRun(ctx, owner, dead.ID))
		require.NoError(t, q.PurgeDLQRun(ctx, owner, dead.ID))
		assert.Empty(t, rowText(t, "runs", dead.ID))
	})
}
