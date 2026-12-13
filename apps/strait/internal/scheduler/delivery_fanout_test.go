package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/insights"
)

// A reminder queues one delivery for each channel of the run's environment, and
// every row of one approval is queued before the next approval's. The reminder
// is remembered even when a row could not be written, so it is not sent again.
func TestEVT322_ApprovalReminderQueuesOneDeliveryPerChannel(t *testing.T) {
	t.Parallel()

	expires := time.Now().Add(time.Hour)
	var rows []domain.NotificationDelivery
	ms := &mockNotifierReaperStore{
		listApprovalsPastReminderPointFn: func(context.Context) ([]domain.WorkflowStepApproval, error) {
			return []domain.WorkflowStepApproval{
				{ID: "appr-1", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1", ExpiresAt: &expires},
				{ID: "appr-2", WorkflowRunID: "wr-2", WorkflowStepRunID: "sr-2", ExpiresAt: &expires},
			}, nil
		},
		getWorkflowRunFn: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: id, ProjectID: "proj-1", WorkflowID: "wf-1", EnvironmentID: "env-staging"}, nil
		},
		listEnabledNotificationChannelsFn: func(context.Context, string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{
				{ID: "ch-broken"},
				{ID: "ch-wide"},
				{ID: "ch-production", EnvironmentID: "env-production"},
			}, nil
		},
		createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
			rows = append(rows, *d)
			if d.ChannelID == "ch-broken" {
				return errors.New("insert refused")
			}
			return nil
		},
	}
	r := NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil)

	r.reapApprovalReminders(context.Background())
	r.reapApprovalReminders(context.Background())

	require.Len(t, rows, 4)
	sent := lo.Map(rows, func(d domain.NotificationDelivery, _ int) string {
		var payload struct {
			ApprovalID string `json:"approval_id"`
		}
		require.NoError(t, json.Unmarshal(d.Payload, &payload))
		return payload.ApprovalID + " " + d.ChannelID
	})
	assert.ElementsMatch(t, []string{"appr-1 ch-broken", "appr-1 ch-wide"}, sent[:2])
	assert.ElementsMatch(t, []string{"appr-2 ch-broken", "appr-2 ch-wide"}, sent[2:])
	for _, row := range rows {
		assert.Equal(t, "proj-1", row.ProjectID)
		assert.Equal(t, domain.NotificationEventApprovalReminder, row.EventType)
		assert.Equal(t, "pending", row.Status)
		assert.Equal(t, 3, row.MaxAttempts)
		assert.Zero(t, row.Attempts)
		assert.Nil(t, row.NextRetryAt)
	}
}

// A spike queues one delivery for each channel of the organization, however
// many projects share it. Email takes only a high or critical spike. A row that
// cannot be written is logged and keeps no other channel from its row.
func TestEVT323_CostAnomalyQueuesOneDeliveryPerChannel(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		severity insights.AnomalySeverity
		want     []string
	}{
		"EVT-323 a low spike skips email": {
			severity: insights.AnomalySeverity("warning"),
			want:     []string{"proj-1 ch-broken", "proj-2 ch-hook"},
		},
		"EVT-323 a critical spike takes email": {
			severity: insights.AnomalySeverityCritical,
			want:     []string{"proj-1 ch-broken", "proj-1 ch-email", "proj-2 ch-hook"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var rows []domain.NotificationDelivery
			ms := &mockAnomalyMonitorStore{
				listProjectsByOrgFn: func(context.Context, string) ([]string, error) {
					return []string{"proj-1", "proj-2"}, nil
				},
				listEnabledNotificationChannelsFn: func(_ context.Context, projectID string) ([]domain.NotificationChannel, error) {
					if projectID == "proj-1" {
						return []domain.NotificationChannel{
							{ID: "ch-broken", ChannelType: domain.ChannelTypeSlack},
							{ID: "ch-email", ChannelType: domain.ChannelTypeEmail},
							{ID: "ch-pinned", EnvironmentID: "env-production"},
						}, nil
					}
					return []domain.NotificationChannel{
						{ID: "ch-broken", ChannelType: domain.ChannelTypeSlack},
						{ID: "ch-hook", ChannelType: domain.ChannelTypeWebhook},
					}, nil
				},
				createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
					rows = append(rows, *d)
					if d.ChannelID == "ch-broken" {
						return errors.New("insert refused")
					}
					return nil
				},
			}
			var logs bytes.Buffer
			am := NewAnomalyMonitor(ms, time.Minute)
			am.logger = slog.New(slog.NewTextHandler(&logs, nil))

			am.sendAnomalyNotification(context.Background(), "org-1",
				insights.AnomalyAlert{Severity: tc.severity, TopContributor: "proj-2"})

			assert.ElementsMatch(t, tc.want, lo.Map(rows, func(d domain.NotificationDelivery, _ int) string {
				return d.ProjectID + " " + d.ChannelID
			}))
			for _, row := range rows {
				var payload struct {
					ProjectID string `json:"project_id"`
					Top       bool   `json:"is_top_contributor"`
				}
				require.NoError(t, json.Unmarshal(row.Payload, &payload))
				assert.Equal(t, row.ProjectID, payload.ProjectID)
				assert.Equal(t, row.ProjectID == "proj-2", payload.Top)
				assert.Equal(t, domain.NotificationEventCostAnomaly, row.EventType)
				assert.Equal(t, "pending", row.Status)
				assert.Equal(t, 3, row.MaxAttempts)
				assert.Zero(t, row.Attempts)
				assert.Nil(t, row.NextRetryAt)
			}
			assert.Contains(t, logs.String(), "anomaly monitor: failed to create notification delivery")
			assert.Contains(t, logs.String(), "channel_id=ch-broken project_id=proj-1")
			assert.NotContains(t, logs.String(), "channel_id=ch-hook")
		})
	}
}

// A budget warning queues one webhook delivery, due at once, for each active
// subscription to the event. The webhook worker retries it three times on the
// exponential policy before it is dead-lettered. A row that cannot be written
// does not fail the warning and keeps no other subscription from its row.
func TestEVT324_BudgetWarningQueuesOneDeliveryPerSubscription(t *testing.T) {
	t.Parallel()

	warning := []string{domain.WebhookEventSLOBudgetWarning}
	store := &fakeSLOWebhookStore{
		subs: []domain.WebhookSubscription{
			{ID: "sub-broken", WebhookURL: "https://example.com/broken", EventTypes: warning, Active: true},
			{ID: "sub-exact", WebhookURL: "https://example.com/exact", EventTypes: warning, Active: true},
			{ID: "sub-all", WebhookURL: "https://example.com/all", EventTypes: []string{"*"}, Active: true},
			{ID: "sub-off", WebhookURL: "https://example.com/off", EventTypes: warning},
			{ID: "sub-other", WebhookURL: "https://example.com/other", EventTypes: []string{"run.completed"}, Active: true},
		},
		failFor: "sub-broken",
	}
	var logs bytes.Buffer
	adapter := NewSLOWebhookAdapter(store)
	adapter.logger = slog.New(slog.NewTextHandler(&logs, nil))
	payload := json.RawMessage(`{"slo_id":"slo-1"}`)
	before := time.Now()

	require.NoError(t, adapter.NotifySLOBudgetWarning(context.Background(), "proj-1", payload))

	require.Len(t, store.deliveries, 3)
	assert.ElementsMatch(t, []string{
		"sub-broken https://example.com/broken",
		"sub-exact https://example.com/exact",
		"sub-all https://example.com/all",
	}, lo.Map(store.deliveries, func(d domain.WebhookDelivery, _ int) string {
		return d.SubscriptionID + " " + d.WebhookURL
	}))
	ids := lo.Map(store.deliveries, func(d domain.WebhookDelivery, _ int) string { return d.ID })
	assert.Len(t, lo.Uniq(ids), 3)
	assert.NotContains(t, ids, "")
	for _, row := range store.deliveries {
		assert.Equal(t, "proj-1", row.ProjectID)
		assert.JSONEq(t, string(payload), string(row.Payload))
		assert.Equal(t, domain.WebhookRetryPolicyExponential, row.RetryPolicy)
		assert.Equal(t, domain.WebhookStatusPending, row.Status)
		assert.Equal(t, 3, row.MaxAttempts)
		assert.Zero(t, row.Attempts)
		require.NotNil(t, row.NextRetryAt)
		assert.WithinRange(t, *row.NextRetryAt, before, time.Now())
	}
	assert.Contains(t, logs.String(), `msg="failed to create slo budget webhook delivery"`)
	assert.Contains(t, logs.String(), "subscription_id=sub-broken")
	assert.Contains(t, logs.String(), `msg="enqueued slo budget warning webhook" project_id=proj-1 subscription_id=sub-exact delivery_id=`)
	assert.NotContains(t, logs.String(), `msg="enqueued slo budget warning webhook" project_id=proj-1 subscription_id=sub-broken`)
}
