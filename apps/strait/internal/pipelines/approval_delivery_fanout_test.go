package pipelines

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// An approval event queues one delivery for each channel that hears of the run.
// The notification worker owns the retries, from the attempts the row names. A
// row that cannot be written is logged, is not written again, and keeps no other
// channel from its row.
func TestEVT321_ApprovalEventQueuesOneDeliveryPerChannel(t *testing.T) {
	t.Parallel()

	var rows []domain.NotificationDelivery
	ms := &mockEngineStore{
		listEnabledNotificationChannelsFn: func(string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{
				{ID: "ch-broken"},
				{ID: "ch-wide"},
				{ID: "ch-staging", EnvironmentID: "env-staging"},
				{ID: "ch-production", EnvironmentID: "env-production"},
			}, nil
		},
		createNotificationDeliveryFn: func(d *domain.NotificationDelivery) error {
			rows = append(rows, *d)
			if d.ChannelID == "ch-broken" {
				return errors.New("insert refused")
			}
			return nil
		},
	}
	var logs bytes.Buffer
	engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.New(slog.NewTextHandler(&logs, nil)))
	run := &domain.PipelineRun{ID: "run-1", ProjectID: "proj-1", EnvironmentID: "env-staging"}

	engine.enqueueApprovalNotification(context.Background(), run,
		domain.NotificationEventApprovalRequested, map[string]any{"approval_id": "appr-1"})

	assert.ElementsMatch(t, []string{"ch-broken", "ch-wide", "ch-staging"},
		lo.Map(rows, func(d domain.NotificationDelivery, _ int) string { return d.ChannelID }))
	for _, row := range rows {
		assert.Equal(t, "proj-1", row.ProjectID, row.ChannelID)
		assert.Equal(t, domain.NotificationEventApprovalRequested, row.EventType, row.ChannelID)
		assert.Equal(t, "pending", row.Status, row.ChannelID)
		assert.Equal(t, 3, row.MaxAttempts, row.ChannelID)
		assert.Zero(t, row.Attempts, row.ChannelID)
		assert.Nil(t, row.NextRetryAt, row.ChannelID)
		assert.JSONEq(t, `{"approval_id":"appr-1"}`, string(row.Payload), row.ChannelID)
	}
	require.Contains(t, logs.String(), "failed to create notification delivery")
	assert.Contains(t, logs.String(), "channel_id=ch-broken")
	assert.NotContains(t, logs.String(), "channel_id=ch-wide")
}
