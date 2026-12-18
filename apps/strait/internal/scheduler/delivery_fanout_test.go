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
