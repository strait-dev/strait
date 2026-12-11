package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/insights"
)

// Channels that all turn the alert down leave no delivery to write, and the
// monitor returns before the fan-out: what lets nilaway see that the list the
// fan-out results index is never nil.
func TestAnomalyMonitor_NoChannelTakesTheAlert_WritesNothing_TOOL180(t *testing.T) {
	t.Parallel()

	created := 0
	s := &mockAnomalyMonitorStore{
		listProjectsByOrgFn: func(context.Context, string) ([]string, error) {
			return []string{"proj-1"}, nil
		},
		listEnabledNotificationChannelsFn: func(context.Context, string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{
				// Email takes only high and critical spikes.
				{ID: "ch-email", ProjectID: "proj-1", ChannelType: domain.ChannelTypeEmail},
				// A channel pinned to one environment hears nothing of the whole project.
				{ID: "ch-env", ProjectID: "proj-1", ChannelType: domain.ChannelTypeSlack, EnvironmentID: "env-1"},
			}, nil
		},
		createNotificationDeliveryFn: func(context.Context, *domain.NotificationDelivery) error {
			created++
			return nil
		},
	}

	am := NewAnomalyMonitor(s, time.Minute)
	am.sendAnomalyNotification(t.Context(), "org-1", insights.AnomalyAlert{
		OrgID:    "org-1",
		Kind:     insights.AnomalyKindSpend,
		Severity: insights.AnomalySeverityWarning,
	})
	assert.Zero(t, created)
}
