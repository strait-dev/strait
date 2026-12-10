package scheduler

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
)

// An approval reminder reaches the channels that hear of its pipeline run.
func TestApprovalReminderStaysInItsEnvironment(t *testing.T) {
	t.Parallel()

	t.Run("DB-050 a staging run's approval", func(t *testing.T) {
		t.Parallel()
		expires := time.Now().Add(time.Hour)
		var reminded []string
		ms := &mockNotifierReaperStore{
			listApprovalsPastReminderPointFn: func(context.Context) ([]domain.WorkflowStepApproval, error) {
				return []domain.WorkflowStepApproval{{ID: "appr-1", WorkflowRunID: "wr-1", WorkflowStepRunID: "sr-1", ExpiresAt: &expires}}, nil
			},
			getWorkflowRunFn: func(context.Context, string) (*domain.WorkflowRun, error) {
				return &domain.WorkflowRun{ID: "wr-1", ProjectID: "proj-1", WorkflowID: "wf-1", EnvironmentID: "env-staging"}, nil
			},
			listEnabledNotificationChannelsFn: func(context.Context, string) ([]domain.NotificationChannel, error) {
				return []domain.NotificationChannel{
					{ID: "project-wide"},
					{ID: "staging", EnvironmentID: "env-staging"},
					{ID: "production", EnvironmentID: "env-production"},
				}, nil
			},
			createNotificationDeliveryFn: func(_ context.Context, d *domain.NotificationDelivery) error {
				reminded = append(reminded, d.ChannelID)
				return nil
			},
		}

		NewReaper(ms, time.Second, 30*time.Second, 0, 0, false, nil).reapApprovalReminders(context.Background())

		assert.ElementsMatch(t, []string{"project-wide", "staging"}, reminded)
	})
}
