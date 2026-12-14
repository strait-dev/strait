package pipelines

import (
	"context"
	"log/slog"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

// A channel pinned to an environment hears only of that environment's pipeline
// runs; a channel of the whole project hears of every run.
func TestApprovalNotificationStaysInItsEnvironment(t *testing.T) {
	t.Parallel()

	channels := []domain.NotificationChannel{
		{ID: "project-wide"},
		{ID: "staging", EnvironmentID: "env-staging"},
		{ID: "production", EnvironmentID: "env-production"},
	}
	for name, tc := range map[string]struct {
		runEnvironment string
		want           []string
	}{
		"DB-050 a staging run":      {runEnvironment: "env-staging", want: []string{"project-wide", "staging"}},
		"DB-050 a project-wide run": {runEnvironment: "", want: []string{"project-wide"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var deliveries []*domain.NotificationDelivery
			ms := &mockEngineStore{
				listEnabledNotificationChannelsFn: func(string) ([]domain.NotificationChannel, error) { return channels, nil },
				createNotificationDeliveryFn: func(d *domain.NotificationDelivery) error {
					deliveries = append(deliveries, d)
					return nil
				},
			}
			engine := NewPipelineEngine(ms, &mockEngineQueue{}, slog.Default())

			run := &domain.PipelineRun{ID: "run-1", ProjectID: "proj-1", EnvironmentID: tc.runEnvironment}
			engine.enqueueApprovalNotification(context.Background(), run, domain.NotificationEventApprovalExpired, map[string]any{})

			assert.ElementsMatch(t, tc.want, lo.Map(deliveries, func(d *domain.NotificationDelivery, _ int) string { return d.ChannelID }))
		})
	}
}

// A step's stage notifications reach the channels that hear of its pipeline run.
func TestStageNotificationStaysInItsEnvironment(t *testing.T) {
	t.Parallel()

	var deliveries []*domain.NotificationDelivery
	ms := &mockEngineStore{
		listEnabledNotificationChannelsFn: func(string) ([]domain.NotificationChannel, error) {
			return []domain.NotificationChannel{
				{ID: "project-wide"},
				{ID: "staging", EnvironmentID: "env-staging"},
				{ID: "production", EnvironmentID: "env-production"},
			}, nil
		},
		createNotificationDeliveryFn: func(d *domain.NotificationDelivery) error {
			deliveries = append(deliveries, d)
			return nil
		},
	}

	t.Run("DB-050 a production run's step", func(t *testing.T) {
		t.Parallel()
		NewStageNotifier(ms, slog.Default()).NotifyStepTransition(context.Background(),
			&domain.PipelineStep{StepRef: "ship", StageNotifications: []byte(`{"on_complete":true}`)},
			&domain.PipelineStepRun{ID: "step-run-1"},
			&domain.PipelineRun{ID: "run-1", ProjectID: "proj-1", EnvironmentID: "env-production"},
			domain.StepCompleted)

		assert.ElementsMatch(t, []string{"project-wide", "production"},
			lo.Map(deliveries, func(d *domain.NotificationDelivery, _ int) string { return d.ChannelID }))
	})
}
