package usage_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/usage"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type environmentChannelStore struct{ queued []string }

func (s *environmentChannelStore) ListEnabledNotificationChannels(context.Context, string) ([]domain.NotificationChannel, error) {
	return []domain.NotificationChannel{{ID: "project-wide"}, {ID: "staging", EnvironmentID: "env-staging"}}, nil
}

func (s *environmentChannelStore) CreateNotificationDelivery(_ context.Context, d *domain.NotificationDelivery) error {
	s.queued = append(s.queued, d.ChannelID)
	return nil
}

// A budget belongs to the whole project, so only channels of the whole project
// are told it was reached.
func TestBudgetAlertSkipsPinnedChannels(t *testing.T) {
	t.Parallel()

	t.Run("DB-050 a project budget threshold", func(t *testing.T) {
		t.Parallel()
		store := &environmentChannelStore{}

		require.NoError(t, usage.NewThresholdDeliverySink(store, nil)(context.Background(),
			usage.ThresholdEvent{ProjectID: "proj-1", Percent: 80}))

		assert.Equal(t, []string{"project-wide"}, store.queued)
	})
}
