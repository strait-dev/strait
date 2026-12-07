package workflow

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type canaryEvaluationFake struct {
	due     []domain.CanaryDeployment
	health  map[string]domain.CanaryTargetHealth
	lost    map[string]bool
	moves   map[string]string
	audited []string
}

func (f *canaryEvaluationFake) ListDueCanaryDeployments(context.Context, store.SystemScope, time.Duration) ([]domain.CanaryDeployment, error) {
	return f.due, nil
}

func (f *canaryEvaluationFake) GetCanaryTargetHealth(_ context.Context, _ store.ProjectScope, canary domain.CanaryDeployment) (domain.CanaryTargetHealth, error) {
	health, ok := f.health[canary.ID]
	if !ok {
		return domain.CanaryTargetHealth{}, errors.New("runs are unreadable")
	}
	return health, nil
}

func (f *canaryEvaluationFake) MoveCanaryDeployment(_ context.Context, _ store.ProjectScope, seen domain.CanaryDeployment, _ int, status string) (bool, error) {
	if f.lost[seen.ID] {
		return false, nil
	}
	f.moves[seen.ID] = status
	return true, nil
}

func (f *canaryEvaluationFake) AppendAuditEvents(_ context.Context, events ...*domain.AuditEvent) error {
	for _, event := range events {
		f.audited = append(f.audited, event.ResourceID)
	}
	return nil
}

func TestCanaryEvaluatorKeepsGoing(t *testing.T) {
	t.Parallel()

	canary := func(id string) domain.CanaryDeployment {
		return domain.CanaryDeployment{
			ID: id, ProjectID: "11111111-1111-1111-1111-111111111111", TrafficPct: 10, Status: "active",
			AutoPromote: MarshalAutoPromoteConfig(&AutoPromoteConfig{Enabled: true, Steps: []int{10, 50}}),
		}
	}
	healthy := domain.CanaryTargetHealth{Runs: 5}
	fake := &canaryEvaluationFake{
		due:    []domain.CanaryDeployment{canary("unreadable"), canary("lost"), canary("moved")},
		health: map[string]domain.CanaryTargetHealth{"lost": healthy, "moved": healthy},
		lost:   map[string]bool{"lost": true},
		moves:  map[string]string{},
	}

	err := NewCanaryEvaluator(fake, slog.Default()).Evaluate(context.Background())

	t.Run("RUNS-224 a canary that cannot be judged is reported and does not stop the others", func(t *testing.T) {
		require.ErrorContains(t, err, "canary unreadable")
		assert.Equal(t, map[string]string{"moved": "active"}, fake.moves)
	})
	t.Run("RUNS-224 a move that lost to another writer is not recorded", func(t *testing.T) {
		assert.Equal(t, []string{"moved"}, fake.audited)
	})
}
