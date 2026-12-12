package scheduler

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// sloWakeStore adds the per-job listing the early evaluation uses.
type sloWakeStore struct {
	mockSLOEvaluationStore

	mu     sync.Mutex
	listed []string
	status []domain.JobSLOStatus
}

func (s *sloWakeStore) ListJobSLOs(_ context.Context, jobID string) ([]domain.JobSLOStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listed = append(s.listed, jobID)
	return s.status, nil
}

func (s *sloWakeStore) jobs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.listed...)
}

func sloWakeObjective(budget *float64) domain.JobSLOStatus {
	return domain.JobSLOStatus{
		ID: "slo-1", JobID: "job-1", ProjectID: "proj-1", Metric: domain.SLOMetricSuccessRate, Target: 0.99, WindowHours: 1,
		BudgetRemaining: budget,
	}
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestSLOEvaluatorWake(t *testing.T) {
	t.Parallel()

	t.Run("INS-068 wakes are gathered into one early evaluation per job", func(t *testing.T) {
		st := &sloWakeStore{}
		evaluator := NewSLOEvaluator(st, slog.New(slog.DiscardHandler))
		evaluator.wake.delay = 20 * time.Millisecond
		ctx, cancel := context.WithCancel(context.Background())
		var wg conc.WaitGroup
		wg.Go(func() { evaluator.Run(ctx, time.Hour) })

		for range 50 {
			evaluator.Wake("job-1")
		}
		evaluator.Wake("job-2")
		evaluator.Wake("")

		require.Eventually(t, func() bool { return len(st.jobs()) >= 2 }, 5*time.Second, 5*time.Millisecond)
		cancel()
		wg.Wait()
		assert.Equal(t, []string{"job-1", "job-2"}, st.jobs())
	})

	failing := &store.JobHealthStats{TotalRuns: 10, SuccessRate: 0}
	below, above := 0.0, 1.0
	for name, tc := range map[string]struct {
		previous *float64
		warnings int
	}{
		"INS-068 a first evaluation below the threshold warns":  {previous: nil, warnings: 1},
		"INS-068 falling below the threshold warns":             {previous: &above, warnings: 1},
		"INS-068 staying below leaves the warning to the timer": {previous: &below, warnings: 0},
	} {
		t.Run(name, func(t *testing.T) {
			st := &sloWakeStore{status: []domain.JobSLOStatus{sloWakeObjective(tc.previous)}}
			st.stats = failing
			notifier := &mockSLOWebhookNotifier{}
			evaluator := NewSLOEvaluator(st, slog.New(slog.DiscardHandler), WithSLOWebhookNotifier(notifier))

			evaluator.Wake("job-1")
			require.NoError(t, evaluator.evaluateWoken(context.Background()))

			assert.Len(t, st.inserted, 1)
			assert.Len(t, notifier.calls, tc.warnings)
		})
	}
}
