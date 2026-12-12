package scheduler

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestINS061_BudgetUnderTwentyPercentPublishesWarningOnce(t *testing.T) {
	t.Parallel()

	// A success rate target of 0.9 makes the remaining budget
	// 1 - (1 - current) / 0.1.
	for _, tc := range []struct {
		name        string
		successPct  float64
		wantBudget  float64
		wantWarning bool
	}{
		{name: "INS-061 a budget of 0.19 publishes the warning", successPct: 91.9, wantBudget: 0.19, wantWarning: true},
		{name: "INS-061 a budget of exactly 0.2 does not publish it", successPct: 92.0, wantBudget: 0.2, wantWarning: false},
		{name: "INS-061 a budget of 0.21 does not publish it", successPct: 92.1, wantBudget: 0.21, wantWarning: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := &mockSLOEvaluationStore{
				slos: []domain.JobSLO{{
					ID: "slo-1", JobID: "job-1", ProjectID: "proj-1",
					Metric: domain.SLOMetricSuccessRate, Target: 0.9, WindowHours: 1,
				}},
				stats: &store.JobHealthStats{TotalRuns: 1000, SuccessRate: tc.successPct},
			}
			notifier := &mockSLOWebhookNotifier{}
			evaluator := NewSLOEvaluator(st, nil, WithSLOWebhookNotifier(notifier))

			require.NoError(t, evaluator.Evaluate(context.Background()))

			require.Len(t, st.inserted, 1)
			assert.InDelta(t, tc.wantBudget, st.inserted[0].BudgetRemaining, 1e-9)
			if !tc.wantWarning {
				assert.Empty(t, notifier.calls)
				return
			}
			require.Len(t, notifier.calls, 1, "one event per evaluation")
			assert.Equal(t, "proj-1", notifier.calls[0].projectID)
			var payload map[string]any
			require.NoError(t, json.Unmarshal(notifier.calls[0].payload, &payload))
			assert.Equal(t, domain.WebhookEventSLOBudgetWarning, payload["event"])
			assert.Equal(t, "slo-1", payload["slo_id"])
		})
	}
}

func TestINS066_EvaluationRetentionIsNinetyDays(t *testing.T) {
	t.Parallel()

	t.Run("INS-066 each cycle deletes evaluations older than 90 days", func(t *testing.T) {
		t.Parallel()
		st := &mockSLOEvaluationStore{
			slos: []domain.JobSLO{{
				ID: "slo-1", JobID: "job-1", ProjectID: "proj-1",
				Metric: domain.SLOMetricP95LatencySecs, Target: 10, WindowHours: 1,
			}},
			stats: &store.JobHealthStats{TotalRuns: 1, P95DurationSecs: 1},
		}
		before := time.Now()
		require.NoError(t, NewSLOEvaluator(st, nil).Evaluate(context.Background()))

		require.Equal(t, 1, st.pruneCalls)
		assert.False(t, st.pruneCutoff.Before(before.Add(-90*24*time.Hour)))
		assert.False(t, st.pruneCutoff.After(time.Now().Add(-90*24*time.Hour)))
	})
}
