package scheduler

import (
	"context"
	"math"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/usage"

	"github.com/stretchr/testify/assert"
)

// Fuzz tests: no panics and no NaN or Inf results for arbitrary inputs.

func FuzzSLOEvaluator_ErrorBudget(f *testing.F) {
	f.Add(0.99, 0.999, "success_rate")
	f.Add(0.0, 0.0, "success_rate")
	f.Add(1.0, 1.0, "success_rate")
	f.Add(0.5, 0.99, "success_rate")
	f.Add(-1.0, 0.99, "success_rate")
	f.Add(2.0, 0.99, "success_rate")
	f.Add(0.0, 0.0, "p95_latency_secs")
	f.Add(0.0, 0.0, "unknown_metric")

	f.Fuzz(func(t *testing.T, current, target float64, metric string) {
		got := CalculateErrorBudget(current, target, metric)
		assert.False(t, math.IsNaN(got))
		assert.False(t, math.IsInf(got, 0))
	})
}

func FuzzSLOEvaluator_LatencyBudget(f *testing.F) {
	f.Add(0.5, 1.0)
	f.Add(0.0, 0.0)
	f.Add(3.0, 2.0)
	f.Add(-1.0, 1.0)
	f.Add(math.MaxFloat64, 1.0)
	f.Add(1.0, math.SmallestNonzeroFloat64)

	f.Fuzz(func(t *testing.T, current, target float64) {
		for _, metric := range []string{domain.SLOMetricP95LatencySecs, domain.SLOMetricP99LatencySecs} {
			got := CalculateErrorBudget(current, target, metric)
			assert.False(t, math.IsNaN(got))
			assert.False(t, math.IsInf(got, 0))
		}
	})
}

func FuzzAnomalyMonitor_ZScore(f *testing.F) {
	f.Add(int64(100), int64(200), int64(300))
	f.Add(int64(0), int64(0), int64(0))
	f.Add(int64(-100), int64(0), int64(100))
	f.Add(int64(math.MaxInt64), int64(0), int64(1))
	f.Add(int64(1), int64(1), int64(1))

	f.Fuzz(func(t *testing.T, a, b, c int64) {
		s := &mockAnomalyMonitorStore{
			listOrgIDsWithCostFn: func(context.Context) ([]string, error) {
				return []string{"org-fuzz"}, nil
			},
			getOrgUsageForPeriodFn: func(_ context.Context, _ string, _, _ time.Time) ([]usage.CostRecord, error) {
				return []usage.CostRecord{
					{OrgID: "org-fuzz", ComputeCostMicro: a},
					{OrgID: "org-fuzz", ComputeCostMicro: b},
					{OrgID: "org-fuzz", ComputeCostMicro: c},
				}, nil
			},
		}

		am := NewAnomalyMonitor(s, time.Minute)
		// Must not panic on any combination of spending values.
		am.check(context.Background())
	})
}

func FuzzCronScheduler_NextSchedule(f *testing.F) {
	f.Add("* * * * *")
	f.Add("*/5 * * * *")
	f.Add("")
	f.Add("0 0 31 2 *")
	f.Add("' OR 1=1 --")
	f.Add("éèê世界")
	f.Add("59 23 31 12 7")
	f.Add("-1 -1 -1 -1 -1")

	f.Fuzz(func(t *testing.T, expr string) {
		ctx := context.Background()
		s := &mockCronStore{
			listCronJobsFn: func(_ context.Context) ([]domain.Job, error) {
				return []domain.Job{
					{ID: "j-fuzz", ProjectID: "proj-1", Cron: expr},
				}, nil
			},
			listCronWorkflowsFn: func(_ context.Context) ([]domain.Workflow, error) {
				return nil, nil
			},
		}

		cs := NewCronScheduler(ctx, s, &mockQueue{}, nil)
		// Must not panic. Error is acceptable for invalid expressions.
		_ = cs.LoadJobs(ctx)
	})
}

// FuzzMonitorIntervals fuzzes the interval parameter of the anomaly monitor:
// any value, including zero and negative, yields a positive interval.
func FuzzMonitorIntervals(f *testing.F) {
	f.Add(int64(0))
	f.Add(int64(-1))
	f.Add(int64(1))
	f.Add(int64(math.MaxInt64))
	f.Add(int64(math.MinInt64))
	f.Add(int64(1_000_000_000))

	f.Fuzz(func(t *testing.T, intervalNs int64) {
		am := NewAnomalyMonitor(&mockAnomalyMonitorStore{}, time.Duration(intervalNs))
		if am.interval <= 0 {
			t.Fatalf("interval %v is not positive", am.interval)
		}
	})
}
