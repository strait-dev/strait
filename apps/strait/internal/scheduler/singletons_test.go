package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/config"
	"strait/internal/store"
)

func TestSingletons(t *testing.T) {
	t.Parallel()
	registry := Singletons()

	t.Run("TRIG-034 two singletons never share a lock or a name", func(t *testing.T) {
		t.Parallel()
		ids := lo.Map(registry, func(s Singleton, _ int) int64 { return s.LockID })
		names := lo.Map(registry, func(s Singleton, _ int) string { return s.Name })
		assert.Empty(t, lo.FindDuplicates(ids), "one of two loops that share a lock would never lead")
		assert.Empty(t, lo.FindDuplicates(names))
	})

	t.Run("DUR-056 every singleton names its owner, its modes and its bound", func(t *testing.T) {
		t.Parallel()
		for _, s := range registry {
			assert.NotEmpty(t, s.Name, "lock %d", s.LockID)
			assert.NotZero(t, s.LockID, s.Name)
			assert.NotEmpty(t, s.Owner, s.Name)
			assert.NotEmpty(t, s.Component, s.Name)
			assert.Positive(t, s.Bound, s.Name)
			assert.ElementsMatch(t, []string{config.ModeEngine, config.ModeAll}, s.Modes, "%s runs outside an engine", s.Name)
		}
	})

	t.Run("DUR-056 the loops whose delay a customer sees fail over in the target", func(t *testing.T) {
		t.Parallel()
		inTarget := lo.FilterMap(registry, func(s Singleton, _ int) (string, bool) { return s.Name, s.FailsOverInTarget() })
		assert.ElementsMatch(t, []string{
			"outbox_relay", "timers", "due_runs", "cron_leader", "queue_ticker", "debounce_poller", "batch_flusher", "reaper", "chain_relay",
			"dependency_release", "late_worker_results", "pipeline_repair", "reaper_housekeeping", "retention_records",
		}, inTarget)
	})

	t.Run("DUR-056 a change to the registry a caller gets stays with the caller", func(t *testing.T) {
		t.Parallel()
		mine := Singletons()
		mine[0].Modes[0] = config.ModeAPI
		assert.Equal(t, config.ModeEngine, Singletons()[0].Modes[0])
	})
}

// The registry says how often each loop asks for its lock. This holds it to what the
// loops do with the shipped settings.
func TestSingletonBoundsAreTheIntervalsOfTheLoops(t *testing.T) {
	t.Parallel()
	s := New(t.Context(), &config.Config{
		ReaperInterval: 30 * time.Second, StaleThreshold: 20 * time.Second, PollerInterval: time.Second,
		IndexMaintenanceInterval: 24 * time.Hour, DebouncePollerInterval: time.Second, BatchFlushInterval: time.Second,
	}, &mockSchedulerStore{}, nil, nil, nil)
	jobs := append(s.reaper.Jobs(),
		s.indexMaintainer.Job(), s.debouncePoller.Job(), s.batchFlusher.Job(), s.statsAggregator.Job(),
		NewPriorityPromoter(nil, PriorityPromoterConfig{}).Job(),
		NewPartitionEnsurer(nil, PartitionEnsurerConfig{}).Job(),
		NewPartitionReclaimer(nil, PartitionReclaimerConfig{}).Job(),
		NewDLQAgeOut(nil, DLQAgeOutConfig{}).Job(),
		NewPlanDriftMonitor(nil, PlanDriftMonitorConfig{}).Job(),
		NewDependencyRelease(nil, DependencyReleaseConfig{}).Job(),
		NewChainRelay(nil, nil, ChainRelayConfig{}).Job(),
		NewAnomalyMonitor(nil, 15*time.Minute).Job(),
		NewBigValueSweep(BigValueSweepConfig{}).Job(),
	)
	jobs = append(jobs, NewRetention(RetentionConfig{Records: &fakeRecordRetention{}, RecordsInterval: 30 * time.Second}).Jobs()...)
	byName := lo.KeyBy(jobs, func(j Job) string { return j.Name })

	t.Run("DUR-056 each bound is how often the loop asks for its lock", func(t *testing.T) {
		t.Parallel()
		// The first five are not jobs: they also wake between ticks. cmd/strait starts the last two.
		ownLoops := []string{"outbox_relay", "timers", "due_runs", "cron_leader", "slo_evaluator", LateResultsName, QueueTickerName}
		for _, singleton := range Singletons() {
			job, ok := byName[singleton.Name]
			if !ok {
				assert.Contains(t, ownLoops, singleton.Name, "no loop has this name")
				continue
			}
			assert.Equal(t, job.Interval, singleton.Bound, singleton.Name)
			if job.LockID != 0 {
				assert.Equal(t, job.LockID, singleton.LockID, singleton.Name)
			}
		}
	})

	t.Run("DUR-056 each of these loops is in the registry", func(t *testing.T) {
		t.Parallel()
		names := lo.Map(Singletons(), func(s Singleton, _ int) string { return s.Name })
		assert.Subset(t, names, lo.Keys(byName))
	})
}

func TestSingletonMetrics(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	observeSingletons(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"), func(lockID int64) (store.LeaderSight, bool) {
		if lockID != cronLeaderLockID {
			return store.LeaderSight{}, false
		}
		return store.LeaderSight{HeldAt: time.Now().Add(-time.Minute), Taken: 3}, true
	})
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))
	require.Len(t, collected.ScopeMetrics, 1)

	gauges, counts := make(map[string]float64), make(map[string]int64)
	for _, m := range collected.ScopeMetrics[0].Metrics {
		switch data := m.Data.(type) {
		case metricdata.Gauge[float64]:
			require.Len(t, data.DataPoints, 1, "%s of a lock the process never asked for", m.Name)
			name, _ := data.DataPoints[0].Attributes.Value("singleton")
			assert.Equal(t, "cron_leader", name.AsString())
			gauges[m.Name] = data.DataPoints[0].Value
		case metricdata.Sum[int64]:
			require.Len(t, data.DataPoints, 1)
			counts[m.Name] = data.DataPoints[0].Value
		}
	}

	t.Run("DUR-056 the gap, its bound and the holder changes are reported for each singleton the process asks for", func(t *testing.T) {
		t.Parallel()
		assert.InDelta(t, 60, gauges["strait_scheduler_singleton_gap_seconds"], 5)
		assert.InDelta(t, 1, gauges["strait_scheduler_singleton_bound_seconds"], 0)
		assert.Equal(t, map[string]int64{"strait_scheduler_singleton_holder_changes_total": 3}, counts)
	})
}
