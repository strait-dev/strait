package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/store"
)

type fakeWorkflowHealth struct {
	calls  int
	health store.WorkflowHealth
	err    error
}

func (f *fakeWorkflowHealth) SampleWorkflowHealth(_ context.Context, stuckAfter time.Duration) (store.WorkflowHealth, error) {
	f.calls++
	if stuckAfter != workflowStuckAfter {
		return store.WorkflowHealth{}, errors.New("unexpected stuck threshold")
	}
	return f.health, f.err
}

// collectWorkflowHealth returns the points of each gauge of one collection, by metric and then by reason label.
func collectWorkflowHealth(t *testing.T, reader *sdkmetric.ManualReader) map[string]map[string]float64 {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))
	points := map[string]map[string]float64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			byReason := map[string]float64{}
			switch data := m.Data.(type) {
			case metricdata.Gauge[int64]:
				for _, p := range data.DataPoints {
					reason, _ := p.Attributes.Value(attribute.Key("reason"))
					byReason[reason.AsString()] = float64(p.Value)
				}
			case metricdata.Gauge[float64]:
				for _, p := range data.DataPoints {
					byReason[""] = p.Value
				}
			}
			if len(byReason) > 0 {
				points[m.Name] = byReason
			}
		}
	}
	return points
}

func TestWorkflowHealthGauges(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	newGauges := func(now *time.Time) (*workflowHealthSample, *sdkmetric.ManualReader) {
		reader := sdkmetric.NewManualReader()
		last := &workflowHealthSample{}
		observeWorkflowHealth(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"), last,
			func() time.Time { return *now })
		return last, reader
	}

	t.Run("OBS-112 a fresh sample reports every reason, zero for one with no run", func(t *testing.T) {
		t.Parallel()
		now := start
		last, reader := newGauges(&now)
		last.set(store.WorkflowHealth{
			Stuck: map[string]int64{store.WorkflowStuckLease: 3}, Held: 2, OldestHeld: 90 * time.Second,
			JournalRows: 1200, JournalBytes: 65536,
		}, start)

		points := collectWorkflowHealth(t, reader)
		assert.Equal(t, map[string]float64{
			store.WorkflowStuckQueued: 0, store.WorkflowStuckLease: 3, store.WorkflowStuckNoWait: 0, store.WorkflowStuckOverdueWait: 0,
		}, points["strait_workflow_runs_stuck"])
		assert.Equal(t, map[string]float64{"": 2}, points["strait_workflow_runs_held"])
		assert.Equal(t, map[string]float64{"": 90}, points["strait_workflow_runs_held_oldest_seconds"])
		assert.Equal(t, map[string]float64{"": 1200}, points["strait_workflow_journal_rows"])
		assert.Equal(t, map[string]float64{"": 65536}, points["strait_workflow_journal_bytes"])
	})

	t.Run("OBS-112 a process with no sample, or a stale one, reports nothing", func(t *testing.T) {
		t.Parallel()
		now := start
		last, reader := newGauges(&now)
		assert.Empty(t, collectWorkflowHealth(t, reader))

		last.set(store.WorkflowHealth{Stuck: map[string]int64{store.WorkflowStuckQueued: 5}, Held: 1}, start)
		now = start.Add(workflowHealthFresh + time.Second)
		assert.Empty(t, collectWorkflowHealth(t, reader), "a process that lost the housekeeping lock stops reporting")
	})
}

func TestReaperSamplesWorkflowHealth(t *testing.T) {
	t.Parallel()

	t.Run("OBS-113 housekeeping samples at most once a minute and keeps the last sample", func(t *testing.T) {
		t.Parallel()
		fake := &fakeWorkflowHealth{health: store.WorkflowHealth{Held: 4}}
		r := NewReaper(nil, time.Minute, time.Minute, 0, 0, false, nil)
		r.workflowHealth, r.workflowHealthLast = fake, &workflowHealthSample{}

		r.monitorWorkflows(context.Background())
		r.monitorWorkflows(context.Background())
		assert.Equal(t, 1, fake.calls)
		got, ok := r.workflowHealthLast.fresh(time.Now())
		require.True(t, ok)
		assert.Equal(t, int64(4), got.Held)

		r.workflowHealthAt = time.Now().Add(-workflowHealthEvery - time.Second)
		r.monitorWorkflows(context.Background())
		assert.Equal(t, 2, fake.calls)
	})

	t.Run("OBS-113 a failed sample keeps the one before", func(t *testing.T) {
		t.Parallel()
		fake := &fakeWorkflowHealth{err: errors.New("database down")}
		r := NewReaper(nil, time.Minute, time.Minute, 0, 0, false, nil)
		r.workflowHealth, r.workflowHealthLast = fake, &workflowHealthSample{}
		r.workflowHealthLast.set(store.WorkflowHealth{Held: 7}, time.Now())

		r.monitorWorkflows(context.Background())
		assert.Equal(t, 1, fake.calls)
		got, ok := r.workflowHealthLast.fresh(time.Now())
		require.True(t, ok)
		assert.Equal(t, int64(7), got.Held)
	})

	t.Run("OBS-113 a reaper without a sampler samples nothing", func(t *testing.T) {
		t.Parallel()
		r := NewReaper(nil, time.Minute, time.Minute, 0, 0, false, nil)
		assert.NotPanics(t, func() { r.monitorWorkflows(context.Background()) })
	})
}
