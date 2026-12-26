package telemetry

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Not parallel: it replaces the process logger and meter provider.
//
//nolint:paralleltest // see above
func TestTaskHookReportsWhatNobodyReads(t *testing.T) {
	var log bytes.Buffer
	oldLog, oldMeter := slog.Default(), otel.GetMeterProvider()
	t.Cleanup(func() { slog.SetDefault(oldLog); otel.SetMeterProvider(oldMeter) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))

	hook, err := TaskHook()
	require.NoError(t, err)
	scope := tick.Open(tick.WithHook(context.Background(), hook), tick.NoLimit)
	_, err = scope.Go("poller", func(context.Context) (tick.None, error) { panic("boom") }).Wait()
	require.Error(t, err)
	require.Error(t, scope.Close(context.Background()))
	_, err = scope.Go("late", func(context.Context) (tick.None, error) { return tick.None{}, nil }).Wait()
	require.Error(t, err)
	hook.Lost(t.Context(), tick.TaskInfo{Name: "export"}, errors.New("disk full"))
	hook.Stuck(t.Context(), tick.TaskInfo{Name: "drain"})

	assert.Contains(t, log.String(), "task=poller")
	assert.Contains(t, log.String(), "taskhook_test.go")
	assert.Contains(t, log.String(), "disk full")
	assert.Contains(t, log.String(), "task=drain")

	var got metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &got))
	kinds := map[string]bool{}
	for _, scope := range got.ScopeMetrics {
		for _, m := range scope.Metrics {
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok && m.Name == "strait_background_task_failures_total" {
				for _, point := range sum.DataPoints {
					kind, _ := point.Attributes.Value("kind")
					kinds[kind.AsString()] = true
				}
			}
		}
	}
	assert.Equal(t, map[string]bool{taskPanicked: true, taskLost: true, taskStuck: true}, kinds)
}
