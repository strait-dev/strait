package telemetry

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

func TestDUR315_ShutdownReportsAFinalExportTheLoopMade(t *testing.T) {
	t.Parallel()

	t.Run("DUR-315 spans the loop already holds are exported at shutdown and a failure is reported", func(t *testing.T) {
		t.Parallel()
		exp := &blockingExporter{err: errors.New("collector returned 500")}
		p := NewBoundedSpanProcessor(exp, 1024, nil, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))

		for _, s := range newSpanStubs(10, true, codes.Unset).Snapshots() {
			p.OnEnd(s)
		}
		// The loop now holds the spans in its batch and the queue is empty, so the
		// final export is the loop's, not Shutdown's.
		require.Eventually(t, func() bool { return p.QueueLen() == 0 }, 5*time.Second, time.Millisecond)

		err := p.Shutdown(context.Background())

		require.Error(t, err, "the loop's failed final export reaches the caller of Shutdown")
		assert.Positive(t, p.ExportErrors())
		assert.Equal(t, int64(10), p.DroppedSpans())
		assert.Equal(t, err, p.Shutdown(context.Background()), "a later Shutdown reports the first result")
	})

	t.Run("DUR-315 a failed export counts its dropped spans before it counts the error", func(t *testing.T) {
		t.Parallel()
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		exp := &blockingExporter{err: errors.New("collector returned 500")}
		p := NewBoundedSpanProcessor(exp, 4096, provider.Meter("dur315"), nil)
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })

		for _, s := range newSpanStubs(spanExportBatchSize, true, codes.Unset).Snapshots() {
			p.OnEnd(s)
		}
		require.Eventually(t, func() bool { return p.ExportErrors() >= 1 }, 5*time.Second, 100*time.Microsecond)

		assert.GreaterOrEqual(t, p.DroppedSpans(), int64(spanExportBatchSize),
			"an observer that sees the error also sees the drop")
	})
}
