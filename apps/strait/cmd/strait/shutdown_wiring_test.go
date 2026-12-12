package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type startRecorder struct{ ctx context.Context } //nolint:containedctx // records the context it was started with

func (r *startRecorder) Start(ctx context.Context) { r.ctx = ctx }

// Runs that finish during the drain still record analytics, so the exporter's send loop must not
// end with the shutdown signal; the deferred Stop ends it once the drain is over.
func TestStartExporter_OutlivesTheShutdownSignal(t *testing.T) {
	t.Parallel()
	t.Run("RUNS-197 events of draining runs are still exported", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		var exporter startRecorder

		startExporter(ctx, &exporter)
		cancel()

		require.NotNil(t, exporter.ctx)
		assert.NoError(t, exporter.ctx.Err())
	})
}
