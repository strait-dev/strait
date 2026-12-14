package events

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"strait/internal/testutil"
)

// A fanned-out delivery whose barrier write fails reports the barrier error on
// its span even when the event's own build error was nil.
//
//nolint:paralleltest // swaps the global tracer provider.
func TestEVT270_FannedOutDeliverySpanRecordsBarrierError(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	project := testutil.ID("relay-span-project")
	relay, _ := newTestRelay(t, newRelayMemory(), func(c *Config) {
		c.Barrier = &recordingBarrier{failures: 1}
	})
	e := &batchEvent{
		event: relayRunEvent(t, 1, project, testutil.ID("relay-span-run"), topicRunStateChanged, "completed"),
		run:   &runPayload{RunID: testutil.ID("relay-span-run"), ProjectID: project, State: "completed"},
		stale: &staleEntry{namespace: "worker_job", key: "job-1", version: 1},
	}

	done, err := relay.settle(context.Background(), []*batchEvent{e}, time.Now(), nil)
	require.NoError(t, err)
	require.Len(t, done.failed, 1)

	var found bool
	for _, span := range recorder.Ended() {
		if span.Name() == deliverSpanName {
			found = true
			assert.Equal(t, codes.Error, span.Status().Code)
			assert.NotEmpty(t, span.Events())
		}
	}
	assert.True(t, found, "the failed fanned-out delivery must end a span")
}
