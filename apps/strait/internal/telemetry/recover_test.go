package telemetry

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

func TestDUR396_RunRecovered(t *testing.T) {
	t.Parallel()

	t.Run("DUR-396 a pass that returns reports no panic", func(t *testing.T) {
		t.Parallel()
		ran := false
		assert.False(t, RunRecovered("test", func() { ran = true }))
		assert.True(t, ran)
	})

	t.Run("DUR-396 a pass that panics reports it and returns", func(t *testing.T) {
		t.Parallel()
		assert.True(t, RunRecovered("test", func() { panic("boom") }))
	})
}

// The panic must be found in the log, with the place it came from, because
// nothing else tells an operator that a background task lost a pass.
//
//nolint:paralleltest // changes the default logger
func TestDUR396_ARecoveredPanicIsLoggedWithItsStack(t *testing.T) {
	var logs bytes.Buffer
	orig := slog.Default()
	t.Cleanup(func() { slog.SetDefault(orig) })
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))

	RunRecovered("some loop", func() { panic("boom") })

	assert.Contains(t, logs.String(), "background task panicked")
	assert.Contains(t, logs.String(), "some loop")
	assert.Contains(t, logs.String(), "boom")
	assert.Contains(t, logs.String(), "recover_test.go", "the stack names where the panic began")
}

// panicOnceExporter panics on its first export and takes every later one.
type panicOnceExporter struct {
	calls atomic.Int64
	spans atomic.Int64
}

func (e *panicOnceExporter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	if e.calls.Add(1) == 1 {
		panic("exporter panicked")
	}
	e.spans.Add(int64(len(spans)))
	return nil
}

func (e *panicOnceExporter) Shutdown(context.Context) error { return nil }

// spanLoopChild marks the child process of TestDUR396_ASpanExporterPanic.
const spanLoopChild = "STRAIT_TEST_SPAN_LOOP_CHILD"

// A panic the loop does not recover ends the process, so the loop runs in a
// child process and its exit code is part of the proof.
func TestDUR396_ASpanExporterPanic(t *testing.T) {
	t.Parallel()
	if os.Getenv(spanLoopChild) == "1" {
		exporter := &panicOnceExporter{}
		p := NewBoundedSpanProcessor(exporter, 4*spanExportBatchSize, nil, nil)
		send := func() {
			for _, span := range newSpanStubs(spanExportBatchSize, true, codes.Unset).Snapshots() {
				p.OnEnd(span)
			}
		}
		send()
		require.Eventually(t, func() bool { return exporter.calls.Load() == 1 }, 5*time.Second, time.Millisecond)
		send()
		require.Eventually(t, func() bool { return exporter.spans.Load() == spanExportBatchSize }, 5*time.Second, time.Millisecond,
			"the loop exports the batch after the one that panicked")
		assert.Equal(t, int64(spanExportBatchSize), p.DroppedSpans(), "the lost batch is counted")
		assert.Equal(t, int64(1), p.ExportErrors())
		require.NoError(t, p.Shutdown(t.Context()))
		return
	}

	t.Run("DUR-396 an exporter that panics once loses one batch and ends neither the loop nor the process", func(t *testing.T) {
		t.Parallel()
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDUR396_ASpanExporterPanic$", "-test.v")
		cmd.Env = append(os.Environ(), spanLoopChild+"=1")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, lastLines(string(out)))
	})

	t.Run("DUR-396 a panic in the final export is the error of Shutdown", func(t *testing.T) {
		t.Parallel()
		p := NewBoundedSpanProcessor(&panicOnceExporter{}, 64, nil, nil)
		for _, span := range newSpanStubs(1, true, codes.Unset).Snapshots() {
			p.OnEnd(span)
		}
		// Either the loop or Shutdown itself makes the one export.
		err := p.Shutdown(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, errSpanExportPanicked)
	})
}

// lastLines keeps the end of a child's output, where its failure is.
func lastLines(out string) string {
	const kept = 40
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return strings.Join(lines[max(0, len(lines)-kept):], "\n")
}
