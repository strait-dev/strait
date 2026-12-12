package clickhouse

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// newStalledExporter returns an exporter whose buffer is at its cap and that
// nothing drains, as while ClickHouse does not answer, with the counter and a
// logger a server would have.
func newStalledExporter(b *testing.B) (exporter *Exporter, record any) {
	b.Helper()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader())).Meter("bench")
	dropped, err := meter.Int64Counter("dropped")
	if err != nil {
		b.Fatalf("create counter: %v", err)
	}
	// A log line must cost what it costs a server, so it is formatted and thrown
	// away rather than skipped.
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil)) //nolint:sloglint // slog.DiscardHandler would not format the line
	e := NewExporter(&Client{}, ExporterConfig{Enabled: true}, logger).
		WithMetrics(&ExporterMetrics{DroppedRecords: dropped})
	record = RunEventRecord{
		EventID:   "0192f0c4-8c1e-7000-8000-000000000001",
		RunID:     "0192f0c4-8c1e-7000-8000-000000000002",
		ProjectID: "0192f0c4-8c1e-7000-8000-000000000003",
		JobID:     "0192f0c4-8c1e-7000-8000-000000000004",
		EventType: "run_completed",
		Level:     "info",
		Message:   strings.Repeat("m", 200),
		Metadata:  "{}",
		CreatedAt: time.Unix(1_700_000_000, 0),
	}
	for range e.maxBufferRecords() {
		e.Enqueue(record)
	}
	return e, record
}

// EVT-224: every Enqueue on a stalled, full buffer drops the oldest record.
func BenchmarkExporterEnqueueStalled(b *testing.B) {
	b.Run("serial", func(b *testing.B) {
		e, record := newStalledExporter(b)
		b.ReportAllocs()
		for b.Loop() {
			e.Enqueue(record)
		}
	})
	b.Run("parallel", func(b *testing.B) {
		e, record := newStalledExporter(b)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				e.Enqueue(record)
			}
		})
	})
}
