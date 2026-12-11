package clickhouse

import (
	"bytes"
	"context"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// EVT-224: a stalled ClickHouse leaves the buffer at its cap, where Enqueue
// must cost the same as on an empty buffer: no copy of the buffer.
//
//nolint:paralleltest,tparallel // counts allocations, which other tests would disturb
func TestExporter_EnqueueAtCapDoesNotAllocate(t *testing.T) {
	e := NewExporter(&Client{}, ExporterConfig{Enabled: true, BatchSize: 100}, slog.New(slog.DiscardHandler))
	var record any = RunEventRecord{EventID: "evt-1", ProjectID: "proj-1", CreatedAt: time.Now()}
	for range e.maxBufferRecords() {
		require.True(t, e.Enqueue(record))
	}

	allocs := testing.AllocsPerRun(100, func() { e.Enqueue(record) })

	assert.Zero(t, allocs)
	assert.Equal(t, e.maxBufferRecords(), e.PendingCount())
}

// EVT-224: dropping the oldest keeps the newest records in order however many
// times the buffer has turned over.
func TestExporter_OverflowKeepsTheNewestInOrder(t *testing.T) {
	t.Parallel()

	e := NewExporter(&Client{}, ExporterConfig{Enabled: true, BatchSize: 7}, slog.New(slog.DiscardHandler))
	for i := range 1000 {
		require.True(t, e.Enqueue(i))
	}

	pending := e.PendingSnapshot()
	require.Len(t, pending, 70)
	for i, record := range pending {
		assert.Equal(t, 930+i, record)
	}
}

// EVT-224: every dropped record is counted with its reason, and the drops are
// logged once per flush, never per record.
func TestExporter_DropsAreCountedByReasonAndLoggedOncePerFlush(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	reader := sdkmetric.NewManualReader()
	counter, err := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test").Int64Counter("dropped")
	require.NoError(t, err)
	e := NewExporter(&Client{}, ExporterConfig{Enabled: true, BatchSize: 1, MaxBufferBytes: 1 << 20},
		slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))).
		WithMetrics(&ExporterMetrics{DroppedRecords: counter})

	for range 25 {
		require.True(t, e.Enqueue(RunEventRecord{EventID: "evt"}))
	}
	require.False(t, e.Enqueue(RunEventRecord{Message: strings.Repeat("x", 2<<20)}))
	assert.Empty(t, logs.String(), "Enqueue must not log")

	e.flush(context.Background())
	assert.Equal(t, 1, strings.Count(logs.String(), "\n"), logs.String())
	assert.Contains(t, logs.String(), `"dropped":16`)

	e.client = newFailingClient(t)
	e.Enqueue(RunEventRecord{EventID: "doomed"})
	for range maxFlushRetries + 1 {
		e.flush(context.Background())
	}

	assert.Equal(t, map[string]int64{"overflow": 15, "oversize": 1, "flush_failed": 1}, droppedByReason(t, reader))
}

func droppedByReason(t *testing.T, reader sdkmetric.Reader) map[string]int64 {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))
	byReason := map[string]int64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, point := range sum.DataPoints {
				reason, _ := point.Attributes.Value(attribute.Key("reason"))
				byReason[reason.AsString()] += point.Value
			}
		}
	}
	return byReason
}

// EVT-220: the byte cap holds only if every record type counts each string it
// carries.
func TestRecordSizeCountsEveryStringField(t *testing.T) {
	t.Parallel()

	const fieldLen = 1000
	for _, zero := range []any{
		RunEventRecord{},
		RunAnalyticsRecord{},
		WorkflowApprovalEventRecord{},
		JobMetadataRecord{},
		EventTriggerEventRecord{},
		WorkflowRunAnalyticsRecord{},
		WorkflowStepAnalyticsRecord{},
		WebhookDeliveryEventRecord{},
		BillingEventRecord{},
	} {
		t.Run(reflect.TypeOf(zero).Name(), func(t *testing.T) {
			t.Parallel()
			filled := reflect.New(reflect.TypeOf(zero)).Elem()
			stringFields := 0
			for _, field := range filled.Fields() {
				if field.Kind() == reflect.String {
					field.SetString(strings.Repeat("x", fieldLen))
					stringFields++
				}
			}

			grown := estimateRecordBytes(filled.Interface()) - estimateRecordBytes(zero)

			assert.Equal(t, stringFields*fieldLen, grown)
		})
	}
}
