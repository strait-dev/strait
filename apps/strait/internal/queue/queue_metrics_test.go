package queue

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// Unit tests for queue metrics. The singleton uses a nop meter when
// no OTEL SDK is registered, which is the state during plain `go test`.

func TestMetrics_SingletonIsShared(t *testing.T) {
	t.Parallel()
	a, err := Metrics()
	require.NoError(t, err)

	b, err := Metrics()
	require.NoError(t, err)
	assert.Equal(t,
		b, a)
}

func TestRecordPartitionStats_NilSafe(t *testing.T) {
	t.Parallel()
	var m *QueueMetrics
	// Must not panic.
	m.RecordPartitionStats(context.Background(), "runs", PartitionStats{LiveTuples: 10})
}

func TestRecordPartitionStats_HotRatioNoDivByZero(t *testing.T) {
	t.Parallel()
	m, err := Metrics()
	require.NoError(t, err)

	// TotalUpdates=0 must not panic, must not record a ratio.
	m.RecordPartitionStats(context.Background(), "run_slots", PartitionStats{
		LiveTuples:   100,
		TotalUpdates: 0,
		HotUpdates:   0,
	})
}

func TestRecordPartitionStats_BasicRatio(t *testing.T) {
	t.Parallel()
	m, err := Metrics()
	require.NoError(t, err)

	m.RecordPartitionStats(context.Background(), "runs", PartitionStats{
		LiveTuples:     500,
		DeadTuples:     50,
		TotalUpdates:   200,
		HotUpdates:     160,
		DeadTupleRatio: 0.0909,
	})
}

func TestPartitionMetricLabelBoundsPartitionNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		partition string
		want      string
	}{
		{name: "runs", partition: "runs", want: "runs"},
		{name: "attempts", partition: "run_attempts", want: "run_attempts"},
		{name: "empty", partition: "", want: "unknown"},
		{name: "tenant controlled", partition: "runs_project_a", want: "other"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.Equal(t, tt.want, partitionMetricLabel(tt.partition))
		})
	}
}

//nolint:paralleltest // resets a package metrics singleton
func TestResetMetricsForTest_AllowsReinit(t *testing.T) {
	m1, err := Metrics()
	require.NoError(t, err)

	ResetMetricsForTest()
	m2, err := Metrics()
	require.NoError(t, err)
	assert.NotSame(t, m1, m2)
}

//nolint:paralleltest // resets a package metrics singleton
func TestQueueMetrics_AllFieldsInitialized(t *testing.T) {
	ResetMetricsForTest()
	defer ResetMetricsForTest()

	m, err := Metrics()
	require.NoError(t, err)

	rv := reflect.ValueOf(m).Elem()
	rt := rv.Type()
	for i := range rt.NumField() {
		f := rv.Field(i)
		assert.False(t,
			f.IsNil(),
		)
	}
}

func TestQueueMetrics_NoBannedFieldNames(t *testing.T) {
	t.Parallel()
	banned := map[string]struct{}{
		"ProjectID": {},
		"JobID":     {},
		"RunID":     {},
		"UserID":    {},
		"OrgID":     {},
	}

	for _, f := range reflect.VisibleFields(reflect.TypeFor[QueueMetrics]()) {
		if _, ok := banned[f.Name]; ok {
			assert.Failf(t, "test failure",

				"QueueMetrics should not have field %q (high-cardinality label risk)", f.Name)
		}
	}
}

//nolint:paralleltest // swaps the global meter provider
func TestPgQueBackgroundErrorIncrementsBoundedCounter(t *testing.T) {
	reader := setupQueueMetricsReader(t)

	q := NewPgQueQueue(&mockDBTX{}, nil, PgQueConfig{})
	q.logBackgroundError(context.Background(), "ticker", "pgque ticker failed", errors.New("tick failed"))
	q.logBackgroundError(context.Background(), "route:tenant-a", "pgque custom failed", errors.New("custom failed"))
	require.EqualValues(t, 1, pgQueBackgroundErrorSum(t,
		reader,
		"ticker"))
	require.EqualValues(t, 1, pgQueBackgroundErrorSum(t,
		reader,
		"other"))
}

//nolint:paralleltest // swaps the global meter provider
func TestPgQueConsumerLagRecordsGauge(t *testing.T) {
	reader := setupQueueMetricsReader(t)

	recordPgQueConsumerLag(context.Background(), 17)

	require.Equal(t, int64(17), pgQueConsumerLagValue(t, reader))
}

func setupQueueMetricsReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	oldProvider := otel.GetMeterProvider()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(provider)
	ResetMetricsForTest()

	t.Cleanup(func() {
		ResetMetricsForTest()
		otel.SetMeterProvider(oldProvider)
		require.NoError(t, provider.
			Shutdown(context.Background()))
	})
	return reader
}

func pgQueBackgroundErrorSum(t *testing.T, reader *sdkmetric.ManualReader, operation string) int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.
		Collect(context.
			Background(), &rm))

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "strait_queue_pgque_background_errors_total" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			require.True(t,
				ok)

			var total int64
			for _, dp := range data.DataPoints {
				if queueMetricAttrEq(dp.Attributes, "operation", operation) {
					total += dp.Value
				}
			}
			return total
		}
	}
	return 0
}

func pgQueConsumerLagValue(t *testing.T, reader *sdkmetric.ManualReader) int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "strait_queue_pgque_consumer_lag_ticks" {
				continue
			}
			data, ok := m.Data.(metricdata.Gauge[int64])
			require.Truef(t, ok, "pgque consumer lag data = %T, want Gauge[int64]", m.Data)
			if len(data.DataPoints) == 0 {
				return 0
			}
			return data.DataPoints[len(data.DataPoints)-1].Value
		}
	}
	return 0
}

func queueMetricAttrEq(set attribute.Set, key, want string) bool {
	got, ok := set.Value(attribute.Key(key))
	return ok && got.AsString() == want
}

func TestRecordPartitionStats_AllGaugesExercised(t *testing.T) {
	t.Parallel()
	m, err := Metrics()
	require.NoError(t, err)

	m.RecordPartitionStats(context.Background(), "runs", PartitionStats{
		LiveTuples:     1000,
		DeadTuples:     100,
		TotalUpdates:   500,
		HotUpdates:     400,
		DeadTupleRatio: 0.0909,
	})
}

func TestRecordPartitionStats_ZeroLiveTuples(t *testing.T) {
	t.Parallel()
	m, err := Metrics()
	require.NoError(t, err)

	m.RecordPartitionStats(context.Background(), "run_events", PartitionStats{
		LiveTuples:     0,
		DeadTuples:     0,
		TotalUpdates:   0,
		HotUpdates:     0,
		DeadTupleRatio: 0,
	})
}

func TestRecordPartitionStats_MaxValues(t *testing.T) {
	t.Parallel()
	m, err := Metrics()
	require.NoError(t, err)

	m.RecordPartitionStats(context.Background(), "run_attempts", PartitionStats{
		LiveTuples:     1<<62 - 1,
		DeadTuples:     1<<62 - 1,
		TotalUpdates:   1<<62 - 1,
		HotUpdates:     1<<62 - 1,
		DeadTupleRatio: 0.999,
	})
}

func TestPartitionMetricLabel_BoundsCardinality(t *testing.T) {
	t.Parallel()
	tests := map[string]string{
		"runs":              "runs",
		"run_attempts":      "run_attempts",
		"run_slots":         "run_slots",
		"run_events":        "run_events",
		"":                  "unknown",
		"customer_123_runs": "other",
		"runs_p2026_04":     "other",
	}
	for partition, want := range tests {
		assert.Equal(t,
			want, partitionMetricLabel(partition))
	}
}

func TestPartitionMetricLabel_FuzzSeedsCollapseUnboundedNames(t *testing.T) {
	t.Parallel()
	for _, table := range []string{
		"runs_p2026_04",
		"runs_p2027_05",
		"tenant_a_jobs",
		"tenant_b_jobs",
		"tenant_c_jobs",
	} {
		assert.Equal(t, "other", partitionMetricLabel(table))
	}
}

// FuzzPartitionLabelCardinality ensures arbitrary partition label values
// never cause the recorder to panic and always collapses to the bounded label set.
func FuzzPartitionLabelCardinality(f *testing.F) {
	f.Add("runs")
	f.Add("run_attempts")
	f.Add("")
	f.Add("!!drop!!")
	f.Fuzz(func(t *testing.T, label string) {
		if len(label) > 256 {
			return
		}
		got := partitionMetricLabel(label)
		allowed := map[string]bool{
			"runs":         true,
			"run_attempts": true,
			"run_slots":    true,
			"run_events":   true,
			"unknown":      true,
			"other":        true,
		}
		require.True(t,
			allowed[got])

		m, err := Metrics()
		require.NoError(t, err)

		defer func() {
			require.Nil(t, recover())
		}()
		m.RecordPartitionStats(context.Background(), label, PartitionStats{
			LiveTuples:   10,
			DeadTuples:   1,
			TotalUpdates: 5,
			HotUpdates:   4,
		})
	})
}

func pgQueReturnedEventsSum(t *testing.T, reader *sdkmetric.ManualReader, reason string) int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "strait_queue_pgque_returned_events_total" {
				continue
			}
			data, ok := m.Data.(metricdata.Sum[int64])
			require.Truef(t, ok, "returned events data = %T, want Sum[int64]", m.Data)
			for _, dp := range data.DataPoints {
				if queueMetricAttrEq(dp.Attributes, "reason", reason) {
					total += dp.Value
				}
			}
		}
	}
	return total
}

// TestPgQueReturnedEventsAreCounted pins RUNS-185: events a claim leaves behind
// are counted by why they went back, and only once the return was written. It is
// serial because it installs a global meter provider.
//
//nolint:paralleltest // swaps the global meter provider
func TestPgQueReturnedEventsAreCounted(t *testing.T) {
	reader := setupQueueMetricsReader(t)
	var execErr error
	db := &mockDBTX{execFn: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
		return pgconn.CommandTag{}, execErr
	}}
	q := NewPgQueQueue(db, NewPostgresRunWriter(db), PgQueConfig{})

	q.nackReserved(context.Background(), 7, []int64{1, 2, 3}, pgQueReturnNotClaimable)
	q.nackReserved(context.Background(), 7, []int64{4}, pgQueReturnInvalid)
	q.nackReserved(context.Background(), 7, nil, pgQueReturnInvalid)
	execErr = errors.New("connection lost")
	q.nackReserved(context.Background(), 7, []int64{5, 6}, pgQueReturnNotClaimable)

	assert.Equal(t, int64(3), pgQueReturnedEventsSum(t, reader, "not_claimable"))
	assert.Equal(t, int64(1), pgQueReturnedEventsSum(t, reader, "invalid"))
	assert.Equal(t, int64(1), pgQueBackgroundErrorSum(t, reader, "nack"), "a failed return is a background error")
}
