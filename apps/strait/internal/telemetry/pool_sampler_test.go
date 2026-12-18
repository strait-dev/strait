package telemetry

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/testutil/tasks"
)

// scrapePools returns every value of a scrape under "name pool".
func scrapePools(t *testing.T, reader *sdkmetric.ManualReader) map[string]float64 {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &collected))
	values := map[string]float64{}
	for _, scope := range collected.ScopeMetrics {
		for _, instrument := range scope.Metrics {
			switch data := instrument.Data.(type) {
			case metricdata.Gauge[int64]:
				addPoolPoints(values, instrument.Name, data.DataPoints)
			case metricdata.Sum[int64]:
				addPoolPoints(values, instrument.Name, data.DataPoints)
			case metricdata.Sum[float64]:
				addPoolPoints(values, instrument.Name, data.DataPoints)
			}
		}
	}
	return values
}

func addPoolPoints[N int64 | float64](values map[string]float64, name string, points []metricdata.DataPoint[N]) {
	for _, point := range points {
		pool, _ := point.Attributes.Value("pool")
		values[name+" "+pool.AsString()] = float64(point.Value)
	}
}

//nolint:paralleltest // It replaces the meter provider of the process.
func TestOBS023_DatabasePoolGauges(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	synctest.Test(t, func(t *testing.T) {
		stats := map[string]poolStat{
			"api":     {acquired: 3, idle: 2, total: 5, maxConns: 10, waits: 4, waited: 2 * time.Second},
			"trigger": {acquired: -1, idle: -1, total: -1, maxConns: -1, waits: -1, waited: -time.Second},
		}
		ctx, cancel := context.WithCancel(t.Context())
		group := tasks.New(t)
		for name := range stats {
			sampler, err := NewPoolSampler(nil, time.Hour, nil)
			require.NoError(t, err)
			sampler.Named(name)
			sampler.stat = func() poolStat { return stats[name] }
			group.Go(func() { sampler.Run(ctx) })
		}
		synctest.Wait()

		want := func(acquired, idle, waits, waited float64) map[string]float64 {
			return map[string]float64{
				"strait_db_pool_acquired_conns api":                 acquired,
				"strait_db_pool_idle_conns api":                     idle,
				"strait_db_pool_total_conns api":                    acquired + idle,
				"strait_db_pool_max_conns api":                      10,
				"strait_db_pool_acquire_waits_total api":            waits,
				"strait_db_pool_acquire_wait_seconds_total api":     waited,
				"strait_db_pool_acquired_conns trigger":             0,
				"strait_db_pool_idle_conns trigger":                 0,
				"strait_db_pool_total_conns trigger":                0,
				"strait_db_pool_max_conns trigger":                  0,
				"strait_db_pool_acquire_waits_total trigger":        0,
				"strait_db_pool_acquire_wait_seconds_total trigger": 0,
			}
		}
		assert.Equal(t, want(3, 2, 4, 2), scrapePools(t, reader), "OBS-023 each pool under its name, below zero as zero")

		stats["api"] = poolStat{acquired: 10, total: 10, maxConns: 10, waits: 9, waited: 5 * time.Second}
		assert.Equal(t, want(10, 0, 9, 5), scrapePools(t, reader), "OBS-023 the next scrape reads the pool again")

		cancel()
		group.Wait()
		assert.Empty(t, scrapePools(t, reader), "OBS-023 a stopped sampler reports nothing")
	})
}

func TestOBS023_PoolSamplerReadsTheDriver(t *testing.T) {
	t.Parallel()
	cfg, err := pgxpool.ParseConfig("postgres://user:pass@127.0.0.1:1/db?sslmode=disable&pool_max_conns=7")
	require.NoError(t, err)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	assert.EqualValues(t, 7, readPool(pool).maxConns)
}
