//go:build loadtest && integration

package loadtest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// TestExportLag is EVT-227: with the analytics export on, runs triggered at a steady rate announce their
// moves through the outbox, and every outbox row is exported to ClickHouse with a p99 lag from its commit
// (created_at) to exported_at under the bound.
func TestExportLag(t *testing.T) {
	rate := envInt("LOADTEST_EXPORT_RATE", 50)                          // runs triggered each second
	duration := envDuration("LOADTEST_EXPORT_DURATION", 20*time.Second) // full: 100/s for 10 minutes
	bound := envDuration("LOADTEST_EXPORT_LAG_P99", 60*time.Second)
	drain := envDuration("LOADTEST_EXPORT_DRAIN", 3*time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	clickhouse, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, clickhouse.Terminate(context.Background())) })

	stack := startP0Stack(t, map[string]string{
		"CLICKHOUSE_ENABLED":        "true",
		"CLICKHOUSE_EXPORT_ENABLED": "true",
		"CLICKHOUSE_URL":            clickhouse.URL,
		"CLICKHOUSE_DATABASE":       testutil.TestClickHouseDatabase,
	})
	ensureWritesProject(t, stack)
	jobID := stack.createHTTPJob(t, "evt-227-export")

	began := time.Now()
	res := stack.attackTriggers(t, jobID, p0Load{Name: "export-lag", Rate: rate, Duration: duration})
	require.NotEmpty(t, res.Samples, "no trigger was accepted: %s", res.FirstError)

	var total, exported int
	deadline := time.Now().Add(drain)
	for {
		require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(), `
			SELECT count(*), count(exported_at) FROM event_outbox WHERE created_at >= $1`, began).Scan(&total, &exported))
		if (total > 0 && exported == total) || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Second)
	}

	var p50, p99, most float64
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(), `
		SELECT coalesce(percentile_cont(0.5) WITHIN GROUP (ORDER BY lag), 0),
		       coalesce(percentile_cont(0.99) WITHIN GROUP (ORDER BY lag), 0),
		       coalesce(max(lag), 0)
		FROM (SELECT extract(epoch FROM exported_at - created_at) AS lag
		      FROM event_outbox WHERE created_at >= $1 AND exported_at IS NOT NULL) l`, began).Scan(&p50, &p99, &most))
	p99Lag := time.Duration(p99 * float64(time.Second))
	t.Logf("EVT-227 %d runs at %d/s for %s: outbox rows=%d exported=%d; lag p50=%.2fs p99=%.2fs max=%.2fs (bound %s)",
		len(res.Samples), rate, duration, total, exported, p50, p99, most, bound)
	assert.Positive(t, total, "EVT-227: the runs wrote no outbox rows")
	assert.Equal(t, total, exported, "EVT-227: outbox rows were not exported within %s", drain)
	assert.Less(t, p99Lag, bound, "EVT-227: the export lag p99 is over the bound")
	assert.True(t, stack.alive())
}
