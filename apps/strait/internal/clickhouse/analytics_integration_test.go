//go:build integration

package clickhouse_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/clickhouse"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The relay writes one row for each state an approval or an event wait reaches,
// and may write a row again. The queries count approvals and waits, not rows.
func TestAnalyticsCountsOnClickHouse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })
	client, err := clickhouse.New(clickhouse.Config{URL: server.URL, Database: testutil.TestClickHouseDatabase, Enabled: true}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	require.NoError(t, clickhouse.CreateSchema(ctx, client))

	exporter := clickhouse.NewExporter(client, clickhouse.ExporterConfig{Enabled: true}, nil)
	analytics := clickhouse.NewAnalyticsStore(client, nil)
	const project = "project-counts"
	at := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)

	approval := func(id, status string, decidedAfter time.Duration) clickhouse.WorkflowApprovalEventRecord {
		record := clickhouse.WorkflowApprovalEventRecord{
			ApprovalID: id, WorkflowRunID: "run", StepRunID: "step-" + id, ProjectID: project,
			Status: status, RequestedAt: at,
		}
		if decidedAfter > 0 {
			decided := at.Add(decidedAfter)
			record.ApprovedAt = &decided
		}
		return record
	}
	wait := func(id, status string) clickhouse.EventTriggerEventRecord {
		return clickhouse.EventTriggerEventRecord{
			TriggerID: id, EventKey: "key-" + id, ProjectID: project, SourceType: "workflow_step",
			Status: status, CreatedAt: at,
		}
	}
	require.NoError(t, exporter.Insert(ctx, []any{
		approval("approved", "pending", 0),
		approval("approved", "approved", 30*time.Second),
		approval("approved", "approved", 30*time.Second),
		approval("timed-out", "pending", 0),
		approval("timed-out", "timed_out", 0),
		approval("rejected", "pending", 0),
		approval("rejected", "rejected", time.Minute),
		approval("open", "pending", 0),
		approval("open", "pending", 0),
		wait("received", "waiting"),
		wait("received", "received"),
		wait("expired", "waiting"),
		wait("expired", "waiting"),
		wait("expired", "timed_out"),
	}))

	t.Run("EVT-220 approval statistics count each approval once, in its last state", func(t *testing.T) {
		stats, err := analytics.GetApprovalStats(ctx, project, at.Add(-time.Hour), at.Add(time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 4, stats.TotalRequested)
		assert.Equal(t, 1, stats.TotalApproved)
		assert.Equal(t, 1, stats.TotalTimedOut)
		assert.Equal(t, 1, stats.TotalPending)
		assert.InDelta(t, 30, stats.AvgApprovalTimeSecs, 0.001)
	})

	t.Run("EVT-220 a project with no approvals has zero statistics", func(t *testing.T) {
		stats, err := analytics.GetApprovalStats(ctx, "project-empty", at.Add(-time.Hour), at.Add(time.Hour))
		require.NoError(t, err)
		assert.Zero(t, *stats)
	})

	t.Run("EVT-220 event volume counts each wait once as created", func(t *testing.T) {
		volume, err := analytics.GetEventVolume(ctx, project, at.Add(-time.Hour), at.Add(time.Hour), "day")
		require.NoError(t, err)
		require.Len(t, volume, 1)
		assert.Equal(t, 2, volume[0].Created)
		assert.Equal(t, 1, volume[0].Received)
		assert.Equal(t, 1, volume[0].TimedOut)
	})
	t.Run("INS-012 a project with no received waits has zero latency", func(t *testing.T) {
		stats, err := analytics.GetEventLatency(ctx, "project-empty", at.Add(-time.Hour), at.Add(time.Hour))
		require.NoError(t, err)
		assert.Zero(t, *stats)
	})

	t.Run("INS-012 INS-090 a received wait written twice counts once toward latency", func(t *testing.T) {
		received := func(id string, waited time.Duration) clickhouse.EventTriggerEventRecord {
			return clickhouse.EventTriggerEventRecord{
				TriggerID: id, EventKey: "key-" + id, ProjectID: "project-latency", SourceType: "workflow_step",
				Status: "received", WaitDurationMs: uint64(waited.Milliseconds()), CreatedAt: at,
			}
		}
		require.NoError(t, exporter.Insert(ctx, []any{
			received("quick", time.Second),
			received("quick", time.Second),
			received("slow", 3*time.Second),
		}))

		stats, err := analytics.GetEventLatency(ctx, "project-latency", at.Add(-time.Hour), at.Add(time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 2, stats.Count)
		assert.InDelta(t, 2000, stats.AvgMs, 0.001)
		assert.InDelta(t, 2000, stats.P50Ms, 0.001)
	})
}
