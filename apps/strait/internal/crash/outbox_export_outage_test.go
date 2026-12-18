//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

const (
	exportLagMetric   = "strait_events_outbox_oldest_unexported_seconds"
	retentionWaitsLog = "retention is waiting for the analytics export"
)

// TestOutboxExportOutage cuts the processes off from ClickHouse, makes the events that wait
// hours old, and kills the leading relay meanwhile. The operator has to see the lag, nothing
// may be deleted before it was exported, and the catch-up has to go a batch at a time.
func TestOutboxExportOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(7*time.Minute))
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })
	analyticsURL, err := url.Parse(server.URL)
	require.NoError(t, err)
	proxy, err := newPostgresProxy(ctx, analyticsURL.Host)
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	direct := analyticsURL.Host
	analyticsURL.Host = proxy.Addr()

	s := startRelayStack(t, map[string]string{
		"CLICKHOUSE_ENABLED":        "true",
		"CLICKHOUSE_URL":            analyticsURL.String(),
		"CLICKHOUSE_DATABASE":       testutil.TestClickHouseDatabase,
		"CLICKHOUSE_EXPORT_ENABLED": "true",
	})
	analytics, err := s.ReadAnalytics(server.URL, testutil.TestClickHouseDatabase)
	require.NoError(t, err)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "export-outage"})
	require.NoError(t, err)

	t.Run("DUR-071 EVT-069 the lag shows, nothing is dropped, and the relay catches up without a stampede", func(t *testing.T) {
		const events = 1200
		p := s.leaderA(ctx, t)
		proxy.Cut()
		runs := relayRunIDs(events)
		publishRuns(ctx, t, p, runs...)
		requirePublished(ctx, t, p, time.Minute)
		// The database says when an event was made, so this is what hours of outage leave. The
		// last one is of a day that ended long enough ago to be pruned.
		require.NoError(t, s.relayExec(ctx, `UPDATE event_outbox SET created_at = now() - interval '7 hours' WHERE exported_at IS NULL`))
		threeDaysAgo := domain.RetentionCutoffID(time.Now().AddDate(0, 0, -3)).String()
		require.NoError(t, s.relayExec(ctx, `
			INSERT INTO event_outbox (id, project_id, topic, aggregate_type, aggregate_id, payload, created_at, published_at)
			SELECT $1, project_id, topic, aggregate_type, $2, payload || jsonb_build_object('run_id', $2::text), now() - interval '3 days', now()
			FROM event_outbox WHERE project_id = $3 AND topic = 'run.state_changed' LIMIT 1`,
			threeDaysAgo, runs[0]+"-old", p.ID))
		waiting := func(ctx context.Context) (int, error) {
			var n int
			err := s.DB.QueryRow(ctx, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND published_at IS NOT NULL AND exported_at IS NULL`, p.ID).Scan(&n)
			return n, err
		}
		before, err := relayRead(ctx, waiting)
		require.NoError(t, err)
		require.Equal(t, events+1, before)

		// Added only now: while the lag is short, a pass may rightly delete it.
		oldRun := uuid.Must(uuid.NewV7()).String()
		require.NoError(t, s.relayExec(ctx, `
			INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, created_at, finished_at)
			SELECT $1, id, project_id, 'completed', 1, 'manual', now() - interval '31 days', now() - interval '31 days' FROM jobs WHERE id = $2`,
			oldRun, jobID))
		t.Cleanup(func() { s.Exclude(oldRun) })

		// The successor prunes the outbox when it takes over, and a process that starts makes a
		// retention pass.
		_, err = s.KillRelayLeader(ctx, s.a)
		require.NoError(t, err)
		require.NoError(t, s.a.Start(ctx))
		_, _, err = relayWait(ctx, time.Minute, "a retention pass that waits", func(context.Context) (bool, error) {
			logs := strings.Join(append(s.a.LogTail(), s.b.LogTail()...), "\n")
			return strings.Contains(logs, retentionWaitsLog), nil
		}, func(waits bool) bool { return waits })
		require.NoError(t, err)
		_, _, err = relayWait(ctx, time.Minute, "the export lag on the metrics endpoint", func(ctx context.Context) (float64, error) {
			return s.Metric(ctx, s.b, exportLagMetric)
		}, func(age float64) bool { return age > (6 * time.Hour).Seconds() })
		require.NoError(t, err)
		after, err := relayRead(ctx, waiting)
		require.NoError(t, err)
		assert.Equal(t, before, after, "an event was dropped before it was exported")
		kept, err := relayRead(ctx, func(ctx context.Context) (int, error) {
			var n int
			err := s.DB.QueryRow(ctx, `SELECT count(*) FROM runs WHERE id = $1`, oldRun).Scan(&n)
			return n, err
		})
		require.NoError(t, err)
		assert.Equal(t, 1, kept, "a run was deleted while the export was behind")

		back := time.Now()
		proxy.Repoint(direct)
		_, took, err := relayWait(ctx, time.Minute, "the export to catch up", waiting, func(n int) bool { return n == 0 })
		require.NoError(t, err)
		exported, err := analytics.count(ctx, `SELECT uniqExact(run_id) FROM run_analytics WHERE project_id = ?`, p.ID)
		require.NoError(t, err)
		assert.Equal(t, events+1, exported, "every event reached the analytics store")
		require.NoError(t, analytics.client.Exec(ctx, `SYSTEM FLUSH LOGS`))
		inserts, err := analytics.count(ctx, `
			SELECT count() FROM system.query_log
			WHERE type = 'QueryFinish' AND query_kind = 'Insert' AND query LIKE '%run_analytics%' AND event_time >= toDateTime(?)`, back.Unix())
		require.NoError(t, err)
		assert.Positive(t, inserts)
		assert.LessOrEqual(t, inserts, 10, "the backlog goes in batches of 500, one after another")
		_, _, err = relayWait(ctx, time.Minute, "the lag to fall", func(ctx context.Context) (float64, error) {
			return s.Metric(ctx, s.b, exportLagMetric)
		}, func(age float64) bool { return age < time.Minute.Seconds() })
		require.NoError(t, err)

		// Retention goes on: a process that starts makes a pass.
		require.NoError(t, s.a.Restart(ctx))
		_, _, err = relayWait(ctx, time.Minute, "the old run to be deleted", func(ctx context.Context) (int, error) {
			var n int
			err := s.DB.QueryRow(ctx, `SELECT count(*) FROM runs WHERE id = $1`, oldRun).Scan(&n)
			return n, err
		}, func(n int) bool { return n == 0 })
		require.NoError(t, err)
		t.Logf("%d events exported %s after the store returned, in %d inserts", exported, took.Round(time.Millisecond), inserts)
	})

	t.Run("DUR-071 EVT-069 a relay that starts during the outage leaves its events to be exported", func(t *testing.T) {
		const events = 20
		p := s.leaderA(ctx, t)
		waiting := func(ctx context.Context) (int, error) {
			var n int
			err := s.DB.QueryRow(ctx, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND published_at IS NOT NULL AND exported_at IS NULL`, p.ID).Scan(&n)
			return n, err
		}

		proxy.Cut()
		_, err := s.KillRelayLeader(ctx, s.a)
		require.NoError(t, err)
		require.NoError(t, s.a.Start(ctx))
		_, err = s.KillRelayLeader(ctx, s.b)
		require.NoError(t, err)
		publishRuns(ctx, t, p, relayRunIDs(events)...)
		requirePublished(ctx, t, p, time.Minute)
		n, err := relayRead(ctx, waiting)
		require.NoError(t, err)
		assert.Equal(t, events, n, "an event was marked exported by a relay that cannot export")

		proxy.Repoint(direct)
		require.NoError(t, s.a.Restart(ctx))
		require.NoError(t, s.b.Start(ctx))
		_, _, err = relayWait(ctx, time.Minute, "the export to catch up", waiting, func(n int) bool { return n == 0 })
		require.NoError(t, err)
		exported, err := analytics.count(ctx, `SELECT uniqExact(run_id) FROM run_analytics WHERE project_id = ?`, p.ID)
		require.NoError(t, err)
		assert.Equal(t, events, exported)
	})
}
