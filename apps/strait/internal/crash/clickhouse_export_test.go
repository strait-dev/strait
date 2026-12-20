//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/testutil"
)

const (
	// defaultExportKills is the kill count when STRAIT_CRASH_KILLS is unset: each
	// of the two points fires four times, and every block of them starts with
	// SIGKILLs that arm both relays.
	defaultExportKills = 12

	// exportSettleBound is how long the export may take to catch up after the last
	// kill: a takeover, and the longest wait between two passes.
	exportSettleBound = RelayFailoverBound + 2*time.Minute
)

var exportPoints = []crashpoint.Point{crashpoint.ExportAfterWriteDown, crashpoint.ExportAfterInsert}

// exportStack is two relays that export to a ClickHouse server.
type exportStack struct {
	relayStack

	analytics *Analytics
	jobID     string
}

func startExportStack(ctx context.Context, t *testing.T) exportStack {
	t.Helper()
	server := startClickHouse(ctx, t)
	return startExportStackAt(ctx, t, server, server.URL)
}

func startClickHouse(ctx context.Context, t *testing.T) *testutil.TestClickHouse {
	t.Helper()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })
	return server
}

// startExportStackAt gives the processes exportURL as the address of the server.
func startExportStackAt(ctx context.Context, t *testing.T, server *testutil.TestClickHouse, exportURL string) exportStack {
	t.Helper()
	s := Start(t, Config{
		Processes: RelayProcesses(nil),
		Endpoint:  EndpointConfig{Dedupe: true},
		Env: map[string]string{
			"CLICKHOUSE_ENABLED":        "true",
			"CLICKHOUSE_URL":            exportURL,
			"CLICKHOUSE_DATABASE":       testutil.TestClickHouseDatabase,
			"CLICKHOUSE_EXPORT_ENABLED": "true",
		},
	})
	analytics, err := s.ReadAnalytics(server.URL, testutil.TestClickHouseDatabase)
	require.NoError(t, err)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "export-kills"})
	require.NoError(t, err)
	return exportStack{
		Stack: s, a: s.Process("relay-a"), b: s.Process("relay-b"),
		analytics: analytics, jobID: jobID,
	}
}

func (s exportStack) countRows(ctx context.Context, query string) (int, error) {
	return relayRead(ctx, func(ctx context.Context) (int, error) {
		var n int
		err := s.DB.QueryRow(ctx, query, s.ProjectID()).Scan(&n)
		return n, err
	})
}

// waitExported waits until every published event is marked and no batch is open.
func (s exportStack) waitExported(ctx context.Context, t *testing.T) {
	t.Helper()
	_, _, err := relayWait(ctx, exportSettleBound, "the export to catch up", func(ctx context.Context) (int, error) {
		return s.countRows(ctx, `SELECT (SELECT count(*) FROM event_outbox WHERE project_id = $1 AND exported_at IS NULL)
			+ (SELECT count(*) FROM event_export_batch)`)
	}, func(n int) bool { return n == 0 })
	require.NoError(t, err)
}

// assertExportedOnce compares ClickHouse with Postgres: one row for each run and
// each timeline event, and daily sums that count each run once.
func (s exportStack) assertExportedOnce(ctx context.Context, t *testing.T, runs int) {
	t.Helper()
	timeline, err := s.countRows(ctx, `SELECT count(*) FROM run_events e JOIN runs r ON r.id = e.run_id WHERE r.project_id = $1`)
	require.NoError(t, err)
	require.Positive(t, timeline)
	dead, err := s.countRows(ctx, `SELECT count(*) FROM event_export_dead WHERE project_id = $1`)
	require.NoError(t, err)
	assert.Zero(t, dead, "nothing is set aside")
	for _, c := range []struct {
		what, query string
		want        int
	}{
		{"run rows", `SELECT count() FROM run_analytics WHERE project_id = ?`, runs},
		{"runs", `SELECT uniqExact(run_id) FROM run_analytics WHERE project_id = ?`, runs},
		{"runs in the daily sums", `SELECT sum(total) FROM run_stats_daily WHERE project_id = ?`, runs},
		{"completed runs in the daily sums", `SELECT sum(completed) FROM run_stats_daily WHERE project_id = ?`, runs},
		{"runs in the daily costs", `SELECT sum(run_count) FROM cost_daily WHERE project_id = ?`, runs},
		{"timeline rows", `SELECT count() FROM run_events WHERE project_id = ?`, timeline},
		{"timeline events", `SELECT uniqExact(event_id) FROM run_events WHERE project_id = ?`, timeline},
	} {
		got, err := s.analytics.count(ctx, c.query, s.ProjectID())
		require.NoError(t, err)
		assert.Equal(t, c.want, got, c.what)
	}
}

// TestClickHouseExportKill kills the leading relay once at each moment of a batch.
// The successor sends the batch again, and ClickHouse has each row once.
func TestClickHouseExportKill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	s := startExportStack(ctx, t)
	runs := 0
	trigger := func(t *testing.T) {
		t.Helper()
		_, err := s.TriggerRun(ctx, s.jobID, fmt.Sprintf("export-%d", runs))
		require.NoError(t, err)
		runs++
	}

	t.Run("EVT-045 a relay killed while ClickHouse works on its insert leaves one row", func(t *testing.T) {
		// A view that sleeps keeps the insert under way, with the row already in the table.
		require.NoError(t, s.analytics.client.Exec(ctx, `CREATE TABLE slow (n UInt8) ENGINE = MergeTree ORDER BY n`))
		require.NoError(t, s.analytics.client.Exec(ctx, `CREATE MATERIALIZED VIEW slow_mv TO slow AS SELECT sleepEachRow(2.5) AS n FROM run_analytics`))
		require.NoError(t, s.ElectRelay(ctx, s.a, s.b))
		trigger(t)
		_, _, err := relayWait(ctx, time.Minute, "an insert under way", func(ctx context.Context) (int, error) {
			return s.analytics.count(ctx, `SELECT count() FROM system.processes WHERE query LIKE 'INSERT INTO run_analytics%'`)
		}, func(n int) bool { return n > 0 })
		require.NoError(t, err)
		require.NoError(t, s.a.Kill())
		open, err := relayRead(ctx, func(ctx context.Context) (n int, err error) {
			err = s.DB.QueryRow(ctx, `SELECT count(*) FROM event_export_batch WHERE batch_id IS NOT NULL`).Scan(&n)
			return n, err
		})
		require.NoError(t, err)
		assert.Equal(t, 1, open, "the kill left the batch open")
		require.NoError(t, s.analytics.client.Exec(ctx, `DROP VIEW slow_mv`))

		s.waitExported(ctx, t)
		s.assertExportedOnce(ctx, t, runs)
	})

	for _, tc := range []struct {
		name  string
		point crashpoint.Point
	}{
		{"DUR-069 a relay killed before its insert loses nothing", crashpoint.ExportAfterWriteDown},
		{"EVT-046 a relay killed after its insert and before the mark leaves one row", crashpoint.ExportAfterInsert},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.a.SetEnv(crashpoint.EnvVar, string(tc.point))
			require.NoError(t, s.ElectRelay(ctx, s.a, s.b))
			s.a.UnsetEnv(crashpoint.EnvVar)
			before := s.a.CrashpointHits()[tc.point]
			trigger(t)
			_, _, err := relayWait(ctx, time.Minute, "the relay to kill itself", func(context.Context) (int, error) {
				return s.a.CrashpointHits()[tc.point], nil
			}, func(n int) bool { return n > before })
			require.NoError(t, err)

			s.waitExported(ctx, t)
			s.assertExportedOnce(ctx, t, runs)
		})
	}
}

// TestClickHouseExportStartsDuringOutage starts every process while ClickHouse is
// down and has no tables. They serve runs, lose no event, and export once the server
// answers, with no restart.
func TestClickHouseExportStartsDuringOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	server := startClickHouse(ctx, t)
	exportURL, err := url.Parse(server.URL)
	require.NoError(t, err)
	direct := exportURL.Host
	proxy, err := newPostgresProxy(ctx, direct)
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	proxy.Cut()
	exportURL.Host = proxy.Addr()
	s := startExportStackAt(ctx, t, server, exportURL.String())

	t.Run("EVT-069 EVT-224 processes that started without ClickHouse export once it answers", func(t *testing.T) {
		const runs = 5
		accepted := make(map[string]string, runs)
		for i := range runs {
			key := fmt.Sprintf("outage-%d", i)
			run, err := s.TriggerRun(ctx, s.jobID, key)
			require.NoError(t, err)
			accepted[key] = run
		}
		_, err := s.WaitFinished(ctx, accepted, recoveryBound)
		require.NoError(t, err, "runs do not wait for ClickHouse")
		_, _, err = relayWait(ctx, time.Minute, "the finished runs to be published", func(ctx context.Context) (int, error) {
			return s.countRows(ctx, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND published_at IS NULL`)
		}, func(n int) bool { return n == 0 })
		require.NoError(t, err)
		waiting, err := s.countRows(ctx, `SELECT count(DISTINCT aggregate_id) FROM event_outbox WHERE project_id = $1 AND exported_at IS NULL`)
		require.NoError(t, err)
		assert.Equal(t, runs, waiting, "an event was marked exported while nothing could be exported")
		tables, err := s.analytics.count(ctx, `SELECT count() FROM system.tables WHERE database = ?`, testutil.TestClickHouseDatabase)
		require.NoError(t, err)
		require.Zero(t, tables, "a process reached ClickHouse before it was up")
		starts := []int{s.a.Starts(), s.b.Starts()}

		proxy.Repoint(direct)
		s.waitExported(ctx, t)
		s.assertExportedOnce(ctx, t, runs)
		assert.Equal(t, starts[0], s.a.Starts(), "relay-a was restarted")
		assert.Equal(t, starts[1], s.b.Starts(), "relay-b was restarted")
	})
}

// TestClickHouseExportKills kills whichever relay exports, at both points and again
// and again, under a steady load of runs.
func TestClickHouseExportKills(t *testing.T) {
	kills := KillsFromEnv(t, defaultExportKills)
	seed := SeedFromEnv(t, defaultCrashSeed)
	ctx, cancel := context.WithTimeout(context.Background(),
		testTimeout(time.Duration(kills)*RelayFailoverBound+recoveryBound+exportSettleBound+10*time.Minute))
	defer cancel()
	s := startExportStack(ctx, t)

	load := s.StartLoad(ctx, LoadConfig{JobID: s.jobID, Rate: 20})
	relays := []*Process{s.a, s.b}
	stats, killErr := RunSharedKills(ctx, SharedKillPlan{Kills: kills, Targets: relays, Points: exportPoints, BlockLen: len(relays), Seed: seed})
	accepted, _ := load.Stop()
	require.NoError(t, killErr, "seed %d: %s", seed, stats)
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	s.waitExported(ctx, t)
	t.Logf("seed %d kill loop: %s", seed, stats)
	t.Logf("runs: %s", rep)

	t.Run("DUR-069 the kill loop saw only the kills it caused and fired both export points", func(t *testing.T) {
		assert.Equal(t, kills, stats.Total, stats.String())
		assert.Zero(t, stats.Unexpected, "processes exited without a kill: %s", stats)
		for _, point := range exportPoints {
			assert.Positive(t, stats.ByPoint[point], "kill point %s never fired: %s", point, stats)
		}
	})

	t.Run("DUR-069 INS-090 ClickHouse has each run and timeline event once, in the rows and in the daily sums", func(t *testing.T) {
		runs, err := s.Runs(ctx)
		require.NoError(t, err)
		require.Greater(t, len(runs), kills)
		s.assertExportedOnce(ctx, t, len(runs))
	})
}
