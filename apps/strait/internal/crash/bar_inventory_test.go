//go:build crash

//nolint:paralleltest,tparallel // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// p3CrashBar is one line of the P3 exit check (plan section 5) that a crash test
// proves, and the test that proves it.
type p3CrashBar struct {
	// Item is the bar item it belongs to.
	Item string
	// ID is the coverage row, and appears in the name of a t.Run of Test.
	ID   string
	File string
	Test string
}

// p3CrashBars lists every crash and kill bar P3 must pass at exit. A bar proved
// outside this package (the loadtest, scheduler, store and unit rows of plan
// section 5) is not here.
var p3CrashBars = []p3CrashBar{
	{"1,000 hard kills, zero lost runs", "DUR-001", "p3_bar_test.go", "TestP3BarJobKills"},
	{"1,000 hard kills, zero lost runs", "DUR-001", "p0_bar_test.go", "TestP0BarJobKills"},
	{"1,000 hard kills, zero lost runs", "RUNS-272", "runs_engine_kill_test.go", "TestRunsEngineKilledAtRandomPoints"},
	{"zero repeated actions when the key is honored", "DUR-002", "p3_bar_test.go", "TestP3BarJobKills"},
	{"zero repeated actions when the key is honored", "DUR-018", "dispatch_test.go", "TestDispatchKilledBeforeResultSaved"},
	{"zero repeated actions when the key is honored", "DUR-030", "kill_matrix_pipelines_test.go", "TestDUR030PipelineKilledBeforeResultSaved"},
	{"zero repeated actions when the key is honored", "DISP-075", "dispatch_test.go", "TestDispatchKilledBeforeResultSaved"},
	{"zero repeated actions when the key is honored", "DISP-159", "dispatch_test.go", "TestDispatchKilledBeforeResultSaved"},
	{"repeats carry the same key", "DUR-003", "p3_bar_test.go", "TestP3BarJobKills"},
	{"repeats carry the same key", "WRK-076", "gateway_test.go", "TestGatewayLostWorkerKeepsKey"},
	{"every run finishes", "DUR-004", "p3_bar_test.go", "TestP3BarJobKills"},
	{"every run finishes", "DUR-004", "p0_bar_test.go", "TestP0BarJobKills"},
	{"every run finishes", "DUR-061", "runs_crash_attempts_test.go", "TestRunLosingEveryAttemptEndsDeadLetterCrash"},
	{"every run finishes", "RUNS-269", "runs_crash_attempts_test.go", "TestRunLosingEveryAttemptEndsDeadLetterCrash"},
	{"every run finishes", "DUR-090", "waits_test.go", "TestRunDeadlinesAcrossCrash"},
	{"every run finishes", "DUR-086", "runs_retry_long_test.go", "TestRunsLongRetryDelay"},
	{"known engine bugs fixed, gates removed", "DUR-046", "kill_matrix_jobs_test.go", "TestJobWorkerStaleReconnect"},
	{"known engine bugs fixed, gates removed", "DUR-062", "kill_matrix_jobs_test.go", "TestJobCountersAfterKills"},
	{"known engine bugs fixed, gates removed", "DUR-057", "kill_matrix_jobs_test.go", "TestJobCronOverlapUnderCrash"},
	{"known engine bugs fixed, gates removed", "DUR-059", "kill_matrix_jobs_test.go", "TestJobCronOverlapUnderCrash"},
	{"trigger survives kills", "DUR-013", "kill_matrix_jobs_test.go", "TestJobTriggerKilledBeforeEnqueueCommit"},
	{"trigger survives kills", "RUNS-018", "runs_trigger_test.go", "TestJobRunsTriggerKilledAfterCommit"},
	{"trigger survives kills", "RUNS-267", "runs_shared_txn_test.go", "TestJobRunsAndReadyEventsUnderRandomKills"},
	{"trigger survives kills", "DUR-079", "kill_matrix_jobs_test.go", "TestJobTriggerResponseLost"},
	{"stalled engine cannot write late", "RUNS-274", "runs_zombie_test.go", "TestJobRunsStalledClaimHolder"},
	{"stalled engine cannot write late", "DUR-021", "kill_matrix_jobs_test.go", "TestJobStalledWorker"},
	{"missed schedule runs once", "DUR-058", "runners_test.go", "TestScheduleMissedDuringOutage"},
	{"event fan-out survives kills", "TRIG-087", "triggers_fanout_crash_test.go", "TestTriggersFanoutKilledBetweenTargets"},
	{"outbox survives kills", "EVT-039", "outbox_relay_test.go", "TestOutboxRelayLeaderKill"},
	{"outbox survives kills", "EVT-043", "outbox_relay_test.go", "TestOutboxProducerKill"},
	{"outbox survives kills", "EVT-047", "outbox_relay_test.go", "TestOutboxRelayZombie"},
	{"outbox survives kills", "EVT-049", "outbox_relay_test.go", "TestOutboxRelayDatabaseRestart"},
	{"outbox survives kills", "DUR-063", "outbox_relay_test.go", "TestOutboxRelayLeaderKill"},
	{"outbox survives kills", "DUR-064", "outbox_relay_test.go", "TestOutboxRelayRunOrderUnderKills"},
	{"outbox survives kills", "DUR-065", "outbox_relay_test.go", "TestOutboxRelayLeaderKill"},
	{"write to dashboard p99 under 1 s", "DUR-066", "outbox_relay_test.go", "TestOutboxRelayDashboardLatency"},
	{"write to dashboard p99 under 1 s", "EVT-204", "dashboard_latency_test.go", "TestOutboxRelayDashboardLatencySteady"},
	{"write to dashboard p99 under 1 s", "LOAD-008", "dashboard_latency_test.go", "TestOutboxRelayDashboardLatencySteady"},
}

// TestP3CrashBarsHaveTests keeps the list of P3 crash bars honest: each names a
// test that exists and a scenario run whose name carries the bar's ID, so a
// renamed or deleted test fails here before the exit run notices.
func TestP3CrashBarsHaveTests(t *testing.T) {
	t.Parallel()

	sources := map[string]string{}
	read := func(t *testing.T, file string) string {
		t.Helper()
		if src, ok := sources[file]; ok {
			return src
		}
		data, err := os.ReadFile(file)
		require.NoError(t, err, "bar test file %s", file)
		sources[file] = string(data)
		return sources[file]
	}

	for _, bar := range p3CrashBars {
		t.Run(bar.ID+" "+bar.Test+" proves "+bar.Item, func(t *testing.T) {
			src := read(t, bar.File)
			assert.Contains(t, src, "func "+bar.Test+"(", "%s has no test %s", bar.File, bar.Test)
			// The ID is in the test's own name, or in the name of a scenario run.
			assert.True(t, strings.Contains(src, bar.ID+" ") || strings.Contains(src, bar.ID+"-"),
				"%s carries no scenario named %s", bar.File, bar.ID)
		})
	}
}
