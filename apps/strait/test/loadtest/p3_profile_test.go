//go:build loadtest && integration

package loadtest

// TestP3HotPathProfile drives one steady trigger load through the real binary
// in `all` mode and saves pprof profiles taken while the load runs, so a
// performance change can be chosen from the engine's own CPU, allocation,
// mutex and block profiles instead of a guess.
//
// The load covers trigger admission, enqueue, the PgQue receive and claim,
// HTTP dispatch to the recorder endpoint, and completion. Profiles are
// written to PERF_PROFILE_DIR (default: a temp directory printed in the test
// log). Read them with `go tool pprof <binary> <profile>`; set
// LOADTEST_STRAIT_BIN to a prebuilt binary so pprof can resolve symbols.
//
// Settings: PERF_PROFILE_RATE (triggers per second, default 300) and
// PERF_PROFILE_SECONDS (load duration, default 30).

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const p3ProfileSecret = "p3-profile-secret-32-characters-min"

func p3EnvInt(name string, fallback int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return fallback
}

func TestP3HotPathProfile(t *testing.T) {
	if os.Getenv("PERF_PROFILE") == "" {
		t.Skip("set PERF_PROFILE=1 to capture profiles")
	}
	rate := p3EnvInt("PERF_PROFILE_RATE", 300)
	seconds := p3EnvInt("PERF_PROFILE_SECONDS", 30)

	dir := os.Getenv("PERF_PROFILE_DIR")
	if dir == "" {
		dir = t.TempDir()
	}
	require.NoError(t, os.MkdirAll(dir, 0o750))
	t.Logf("profiles are written to %s", dir)

	stack := startP0Stack(t, map[string]string{
		"STRAIT_PROFILING_ENABLED":        "true",
		"STRAIT_PROFILING_SECRET":         p3ProfileSecret,
		"STRAIT_PROFILING_MUTEX_FRACTION": "10",
		"STRAIT_PROFILING_BLOCK_RATE":     "10000",
	})
	jobID := stack.createHTTPJob(t, "p3-profile")
	load := p0Load{Name: "profile", Rate: rate, Duration: time.Duration(seconds) * time.Second}

	// The CPU profile covers the middle of the load, after the pools warm up
	// and before the tail drains.
	cpuSeconds := max(seconds-10, 5)
	cpuDone := make(chan error, 1)
	go func() {
		time.Sleep(5 * time.Second)
		cpuDone <- stack.saveProfile(filepath.Join(dir, "cpu.pprof"), fmt.Sprintf("profile?seconds=%d", cpuSeconds))
	}()

	before := readDatabaseCounters(t)
	res := stack.attackTriggers(t, jobID, load)
	require.NoError(t, <-cpuDone)
	if res.FirstError != nil {
		t.Logf("first failed trigger: %s", res.FirstError)
	}

	for _, name := range []string{"allocs", "mutex", "block", "goroutine"} {
		require.NoError(t, stack.saveProfile(filepath.Join(dir, name+".pprof"), name))
	}

	latencies, notStarted := stack.startLatencies(res.Samples, 30*time.Second)
	start := summarize(latencies)
	logDatabaseWork(t, before, readDatabaseCounters(t), res.Requests-res.Failures)
	t.Logf("PERF-PROFILE rate=%d/s duration=%s triggers=%d failures=%d codes=%v not_started=%d api_p50=%s api_p99=%s start %s",
		rate, load.Duration, res.Requests, res.Failures, res.Codes, notStarted,
		res.APILatency.P50.Round(time.Microsecond), res.APILatency.P99.Round(time.Microsecond), start)
}

// saveProfile fetches one pprof profile from the server and writes it to path.
func (s *p0Stack) saveProfile(path, endpoint string) error {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, s.URL+"/debug/pprof/"+endpoint, http.NoBody)
	if err != nil {
		return fmt.Errorf("build profile request %s: %w", endpoint, err)
	}
	req.Header.Set("X-Internal-Secret", p3ProfileSecret)
	client := &http.Client{Timeout: 2 * time.Minute}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("fetch profile %s: %w", endpoint, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("fetch profile %s: status %d: %s", endpoint, resp.StatusCode, body)
	}
	out, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	defer out.Close()
	if _, err := io.Copy(out, resp.Body); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

// databaseCounters is what Postgres has counted since its statistics reset.
type databaseCounters struct {
	transactions int64
	tables       map[string]int64
}

func readDatabaseCounters(t *testing.T) databaseCounters {
	t.Helper()
	ctx := context.Background()
	var counters databaseCounters
	require.NoError(t, testEnv.DB.Pool.QueryRow(ctx,
		`SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = current_database()`,
	).Scan(&counters.transactions))
	rows, err := testEnv.DB.Pool.Query(ctx,
		`SELECT relname, n_tup_ins + n_tup_upd + n_tup_del FROM pg_stat_user_tables`)
	require.NoError(t, err)
	defer rows.Close()
	counters.tables = map[string]int64{}
	for rows.Next() {
		var name string
		var writes int64
		require.NoError(t, rows.Scan(&name, &writes))
		counters.tables[name] = writes
	}
	require.NoError(t, rows.Err())
	return counters
}

// logDatabaseWork logs the transactions and the rows written per run, by table,
// for the tables that took at least a tenth of a row per run.
func logDatabaseWork(t *testing.T, before, after databaseCounters, runs int) {
	t.Helper()
	if runs <= 0 {
		return
	}
	type tableWrites struct {
		name   string
		writes float64
	}
	var tables []tableWrites
	for name, writes := range after.tables {
		if perRun := float64(writes-before.tables[name]) / float64(runs); perRun >= 0.1 {
			tables = append(tables, tableWrites{name: name, writes: perRun})
		}
	}
	slices.SortFunc(tables, func(a, b tableWrites) int { return cmp.Compare(b.writes, a.writes) })
	var report strings.Builder
	for _, table := range tables {
		fmt.Fprintf(&report, " %s=%.2f", table.name, table.writes)
	}
	t.Logf("PERF-DB transactions_per_run=%.2f rows_written_per_run by table:%s",
		float64(after.transactions-before.transactions)/float64(runs), report.String())
}
