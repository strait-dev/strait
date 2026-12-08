//go:build loadtest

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
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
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
	t.Logf("PERF-PROFILE rate=%d/s duration=%s triggers=%d failures=%d codes=%v not_started=%d api_p50=%s api_p99=%s start %s",
		rate, load.Duration, res.Requests, res.Failures, res.Codes, notStarted,
		res.APILatency.P50.Round(time.Microsecond), res.APILatency.P99.Round(time.Microsecond), start)
}

// saveProfile fetches one pprof profile from the server and writes it to path.
func (s *p0Stack) saveProfile(path, endpoint string) error {
	req, err := http.NewRequest(http.MethodGet, s.URL+"/debug/pprof/"+endpoint, nil)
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
