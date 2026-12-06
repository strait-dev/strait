//go:build loadtest

package loadtest

// The P0 baseline tests (LOAD-001, LOAD-002, LOAD-009, LOAD-010, LOAD-025,
// DUR-008) measure today's engine end to end: the real strait binary in `all`
// mode against this package's Postgres and Redis containers, dispatching HTTP
// runs to a local endpoint that records when each run is first called.
//
// Sequin is replaced by a fake that reports a healthy consumer and returns
// empty batches. CDC only feeds the dashboard path (LOAD-008, P3), so the run
// path measured here is unchanged, but the CDC consumer's CPU cost is not in
// these numbers.
//
// Tiers: LOADTEST_TIER=quick (default, for pushes that touch the engine) or
// full (nightly and the recorded baseline). Environment variables named
// LOADTEST_SERVER_<NAME> are passed to the server as <NAME>, so a run can tune
// WORKER_CONCURRENCY or MAX_DEQUEUE_BATCH_SIZE without code changes.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	vegeta "github.com/tsenart/vegeta/v12/lib"

	"strait/internal/testutil"
)

const (
	p0InternalSecret   = "p0-baseline-internal-secret-32-chars-min"
	p0JWTSigningKey    = "p0-baseline-jwt-signing-key-32-chars-min"
	p0SequinConsumer   = "strait-cdc"
	p0ServerEnvPrefix  = "LOADTEST_SERVER_"
	p0HealthTimeout    = 90 * time.Second
	p0ShutdownTimeout  = 20 * time.Second
	p0PollInterval     = 50 * time.Millisecond
	p0TriggerBody      = `{"payload":{"p0":true}}`
	p0AttackTimeout    = 30 * time.Second
	p0AttackMaxWorkers = 2000
)

// p0Load is one named steady load: a constant trigger rate for a duration.
type p0Load struct {
	Name     string
	Rate     int
	Duration time.Duration
}

// p0Tier holds the sizes for one tier. Quick must pass on a pull request
// runner in a few minutes; full is the recorded baseline.
type p0Tier struct {
	Name string

	// LOAD-002: low rate smoke.
	Smoke p0Load
	// LOAD-009 and DUR-008: trigger to start at named loads.
	StartLoads []p0Load
	// LOAD-001: open-loop ramp; the ceiling is the highest sustained step.
	CeilingSteps        []int
	CeilingStepDuration time.Duration
	// CeilingFloorCap bounds the default LOAD-001 floor in runs per second,
	// because a ramp that stops early cannot show a higher ceiling. Zero means
	// no cap.
	CeilingFloorCap int
	// LOAD-010: Timers delayed runs due evenly across TimerWindow.
	Timers      int
	TimerWindow time.Duration
	// LOAD-025: runs enqueued and dequeued per measurement.
	QueueRuns int
	// How long a run may take to start after its trigger before it counts as
	// not started.
	DrainTimeout time.Duration
}

func p0TierFromEnv() p0Tier {
	if strings.EqualFold(os.Getenv("LOADTEST_TIER"), "full") {
		return p0Tier{
			Name:  "full",
			Smoke: p0Load{Name: "smoke", Rate: 10, Duration: 60 * time.Second},
			StartLoads: []p0Load{
				{Name: "quiet", Rate: 10, Duration: 60 * time.Second},
				{Name: "steady", Rate: 100, Duration: 120 * time.Second},
			},
			CeilingSteps:        []int{50, 100, 150, 200, 300, 400, 500, 600, 800, 1000, 1200, 1500, 2000, 2500, 3000},
			CeilingStepDuration: 30 * time.Second,
			Timers:              100_000,
			TimerWindow:         60 * time.Second,
			QueueRuns:           50_000,
			DrainTimeout:        60 * time.Second,
		}
	}
	return p0Tier{
		Name:                "quick",
		Smoke:               p0Load{Name: "smoke", Rate: 10, Duration: 15 * time.Second},
		StartLoads:          []p0Load{{Name: "steady", Rate: 25, Duration: 20 * time.Second}},
		CeilingSteps:        []int{25, 50, 100},
		CeilingStepDuration: 10 * time.Second,
		CeilingFloorCap:     50,
		Timers:              2_000,
		TimerWindow:         20 * time.Second,
		QueueRuns:           2_000,
		DrainTimeout:        30 * time.Second,
	}
}

// p0Stack is one running strait server plus its fake Sequin and the endpoint
// that records run starts.
type p0Stack struct {
	URL       string
	ProjectID string
	Endpoint  *startRecorder
	client    *http.Client
}

var (
	p0BinaryOnce sync.Once
	p0BinaryPath string
	p0BinaryDir  string
	p0BinaryErr  error
)

// removeP0Binary deletes the temporary directory that holds the built server
// binary. It does nothing when the binary was prebuilt or never built.
func removeP0Binary() {
	if p0BinaryDir != "" {
		_ = os.RemoveAll(p0BinaryDir)
	}
}

// p0ServerBinary builds cmd/strait once per test binary. LOADTEST_STRAIT_BIN
// points at a prebuilt binary instead. TestMain removes the built binary's
// directory through removeP0Binary; a prebuilt binary is never removed.
func p0ServerBinary(t *testing.T) string {
	t.Helper()
	p0BinaryOnce.Do(func() {
		if bin := os.Getenv("LOADTEST_STRAIT_BIN"); bin != "" {
			p0BinaryPath = bin
			return
		}
		dir, err := os.MkdirTemp("", "strait-p0-bin-")
		if err != nil {
			p0BinaryErr = fmt.Errorf("create binary dir: %w", err)
			return
		}
		p0BinaryDir = dir
		p0BinaryPath = filepath.Join(dir, "strait")
		cmd := exec.Command("go", "build", "-o", p0BinaryPath, "./cmd/strait")
		cmd.Dir = filepath.Join("..", "..")
		out, err := cmd.CombinedOutput()
		if err != nil {
			p0BinaryErr = fmt.Errorf("go build ./cmd/strait: %w: %s", err, out)
		}
	})
	require.NoError(t, p0BinaryErr)
	return p0BinaryPath
}

// startP0Stack starts a fresh server on clean tables and stops it when the
// test ends. extraEnv adds server settings for one test; LOADTEST_SERVER_*
// still wins.
func startP0Stack(t *testing.T, extraEnv ...map[string]string) *p0Stack {
	t.Helper()
	mustClean(t)
	bin := p0ServerBinary(t)

	sequin := httptest.NewServer(fakeSequinHandler())
	t.Cleanup(sequin.Close)

	recorder := newStartRecorder(t)

	port := freeTCPPort(t)
	logPath := filepath.Join(t.TempDir(), "strait.log")
	logFile, err := os.Create(logPath)
	require.NoError(t, err)

	cmd := exec.Command(bin)
	cmd.Env = p0ServerEnv(port, sequin.URL, extraEnv...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	require.NoError(t, cmd.Start())

	// exited is closed when the process ends; waitErr holds its exit error.
	exited := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(exited)
	}()

	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-exited:
		case <-time.After(p0ShutdownTimeout):
			_ = cmd.Process.Kill()
			<-exited
		}
		_ = logFile.Close()
		if t.Failed() {
			t.Logf("strait server log tail (%s):\n%s", logPath, tailFile(logPath, 40))
		}
	})

	stack := &p0Stack{
		URL:       fmt.Sprintf("http://127.0.0.1:%d", port),
		ProjectID: testutil.ID("proj-p0-" + newID()),
		Endpoint:  recorder,
		client: &http.Client{
			Timeout:   p0AttackTimeout,
			Transport: &http.Transport{MaxIdleConnsPerHost: 64},
		},
	}

	deadline := time.Now().Add(p0HealthTimeout)
	for {
		select {
		case <-exited:
			require.FailNowf(t, "strait server exited before it was healthy",
				"exit: %v\nlog tail:\n%s", waitErr, tailFile(logPath, 40))
		default:
		}
		if stack.healthy() {
			return stack
		}
		require.Truef(t, time.Now().Before(deadline),
			"strait server not healthy after %s; log tail:\n%s", p0HealthTimeout, tailFile(logPath, 40))
		time.Sleep(200 * time.Millisecond)
	}
}

func p0ServerEnv(port int, sequinURL string, extraEnv ...map[string]string) []string {
	settings := map[string]string{
		"MODE":                        "all",
		"PORT":                        fmt.Sprintf("%d", port),
		"STRAIT_ENV":                  "development",
		"LOG_LEVEL":                   "warn",
		"DATABASE_URL":                testEnv.DB.ConnStr,
		"REDIS_URL":                   fmt.Sprintf("redis://%s/%d", testEnv.Redis.Addr, testEnv.Redis.DB),
		"INTERNAL_SECRET":             p0InternalSecret,
		"JWT_SIGNING_KEY":             p0JWTSigningKey,
		"SECRET_ENCRYPTION_KEY":       "p0-baseline-encryption-key-32chr",
		"SEQUIN_BASE_URL":             sequinURL,
		"SEQUIN_CONSUMER_NAME":        p0SequinConsumer,
		"SEQUIN_API_TOKEN":            "p0-baseline-sequin-token",
		"SEQUIN_WEBHOOK_SECRET":       "p0-baseline-sequin-webhook-secret",
		"ALLOW_PRIVATE_ENDPOINTS":     "true",
		"RATE_LIMIT_REQUESTS":         "10000000",
		"TRIGGER_RATE_LIMIT_REQUESTS": "10000000",
		"WORKER_DRAIN_TIMEOUT":        "5s",
		"MIGRATION_MODE":              "manual", // testutil already migrated this database; the schema version check still runs
	}
	for _, extra := range extraEnv {
		maps.Copy(settings, extra)
	}
	for _, kv := range os.Environ() {
		name, value, ok := strings.Cut(kv, "=")
		if ok && strings.HasPrefix(name, p0ServerEnvPrefix) {
			settings[strings.TrimPrefix(name, p0ServerEnvPrefix)] = value
		}
	}
	env := make([]string, 0, 2+len(settings))
	env = append(env, "PATH="+os.Getenv("PATH"), "HOME="+os.Getenv("HOME"))
	for k, v := range settings {
		env = append(env, k+"="+v)
	}
	return env
}

func (s *p0Stack) healthy() bool {
	resp, err := s.client.Get(s.URL + "/health")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode == http.StatusOK
}

// do sends an authenticated request to the server and decodes the JSON reply.
func (s *p0Stack) do(t *testing.T, method, path string, body any, out any) {
	t.Helper()
	require.NoError(t, s.doErr(method, path, body, out))
}

// doErr is do for goroutines, where require must not be called.
func (s *p0Stack) doErr(method, path string, body any, out any) error {
	return s.send(method, path, body, out, true)
}

// doUnscopedErr sends the request without X-Project-Id, so the server does
// not wrap it in a per-request RLS transaction. The bulk trigger needs this
// today: inside that transaction its batch_operations row is not visible to
// the queue's COPY on another connection, and the call fails with
// job_runs_batch_id_fkey (recorded in docs/v2/research/10-baseline.md).
func (s *p0Stack) doUnscopedErr(method, path string, body any, out any) error {
	return s.send(method, path, body, out, false)
}

func (s *p0Stack) send(method, path string, body any, out any, projectScoped bool) error {
	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal %s %s: %w", method, path, err)
	}
	req, err := http.NewRequest(method, s.URL+path, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("build %s %s: %w", method, path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Secret", p0InternalSecret)
	if projectScoped {
		req.Header.Set("X-Project-Id", s.ProjectID)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read %s %s: %w", method, path, err)
	}
	if resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("%s %s: status %d: %s", method, path, resp.StatusCode, raw)
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode %s %s: %w", method, path, err)
		}
	}
	return nil
}

// createHTTPJob creates an HTTP-mode job whose endpoint is the recorder.
func (s *p0Stack) createHTTPJob(t *testing.T, name string) string {
	t.Helper()
	return s.createJob(t, name, "http")
}

// createJob creates a job in the given execution mode. A worker-mode job gets
// its own queue with no worker connected, so its runs stay queued.
func (s *p0Stack) createJob(t *testing.T, name, mode string) string {
	t.Helper()
	slug := name + "-" + newID()
	body := map[string]any{
		"project_id":     s.ProjectID,
		"name":           slug,
		"slug":           slug,
		"endpoint_url":   s.Endpoint.URL + "/run",
		"execution_mode": mode,
		"max_attempts":   1,
		"timeout_secs":   30,
	}
	if mode == "worker" {
		body["queue_name"] = "p0-" + slug
	}
	var job struct {
		ID string `json:"id"`
	}
	s.do(t, http.MethodPost, "/v1/jobs/", body, &job)
	require.NotEmpty(t, job.ID)
	return job.ID
}

// triggerSample is one trigger call that returned a run.
type triggerSample struct {
	RunID  string
	SentAt time.Time
}

// attackResult is the outcome of one open-loop trigger load.
type attackResult struct {
	Load       p0Load
	Samples    []triggerSample
	Requests   int
	Failures   int
	Codes      map[string]int
	APILatency vegeta.LatencyMetrics
	Started    time.Time
	Ended      time.Time
}

// attackTriggers sends triggers for jobID at a constant rate. The send time of
// each request is the start of the trigger to start latency.
func (s *p0Stack) attackTriggers(t *testing.T, jobID string, load p0Load) attackResult {
	t.Helper()
	targeter := vegeta.NewStaticTargeter(vegeta.Target{
		Method: http.MethodPost,
		URL:    s.URL + "/v1/jobs/" + jobID + "/trigger",
		Body:   []byte(p0TriggerBody),
		Header: http.Header{
			"Content-Type":      []string{"application/json"},
			"X-Internal-Secret": []string{p0InternalSecret},
			"X-Project-Id":      []string{s.ProjectID},
		},
	})
	attacker := vegeta.NewAttacker(
		vegeta.Workers(uint64(min(max(load.Rate/10, 10), 200))),
		vegeta.MaxWorkers(p0AttackMaxWorkers),
		vegeta.Timeout(p0AttackTimeout),
		vegeta.KeepAlive(true),
		vegeta.Connections(p0AttackMaxWorkers),
	)
	pacer := vegeta.ConstantPacer{Freq: load.Rate, Per: time.Second}

	res := attackResult{Load: load, Codes: map[string]int{}, Started: time.Now()}
	res.Samples = make([]triggerSample, 0, load.Rate*int(load.Duration/time.Second))
	var metrics vegeta.Metrics
	for r := range attacker.Attack(targeter, pacer, load.Duration, load.Name) {
		metrics.Add(r)
		res.Requests++
		res.Codes[fmt.Sprintf("%d", r.Code)]++
		if r.Code != http.StatusCreated && r.Code != http.StatusOK {
			res.Failures++
			continue
		}
		var run struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(r.Body, &run); err != nil || run.ID == "" {
			res.Failures++
			continue
		}
		res.Samples = append(res.Samples, triggerSample{RunID: run.ID, SentAt: r.Timestamp})
	}
	metrics.Close()
	res.Ended = time.Now()
	res.APILatency = metrics.Latencies
	return res
}

// startLatencies waits until every sampled run reached the endpoint or the
// timeout passed, then returns the trigger to start latency of each started
// run and the count of runs that never started.
func (s *p0Stack) startLatencies(samples []triggerSample, timeout time.Duration) ([]time.Duration, int) {
	deadline := time.Now().Add(timeout)
	for s.Endpoint.countStarted(samples) < len(samples) && time.Now().Before(deadline) {
		time.Sleep(p0PollInterval)
	}
	latencies := make([]time.Duration, 0, len(samples))
	missing := 0
	for _, sample := range samples {
		startedAt, ok := s.Endpoint.startedAt(sample.RunID)
		if !ok {
			missing++
			continue
		}
		latencies = append(latencies, startedAt.Sub(sample.SentAt))
	}
	return latencies, missing
}

// countRuns counts the job's runs in the given status in the read model.
func countRuns(t *testing.T, jobID, status string) int {
	t.Helper()
	var n int
	err := testEnv.DB.Pool.QueryRow(context.Background(),
		`SELECT COUNT(*) FROM job_run_read_state WHERE job_id = $1 AND status = $2`,
		jobID, status,
	).Scan(&n)
	require.NoError(t, err)
	return n
}

// waitRunCount waits until the job has want runs in status, and returns the
// last count seen.
func waitRunCount(t *testing.T, jobID, status string, want int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		n := countRuns(t, jobID, status)
		if n >= want || time.Now().After(deadline) {
			return n
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// startRecorder is the job endpoint. It answers 200 at once and records the
// first time it saw each run ID (the X-Run-ID dispatch header).
type startRecorder struct {
	URL        string
	mu         sync.Mutex
	first      map[string]time.Time
	calls      atomic.Int64
	duplicates atomic.Int64
}

func newStartRecorder(t *testing.T) *startRecorder {
	t.Helper()
	rec := &startRecorder{first: make(map[string]time.Time)}
	srv := httptest.NewUnstartedServer(rec)
	srv.Config.ReadHeaderTimeout = 10 * time.Second
	srv.Start()
	t.Cleanup(srv.Close)
	rec.URL = srv.URL
	return rec
}

func (r *startRecorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	now := time.Now()
	_, _ = io.Copy(io.Discard, req.Body)
	r.calls.Add(1)
	if id := req.Header.Get("X-Run-ID"); id != "" {
		r.mu.Lock()
		if _, seen := r.first[id]; seen {
			r.duplicates.Add(1)
		} else {
			r.first[id] = now
		}
		r.mu.Unlock()
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"ok":true}`))
}

func (r *startRecorder) startedAt(runID string) (time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	at, ok := r.first[runID]
	return at, ok
}

func (r *startRecorder) countStarted(samples []triggerSample) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, s := range samples {
		if _, ok := r.first[s.RunID]; ok {
			n++
		}
	}
	return n
}

// startedBetween counts runs first called in [from, to).
func (r *startRecorder) startedBetween(samples []triggerSample, from, to time.Time) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, s := range samples {
		if at, ok := r.first[s.RunID]; ok && !at.Before(from) && at.Before(to) {
			n++
		}
	}
	return n
}

// fakeSequinHandler answers the Sequin calls the server makes at startup and
// while consuming: a healthy, active consumer with no messages.
func fakeSequinHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /api/sinks/{name}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"name":   r.PathValue("name"),
			"status": "active",
			"health": map[string]string{"status": "healthy"},
		})
	})
	mux.HandleFunc("POST /api/sinks", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusCreated, map[string]string{"name": p0SequinConsumer})
	})
	mux.HandleFunc("POST /api/http_pull_consumers/{name}/receive", func(w http.ResponseWriter, r *http.Request) {
		// Behave like a long poll with nothing to deliver, so the consumer
		// does not spin.
		var req struct {
			WaitFor int `json:"wait_for"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		wait := min(max(time.Duration(req.WaitFor)*time.Millisecond, 100*time.Millisecond), time.Second)
		select {
		case <-r.Context().Done():
			return
		case <-time.After(wait):
		}
		writeJSON(w, http.StatusOK, map[string]any{"data": []any{}})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

func tailFile(path string, lines int) string {
	f, err := os.Open(path)
	if err != nil {
		return err.Error()
	}
	defer f.Close()
	var all []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		all = append(all, sc.Text())
	}
	if len(all) > lines {
		all = all[len(all)-lines:]
	}
	return strings.Join(all, "\n")
}

// latencySummary is the nearest-rank percentiles of a latency sample.
type latencySummary struct {
	Count int           `json:"count"`
	P50   time.Duration `json:"p50_ns"`
	P95   time.Duration `json:"p95_ns"`
	P99   time.Duration `json:"p99_ns"`
	Max   time.Duration `json:"max_ns"`
}

func summarize(latencies []time.Duration) latencySummary {
	if len(latencies) == 0 {
		return latencySummary{}
	}
	sorted := slices.Clone(latencies)
	slices.Sort(sorted)
	rank := func(p float64) time.Duration {
		idx := int(p*float64(len(sorted))+0.999999) - 1
		return sorted[min(max(idx, 0), len(sorted)-1)]
	}
	return latencySummary{
		Count: len(sorted),
		P50:   rank(0.50),
		P95:   rank(0.95),
		P99:   rank(0.99),
		Max:   sorted[len(sorted)-1],
	}
}

func (l latencySummary) String() string {
	return fmt.Sprintf("n=%d p50=%s p95=%s p99=%s max=%s",
		l.Count, l.P50.Round(time.Millisecond), l.P95.Round(time.Millisecond),
		l.P99.Round(time.Millisecond), l.Max.Round(time.Millisecond))
}

// recordP0Result logs one baseline result as a single JSON line (prefix
// "P0RESULT") and, when LOADTEST_RESULTS_DIR is set, writes it to
// <dir>/<name>.json.
func recordP0Result(t *testing.T, name string, result map[string]any) {
	t.Helper()
	result["scenario"] = name
	result["tier"] = p0TierFromEnv().Name
	result["vcpu"] = runtime.NumCPU()
	result["gomaxprocs"] = runtime.GOMAXPROCS(0)
	result["recorded_at"] = time.Now().UTC().Format(time.RFC3339)
	data, err := json.Marshal(result)
	require.NoError(t, err)
	t.Logf("P0RESULT %s", data)
	if dir := os.Getenv("LOADTEST_RESULTS_DIR"); dir != "" {
		require.NoError(t, os.MkdirAll(dir, 0o755))
		pretty, err := json.MarshalIndent(result, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name+".json"), pretty, 0o600))
	}
}

func ms(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}
