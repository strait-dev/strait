//go:build loadtest && integration

package loadtest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fleet "strait/internal/loadtest"
	"strait/internal/publicid/publicidtest"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// gatewayLoad is the load of one TestGatewayLoad run. The defaults are the ones LOAD-026 names.
type gatewayLoad struct {
	// Workers connect evenly over Ramp and stay for Hold, while Rate runs a second are triggered.
	Workers int           `json:"workers"`
	Ramp    time.Duration `json:"ramp_ns"`
	Hold    time.Duration `json:"hold_ns"`
	Rate    int           `json:"rate_per_sec"`
	// Heartbeat is how often a worker sends one: a third of the server's heartbeat timeout.
	Heartbeat time.Duration `json:"heartbeat_ns"`
	Work      time.Duration `json:"work_ns"`
	Slots     int           `json:"slots"`
	Keys      int           `json:"api_keys"`
	// StreamsPerConn is 1 because every real worker has a connection of its own.
	StreamsPerConn int `json:"streams_per_conn"`
	// Split runs an api, an engine and a gateway process instead of one in `all` mode.
	Split bool `json:"split"`
	// Clients are the client processes the test starts. With Remote above zero it starts none and
	// waits for that many to connect from other machines, which reach this one at Host.
	Clients     int    `json:"clients"`
	Remote      int    `json:"remote_clients"`
	Host        string `json:"-"`
	ControlPort int    `json:"-"`
}

func gatewayLoadFromEnv(t *testing.T) gatewayLoad {
	t.Helper()
	l := gatewayLoad{
		// The defaults are the small size; LOAD-026 and WRK-162 are 10,000 workers held for 10 minutes.
		Workers:        envInt("LOADTEST_GATEWAY_WORKERS", 500),
		Ramp:           envDuration("LOADTEST_GATEWAY_RAMP", time.Minute),
		Hold:           envDuration("LOADTEST_GATEWAY_HOLD", time.Minute),
		Rate:           envInt("LOADTEST_GATEWAY_RATE", 200),
		Heartbeat:      envDuration("LOADTEST_GATEWAY_HEARTBEAT", 10*time.Second),
		Work:           envDuration("LOADTEST_GATEWAY_WORK", 0),
		Slots:          envInt("LOADTEST_GATEWAY_SLOTS", 8),
		Keys:           envInt("LOADTEST_GATEWAY_KEYS", 10),
		StreamsPerConn: envInt("LOADTEST_GATEWAY_STREAMS_PER_CONN", 1),
		Clients:        envInt("LOADTEST_GATEWAY_CLIENTS", 4),
		Remote:         envInt("LOADTEST_GATEWAY_REMOTE_CLIENTS", 0),
		ControlPort:    envInt("LOADTEST_GATEWAY_CONTROL_PORT", 0),
		Host:           "127.0.0.1",
	}
	if host := os.Getenv("LOADTEST_GATEWAY_HOST"); host != "" {
		l.Host = host
	}
	switch topology := os.Getenv("LOADTEST_GATEWAY_TOPOLOGY"); topology {
	case "", "all":
	case "split":
		l.Split = true
	default:
		require.FailNowf(t, "unknown topology", "LOADTEST_GATEWAY_TOPOLOGY is %q, not all or split", topology)
	}
	if l.Remote > 0 {
		l.Clients = 0
	}
	require.Positive(t, l.Workers, "LOADTEST_GATEWAY_WORKERS")
	require.Positive(t, l.Rate, "LOADTEST_GATEWAY_RATE")
	require.Positive(t, l.Keys, "LOADTEST_GATEWAY_KEYS")
	require.Positive(t, l.Clients+l.Remote, "LOADTEST_GATEWAY_CLIENTS")
	require.Greater(t, l.Hold, 2*l.Heartbeat, "the hold has to cover a few heartbeats of every worker")
	return l
}

// clients is how many client processes the fleet has.
func (l gatewayLoad) clients() int { return l.Clients + l.Remote }

const (
	// gatewayHeartbeatTimeout is the server's WORKER_HEARTBEAT_TIMEOUT. A stream lease is three of
	// them, so a stored lease says when the gateway received the heartbeat.
	gatewayHeartbeatTimeout = 30 * time.Second
	gatewayStreamLease      = 3 * gatewayHeartbeatTimeout
	gatewayQueue            = "gateway-load"
)

// gatewayProcess is one server process of the test.
type gatewayProcess struct {
	mode    string
	pid     int
	url     string
	opsURL  string
	grpc    string
	metrics string
	logPath string
	exited  chan struct{}
}

// gatewayStack is the server under test.
type gatewayStack struct {
	*p0Stack

	// gateway is the process that holds the streams.
	gateway *gatewayProcess
	procs   []*gatewayProcess
	dir     string
}

// startGatewayStack starts the server on clean tables and stops it when the test ends.
func startGatewayStack(t *testing.T, l gatewayLoad) *gatewayStack {
	t.Helper()
	mustClean(t)
	// The in-process API server of the other tests would share the database and the CPU.
	load.stop()
	t.Cleanup(func() { require.NoError(t, load.start()) })

	modes := []string{"all"}
	if l.Split {
		modes = []string{"api", "engine", "gateway"}
	}
	stack := &gatewayStack{dir: gatewayResultsDir(t)}
	bin := p0ServerBinary(t)
	for _, mode := range modes {
		p := startGatewayProcess(t, bin, mode, stack.dir, l.Host)
		stack.procs = append(stack.procs, p)
		if mode == "all" || mode == "gateway" {
			stack.gateway = p
		}
	}
	for _, p := range stack.procs {
		p.awaitHealthy(t)
		t.Logf("server mode=%s pid=%d url=%s ops=%s grpc=%s log=%s", p.mode, p.pid, p.url, p.opsURL, p.grpc, p.logPath)
	}
	stack.p0Stack = &p0Stack{
		URL: stack.procs[0].url, ProjectID: newID(),
		client: &http.Client{Timeout: p0AttackTimeout, Transport: publicidtest.Transport{Next: &http.Transport{MaxIdleConnsPerHost: 64}}},
	}
	return stack
}

// gatewayResultsDir keeps the server logs beside the result when the run has a results directory.
func gatewayResultsDir(t *testing.T) string {
	t.Helper()
	dir := os.Getenv("LOADTEST_RESULTS_DIR")
	if dir == "" {
		return t.TempDir()
	}
	dir, err := filepath.Abs(dir)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	return dir
}

func startGatewayProcess(t *testing.T, bin, mode, dir, host string) *gatewayProcess {
	t.Helper()
	port, ops, grpcPort := testutil.FreePort(t), testutil.FreePort(t), testutil.FreePort(t)
	p := &gatewayProcess{
		mode: mode, exited: make(chan struct{}), logPath: filepath.Join(dir, "gateway-load-"+mode+".log"),
		url: fmt.Sprintf("http://127.0.0.1:%d", port), opsURL: fmt.Sprintf("http://127.0.0.1:%d", ops),
		grpc: net.JoinHostPort(host, strconv.Itoa(grpcPort)),
	}
	p.metrics = p.url + "/metrics"
	if mode == "engine" || mode == "gateway" {
		p.metrics = p.opsURL + "/metrics"
	}
	logFile, err := os.Create(p.logPath)
	require.NoError(t, err)

	// The cleanup stops the server gracefully; a context that ended with the test would kill it.
	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), bin)
	cmd.Env = p0ServerEnv(port, map[string]string{
		"MODE":                     mode,
		"OPS_BIND_ADDR":            "127.0.0.1",
		"OPS_PORT":                 strconv.Itoa(ops),
		"GRPC_ENABLED":             "true",
		"GRPC_BIND_ADDR":           host,
		"GRPC_PORT":                strconv.Itoa(grpcPort),
		"GRPC_ALLOW_PLAINTEXT":     "true",
		"WORKER_HEARTBEAT_TIMEOUT": gatewayHeartbeatTimeout.String(),
	})
	cmd.Stdout, cmd.Stderr = logFile, logFile
	require.NoError(t, cmd.Start())
	p.pid = cmd.Process.Pid

	wait := tasks.New(t)
	wait.Go(func() {
		_ = cmd.Wait()
		close(p.exited)
	})
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-p.exited:
		case <-time.After(p0ShutdownTimeout):
			_ = cmd.Process.Kill()
		}
		wait.Wait()
		_ = logFile.Close()
		if t.Failed() {
			t.Logf("%s log tail (%s):\n%s", p.mode, p.logPath, tailFile(p.logPath, 20))
		}
	})
	return p
}

func (p *gatewayProcess) awaitHealthy(t *testing.T) {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	require.Eventuallyf(t, func() bool {
		select {
		case <-p.exited:
			require.FailNowf(t, "the server exited before it was healthy", "mode %s:\n%s", p.mode, tailFile(p.logPath, 40))
		default:
		}
		return answersOK(client, p.url+"/health") || answersOK(client, p.opsURL+"/readyz")
	}, p0HealthTimeout, 200*time.Millisecond, "mode %s is not healthy", p.mode)
}

func answersOK(client *http.Client, url string) bool {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, http.NoBody)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// seed creates the project of the load with its stream limits raised, its API keys and its
// worker-mode job.
func (s *gatewayStack) seed(t *testing.T, l gatewayLoad) (keys []string, jobID string) {
	t.Helper()
	ctx := t.Context()
	_, err := testEnv.DB.Pool.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'gateway-load')`, s.ProjectID)
	require.NoError(t, err)
	// A fleet above the default limits (1,000 streams for a project, 100 for a key) is the test.
	// Twice the size leaves room for workers that come back before their old streams are gone.
	_, err = testEnv.DB.Pool.Exec(ctx, `
		INSERT INTO project_settings (project_id, max_workers, max_workers_per_key) VALUES ($1, $2, $2)
		ON CONFLICT (project_id) DO UPDATE SET max_workers = $2, max_workers_per_key = $2`, s.ProjectID, 2*l.Workers)
	require.NoError(t, err)

	for i := range l.Keys {
		var key struct {
			Key string `json:"key"`
		}
		s.do(t, http.MethodPost, "/v2/api-keys/", map[string]any{
			"project_id": s.ProjectID, "name": fmt.Sprintf("gateway-load-%d", i),
			"scopes": []string{"workers:connect"}, "expires_in_days": 1,
		}, &key)
		require.NotEmpty(t, key.Key)
		keys = append(keys, key.Key)
	}
	var job struct {
		ID string `json:"id"`
	}
	s.do(t, http.MethodPost, "/v2/jobs/", map[string]any{
		"project_id": s.ProjectID, "name": "gateway-load", "slug": "gateway-load", "dispatch_mode": "worker",
		"queue_name": gatewayQueue, "max_attempts": 1, "timeout_secs": 60,
	}, &job)
	require.NotEmpty(t, job.ID)
	return keys, job.ID
}

// startGatewayFleet opens the control port and starts the client processes of this machine.
func startGatewayFleet(t *testing.T, l gatewayLoad, dir string) *fleet.FleetController {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", net.JoinHostPort(l.Host, strconv.Itoa(l.ControlPort)))
	require.NoError(t, err)
	controller := fleet.NewFleetController(context.WithoutCancel(t.Context()), listener)
	t.Cleanup(controller.Close)
	if l.Remote > 0 {
		t.Logf("waiting for %d client processes: run `workerfleet -control %s` on the other machines", l.Remote, controller.Addr())
		return controller
	}
	bin := fleetBinary(t)
	for i := range l.Clients {
		startGatewayClient(t, bin, controller.Addr(), fmt.Sprintf("client-%d", i), dir)
	}
	return controller
}

func startGatewayClient(t *testing.T, bin, control, name, dir string) {
	t.Helper()
	logFile, err := os.Create(filepath.Join(dir, "gateway-load-"+name+".log"))
	require.NoError(t, err)
	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), bin, "-control", control, "-name", name)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		// It ends by itself once the controller has closed; after a failed run there may be
		// workers it still waits for.
		kill := time.AfterFunc(p0ShutdownTimeout, func() { _ = cmd.Process.Kill() })
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
		kill.Stop()
		_ = logFile.Close()
	})
}

// fleetBinary builds the client command. LOADTEST_FLEET_BIN names a prebuilt one.
func fleetBinary(t *testing.T) string {
	t.Helper()
	if bin := os.Getenv("LOADTEST_FLEET_BIN"); bin != "" {
		bin, err := filepath.Abs(bin)
		require.NoError(t, err)
		return bin
	}
	bin := filepath.Join(t.TempDir(), "workerfleet")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-tags", "loadtest", "-o", bin, "./internal/loadtest/cmd/workerfleet")
	cmd.Dir = filepath.Join("..", "..")
	out, err := cmd.CombinedOutput()
	require.NoErrorf(t, err, "build workerfleet:\n%s", out)
	return bin
}

// processUse is what one server process holds at a moment.
type processUse struct {
	RSSBytes   float64 `json:"rss_bytes"`
	HeapBytes  float64 `json:"heap_inuse_bytes"`
	StackBytes float64 `json:"stack_inuse_bytes"`
	Goroutines float64 `json:"goroutines"`
	OpenFiles  float64 `json:"open_files"`
	Streams    float64 `json:"streams"`
	// TCPBytes is the kernel's socket memory. With the clients on this machine it holds both ends.
	TCPBytes float64 `json:"tcp_bytes"`
}

// use reads what the gateway process holds.
func (p *gatewayProcess) use(t *testing.T) processUse {
	t.Helper()
	values, err := p.scrape()
	require.NoError(t, err)
	return processUse{
		RSSBytes:   procStatusKB(p.pid, "VmRSS:") * 1024,
		HeapBytes:  values["go_memstats_heap_inuse_bytes"],
		StackBytes: values["go_memstats_stack_inuse_bytes"],
		Goroutines: values["go_goroutines"],
		OpenFiles:  values["process_open_fds"],
		Streams:    values["strait_grpc_worker_streams_open"],
		TCPBytes:   tcpMemoryBytes(),
	}
}

// scrape reads the process's metrics and adds up the series of each name.
func (p *gatewayProcess) scrape() (map[string]float64, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, p.metrics, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("build the metrics request: %w", err)
	}
	req.Header.Set("X-Internal-Secret", p0InternalSecret)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return nil, fmt.Errorf("read the metrics: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("read the metrics: status %d", resp.StatusCode)
	}
	return sumSeries(resp.Body)
}

// cpuClock is the CPU time every process of this machine has used, by process id.
type cpuClock struct {
	at    time.Time
	used  map[int]time.Duration
	names map[int]string
	busy  time.Duration
}

// clockTick is the unit of the CPU times in /proc on every Linux this runs on.
const clockTick = 10 * time.Millisecond

const procDir = "/proc"

func readCPU() cpuClock {
	c := cpuClock{at: time.Now(), used: map[int]time.Duration{}, names: map[int]string{}}
	entries, _ := os.ReadDir(procDir)
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		data, err := os.ReadFile(filepath.Join(procDir, entry.Name(), "stat"))
		if err != nil {
			continue
		}
		// The name is in parentheses and may hold spaces.
		open, end := bytes.IndexByte(data, '('), bytes.LastIndexByte(data, ')')
		if open < 0 || end < open {
			continue
		}
		fields := strings.Fields(string(data[end+1:]))
		if len(fields) < 13 {
			continue
		}
		c.names[pid] = string(data[open+1 : end])
		c.used[pid] = ticks(fields[11]) + ticks(fields[12])
	}
	if data, err := os.ReadFile("/proc/stat"); err == nil {
		// cpu user nice system idle iowait irq softirq steal
		line, _, _ := strings.Cut(string(data), "\n")
		for i, field := range strings.Fields(line) {
			if i >= 1 && i <= 8 && i != 4 && i != 5 {
				c.busy += ticks(field)
			}
		}
	}
	return c
}

func ticks(field string) time.Duration {
	n, _ := strconv.ParseInt(field, 10, 64)
	return time.Duration(n) * clockTick
}

// since is how many cores each program used since before, and the whole machine as "machine". A
// process that ended in between is in the machine's figure only.
func (c cpuClock) since(before cpuClock) map[string]float64 {
	cores := map[string]float64{}
	for pid := range c.used {
		cores[c.names[pid]] += c.cores(pid, before)
	}
	for name, n := range cores {
		if n < 0.01 {
			delete(cores, name)
		}
	}
	cores["machine"] = float64(c.busy-before.busy) / float64(c.at.Sub(before.at))
	return cores
}

// cores is how many cores one process used since before.
func (c cpuClock) cores(pid int, before cpuClock) float64 {
	return float64(c.used[pid]-before.used[pid]) / float64(c.at.Sub(before.at))
}

func procStatusKB(pid int, field string) float64 {
	return procFieldKB(fmt.Sprintf("/proc/%d/status", pid), field)
}

// availableMemory is what the machine could still hand out.
func availableMemory() float64 { return procFieldKB("/proc/meminfo", "MemAvailable:") * 1024 }

func procFieldKB(path, field string) float64 {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if rest, ok := strings.CutPrefix(line, field); ok {
			n, _ := strconv.ParseFloat(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 64)
			return n
		}
	}
	return 0
}

func tcpMemoryBytes() float64 {
	data, err := os.ReadFile("/proc/net/sockstat")
	if err != nil {
		return 0
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if !strings.HasPrefix(line, "TCP:") {
			continue
		}
		fields := strings.Fields(line)
		for i := range len(fields) - 1 {
			if fields[i] == "mem" {
				pages, _ := strconv.ParseFloat(fields[i+1], 64)
				return pages * float64(os.Getpagesize())
			}
		}
	}
	return 0
}

// writeGatewayJSON keeps a raw series beside the result, when the run has a results directory.
func writeGatewayJSON(t *testing.T, name string, value any) {
	t.Helper()
	dir := os.Getenv("LOADTEST_RESULTS_DIR")
	if dir == "" {
		return
	}
	data, err := json.Marshal(value)
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, name), data, 0o600)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Logf("write %s: %v", name, err)
	}
}
