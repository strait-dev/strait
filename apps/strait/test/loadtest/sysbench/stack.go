package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	postgresName  = "sysbench-postgres"
	redisName     = "sysbench-redis"
	postgresImage = "postgres:19.0"
	redisImage    = "redis:8.12.2-alpine"
	postgresPort  = 55432
	redisPort     = 56379
	// statementMarker tags the harness's own queries so the statement count
	// leaves them out.
	statementMarker = "/* sysbench */"
	internalSecret  = "sysbench-internal-secret-32-chars-min"
	jwtKey          = "sysbench-jwt-signing-key-32-chars-min"
	encryptionKey   = "sysbench-encryption-key-32chars!"
	healthTimeout   = 120 * time.Second
	stopTimeout     = 30 * time.Second
	clockTicksPerS  = 100.0
)

// infra is the Postgres and Redis containers every run shares. One Postgres
// configuration serves both binaries.
type infra struct {
	// adminMu serializes use of admin: the connection sampler and the resource
	// snapshots run on different goroutines and a pgx connection is not safe
	// for concurrent use.
	adminMu sync.Mutex
	admin   *pgx.Conn
}

func adminDSN(db string) string {
	return fmt.Sprintf("postgres://bench:bench@%s/%s?sslmode=disable", hostPort(serverMachine.Addr, postgresPort), db)
}

func redisURL() string {
	return fmt.Sprintf("redis://%s/0", hostPort(serverMachine.Addr, redisPort))
}

func hostPort(host string, port int) string { return net.JoinHostPort(host, strconv.Itoa(port)) }

func docker(ctx context.Context, args ...string) (string, error) {
	return serverMachine.output(ctx, "docker", args...)
}

// databaseFsync is whether Postgres flushes a commit to disk. The scenarios measure the engine, not
// the disk, so it is off unless SYSBENCH_FSYNC=on asks what commits cost.
func databaseFsync() string {
	if os.Getenv("SYSBENCH_FSYNC") == "on" {
		return "on"
	}
	return "off"
}

// statementTrack is what pg_stat_statements counts. "all" includes the statements a function runs,
// so the RLS helpers and PgQue functions show; SYSBENCH_STATEMENT_TRACK=top counts only what a
// client sent, which is the number of round trips.
func statementTrack() string {
	if track := os.Getenv("SYSBENCH_STATEMENT_TRACK"); track == "top" {
		return track
	}
	return "all"
}

// statementLogDir is where a run writes Postgres's statement log of its
// measured window (SYSBENCH_PG_LOG_DIR), or empty when it is off. The log makes
// the server slower, so a run that sets it is for attributing commits to their
// sources, not for comparing throughput.
func statementLogDir() string {
	return os.Getenv("SYSBENCH_PG_LOG_DIR")
}

// startInfra (re)creates both containers, waits until they answer and adds databaseDelay to each round
// trip to Postgres.
func startInfra(ctx context.Context, databaseDelay time.Duration) (*infra, error) {
	_, _ = docker(ctx, "rm", "-f", "-v", postgresName, redisName)
	args := []string{
		"run", "-d", "--name", postgresName,
		"-p", hostPort(serverMachine.Addr, postgresPort) + ":5432",
		"-e", "POSTGRES_USER=bench", "-e", "POSTGRES_PASSWORD=bench", "-e", "POSTGRES_DB=postgres",
		postgresImage, "postgres",
		"-c", "fsync=" + databaseFsync(),
		"-c", "wal_level=logical",
		"-c", "max_replication_slots=10",
		"-c", "max_wal_senders=10",
		"-c", "max_connections=400",
		"-c", "shared_preload_libraries=pg_stat_statements",
		"-c", "pg_stat_statements.track=" + statementTrack(),
		"-c", "pg_stat_statements.max=10000",
	}
	if statementLogDir() != "" {
		// Every statement with its transaction id, so a post-run pass can count
		// the transactions by what ran in them (the commits of each source).
		args = append(args, "-c", "log_statement=all", "-c", "log_min_duration_statement=0", "-c", "log_line_prefix=%m|%p|%v|")
	}
	if _, err := docker(ctx, args...); err != nil {
		return nil, err
	}
	if _, err := docker(ctx, "run", "-d", "--name", redisName,
		"-p", hostPort(serverMachine.Addr, redisPort)+":6379", redisImage); err != nil {
		return nil, err
	}
	deadline := time.Now().Add(healthTimeout)
	for {
		conn, err := pgx.Connect(ctx, adminDSN("postgres"))
		if err == nil {
			if _, err = conn.Exec(ctx, statementMarker+` CREATE EXTENSION IF NOT EXISTS pg_stat_statements`); err == nil {
				in := &infra{admin: conn}
				if err := delayDatabase(ctx, databaseDelay); err != nil {
					in.close(context.WithoutCancel(ctx))
					return nil, err
				}
				return in, nil
			}
			_ = conn.Close(ctx)
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("postgres not ready: %w", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func (i *infra) close(ctx context.Context) {
	_ = i.admin.Close(ctx)
	_, _ = docker(ctx, "rm", "-f", "-v", postgresName, redisName)
}

// freshDatabase creates an empty database, wipes Redis, and resets the
// statement statistics, so a run starts from nothing.
func (i *infra) freshDatabase(ctx context.Context, name string) error {
	if _, err := i.admin.Exec(ctx, statementMarker+` DROP DATABASE IF EXISTS `+pgx.Identifier{name}.Sanitize()+` WITH (FORCE)`); err != nil {
		return fmt.Errorf("drop database: %w", err)
	}
	if _, err := i.admin.Exec(ctx, statementMarker+` CREATE DATABASE `+pgx.Identifier{name}.Sanitize()); err != nil {
		return fmt.Errorf("create database: %w", err)
	}
	if _, err := docker(ctx, "exec", redisName, "redis-cli", "FLUSHALL"); err != nil {
		return fmt.Errorf("flush redis: %w", err)
	}
	return nil
}

// dbSnap is a reading of the counters a run is measured by.
type dbSnap struct {
	LSN         string
	Commits     int64
	Rollbacks   int64
	Statements  int64
	PostgresCPU time.Duration
}

func (i *infra) snapshot(ctx context.Context, db string) (dbSnap, error) {
	var snap dbSnap
	i.adminMu.Lock()
	defer i.adminMu.Unlock()
	if err := i.admin.QueryRow(ctx, statementMarker+` SELECT pg_current_wal_lsn()::text`).Scan(&snap.LSN); err != nil {
		return snap, fmt.Errorf("wal position: %w", err)
	}
	if err := i.admin.QueryRow(ctx, statementMarker+`
		SELECT xact_commit, xact_rollback FROM pg_stat_database WHERE datname = $1`, db).
		Scan(&snap.Commits, &snap.Rollbacks); err != nil {
		return snap, fmt.Errorf("transactions: %w", err)
	}
	if err := i.admin.QueryRow(ctx, statementMarker+`
		SELECT COALESCE(sum(s.calls), 0)::bigint
		FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
		WHERE d.datname = $1 AND s.query NOT LIKE '%sysbench%' AND s.query NOT LIKE '%loaddiag%'`, db).Scan(&snap.Statements); err != nil {
		return snap, fmt.Errorf("statements: %w", err)
	}
	cpu, err := containerCPU(ctx, postgresName)
	if err != nil {
		return snap, err
	}
	snap.PostgresCPU = cpu
	return snap, nil
}

// walBytes is the WAL written between two readings.
func (i *infra) walBytes(ctx context.Context, from, to string) (int64, error) {
	var n int64
	i.adminMu.Lock()
	defer i.adminMu.Unlock()
	if err := i.admin.QueryRow(ctx, statementMarker+` SELECT pg_wal_lsn_diff($1::pg_lsn, $2::pg_lsn)::bigint`, to, from).Scan(&n); err != nil {
		return 0, fmt.Errorf("wal diff: %w", err)
	}
	return n, nil
}

// connections counts the sessions on a database, but for the health sampler's own.
func (i *infra) connections(ctx context.Context, db string) (int, error) {
	var n int
	i.adminMu.Lock()
	defer i.adminMu.Unlock()
	if err := i.admin.QueryRow(ctx, statementMarker+`
		SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND application_name <> $2`, db, healthSessionName).Scan(&n); err != nil {
		return 0, fmt.Errorf("connections: %w", err)
	}
	return n, nil
}

// containerCPU is the CPU time a container has used, from its cgroup.
func containerCPU(ctx context.Context, name string) (time.Duration, error) {
	out, err := docker(ctx, "exec", name, "cat", "/sys/fs/cgroup/cpu.stat")
	if err != nil {
		return 0, err
	}
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		field, value, ok := strings.Cut(sc.Text(), " ")
		if ok && field == "usage_usec" {
			usec, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("parse usage_usec: %w", err)
			}
			return time.Duration(usec) * time.Microsecond, nil
		}
	}
	return 0, errors.New("cpu.stat has no usage_usec")
}

// server is one Strait binary under test: the processes of its topology, on one database.
type server struct {
	// URL is the first process that serves the API.
	URL   string
	Label string
	// apis are the URLs of every process that serves the API.
	apis  []string
	procs []*process
}

// apiURL spreads callers over the processes that serve the API.
func (s *server) apiURL(caller int) string { return s.apis[caller%len(s.apis)] }

// grpcAddr is where worker streams connect: the first gateway, or the first process when there is
// none.
func (s *server) grpcAddr() string {
	for _, p := range s.procs {
		if p.role == modeGateway {
			return p.grpcAddr
		}
	}
	return s.procs[0].grpcAddr
}

// process is one running process of a server.
type process struct {
	// role is the mode the topology asked for, and mode the name its binary knows it by.
	role string
	mode string
	// pid is the process on its own machine; cmd is the ssh that runs it when that is another one.
	pid      int
	url      string
	opsURL   string
	grpcAddr string
	cmd      *exec.Cmd
	exited   chan struct{}
	logPath  string
}

func freePort() (int, error) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("find a free port: %w", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	return port, listener.Close()
}

// legacyWorkerSettle is how long a process that answers no health check has to stay up to count as
// started: a worker that predates the ops listener serves no HTTP at all.
const legacyWorkerSettle = 3 * time.Second

// errModeRefused is the error of a process that does not know its mode.
var errModeRefused = errors.New("the binary refused the mode")

// startServer runs the processes of a topology on a fresh database and waits until each of them is
// healthy. extra overrides the common settings.
func startServer(ctx context.Context, bin, label, database, logDir string, shape topology, extra map[string]string) (*server, error) {
	s := &server{Label: label}
	for i, mode := range shape.modes() {
		name := fmt.Sprintf("%s-%s", label, database)
		if i > 0 {
			name = fmt.Sprintf("%s-%s-%d", name, mode, i)
		}
		p, err := startMode(ctx, bin, mode, filepath.Join(logDir, name+".log"), database, extra)
		if err != nil {
			s.stop()
			return nil, fmt.Errorf("start %s as %s: %w", label, mode, err)
		}
		p.role = mode
		s.procs = append(s.procs, p)
		if mode == modeAll || mode == modeAPI {
			s.apis = append(s.apis, p.url)
		}
	}
	s.URL = s.apis[0]
	return s, nil
}

// startMode runs the binary in a mode of the topology, or in the one it had before that mode existed.
func startMode(ctx context.Context, bin, mode, logPath, database string, extra map[string]string) (*process, error) {
	p, err := startProcess(ctx, bin, mode, logPath, database, extra)
	if older := processModes[mode]; errors.Is(err, errModeRefused) && older != "" {
		return startProcess(ctx, bin, older, logPath, database, extra)
	}
	if err != nil {
		return nil, err
	}
	return p, nil
}

// startProcess runs the binary in one mode and waits until it is healthy.
func startProcess(ctx context.Context, bin, mode, logPath, database string, extra map[string]string) (*process, error) {
	ports := make([]int, 3)
	for i := range ports {
		port, err := serverMachine.freePort()
		if err != nil {
			return nil, err
		}
		ports[i] = port
	}
	settings := map[string]string{
		"MODE":                        mode,
		"PORT":                        strconv.Itoa(ports[0]),
		"OPS_PORT":                    strconv.Itoa(ports[1]),
		"GRPC_PORT":                   strconv.Itoa(ports[2]),
		"STRAIT_ENV":                  "development",
		"LOG_LEVEL":                   "warn",
		"DATABASE_URL":                adminDSN(database),
		"REDIS_URL":                   redisURL(),
		"INTERNAL_SECRET":             internalSecret,
		"JWT_SIGNING_KEY":             jwtKey,
		"SECRET_ENCRYPTION_KEY":       encryptionKey,
		"ENCRYPTION_KEY":              encryptionKey,
		"ALLOW_PRIVATE_ENDPOINTS":     "true",
		"RATE_LIMIT_REQUESTS":         "10000000",
		"TRIGGER_RATE_LIMIT_REQUESTS": "10000000",
		"TRUSTED_PROXIES":             serverMachine.Self + "/32",
		"WORKER_DRAIN_TIMEOUT":        "5s",
		"MIGRATION_MODE":              "auto",
	}
	maps.Copy(settings, extra)
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	for _, k := range slices.Sorted(maps.Keys(settings)) {
		env = append(env, k+"="+settings[k])
	}
	logFile, err := os.Create(logPath)
	if err != nil {
		return nil, fmt.Errorf("create server log: %w", err)
	}
	pidFile := fmt.Sprintf("/tmp/sysbench-%d.pid", ports[0])
	cmd := serverCommand(bin, env, pidFile)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start %s: %w", bin, err)
	}
	p := &process{
		mode: mode, cmd: cmd, exited: make(chan struct{}), logPath: logPath,
		url: "http://" + hostPort(serverMachine.Addr, ports[0]), opsURL: "http://" + hostPort(serverMachine.Addr, ports[1]),
		grpcAddr: hostPort(serverMachine.Addr, ports[2]), pid: cmd.Process.Pid,
	}
	go func() {
		_ = cmd.Wait()
		_ = logFile.Close()
		close(p.exited)
	}()
	if err := p.waitHealthy(ctx); err != nil {
		p.stop()
		return nil, err
	}
	if serverMachine.remote() {
		if p.pid, err = strconv.Atoi(strings.TrimSpace(serverMachine.readFile(pidFile))); err != nil {
			return nil, fmt.Errorf("read the process id of %s on %s: %w", mode, serverMachine.SSH, err)
		}
	}
	return p, nil
}

// serverCommand runs the binary with exactly the environment given. On another machine the shell
// writes its process id to pidFile and then becomes the binary, so the id is the server's.
func serverCommand(bin string, env []string, pidFile string) *exec.Cmd {
	if !serverMachine.remote() {
		cmd := exec.CommandContext(context.Background(), bin)
		cmd.Env = env
		return cmd
	}
	script := `pid=$1; shift; echo $$ > "$pid"; exec env -i "$@"`
	return serverMachine.command(context.Background(), "sh", append([]string{"-c", script, "sh", pidFile}, append(env, bin)...)...)
}

// waitHealthy waits until the process answers a health check, on its API or on its ops listener. A
// process in the old worker mode has neither, and counts as healthy when it stays up.
func (p *process) waitHealthy(ctx context.Context) error {
	started := time.Now()
	client := &http.Client{Timeout: 2 * time.Second}
	for {
		select {
		case <-p.exited:
			out := tail(p.logPath, 30)
			if strings.Contains(out, "invalid mode") {
				return fmt.Errorf("%w %s:\n%s", errModeRefused, p.mode, out)
			}
			return fmt.Errorf("exited before it was healthy:\n%s", out)
		case <-ctx.Done():
			return fmt.Errorf("wait for it to be healthy: %w", ctx.Err())
		default:
		}
		for _, url := range []string{p.url + "/health", p.opsURL + "/readyz"} {
			ok, err := answersOK(ctx, client, url)
			if err != nil {
				return err
			}
			if ok {
				return nil
			}
		}
		if p.mode == processModes[modeEngine] && time.Since(started) > legacyWorkerSettle {
			return nil
		}
		if time.Since(started) > healthTimeout {
			return fmt.Errorf("not healthy after %s:\n%s", healthTimeout, tail(p.logPath, 30))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func answersOK(ctx context.Context, client *http.Client, url string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return false, fmt.Errorf("build the health request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, nil //nolint:nilerr // a process that does not listen yet is not healthy yet
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK, nil
}

// stop asks every process to shut down at once and kills those that do not.
func (s *server) stop() {
	var wg sync.WaitGroup
	for _, p := range s.procs {
		wg.Go(p.stop)
	}
	wg.Wait()
}

func (p *process) stop() {
	p.signal(syscall.SIGTERM)
	select {
	case <-p.exited:
	case <-time.After(stopTimeout):
		p.signal(syscall.SIGKILL)
		_ = p.cmd.Process.Kill()
		<-p.exited
	}
}

func (p *process) signal(sig syscall.Signal) {
	if !serverMachine.remote() {
		_ = p.cmd.Process.Signal(sig)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), remoteReadTimeout)
	defer cancel()
	_, _ = serverMachine.output(ctx, "kill", fmt.Sprintf("-%d", sig), strconv.Itoa(p.pid))
}

// cpu is the CPU time the processes of the server have used, by the mode the topology gave them.
func (s *server) cpu() map[string]time.Duration {
	used := map[string]time.Duration{}
	for _, p := range s.procs {
		used[p.role] += parseProcessCPU(serverMachine.readFile(fmt.Sprintf("/proc/%d/stat", p.pid)))
	}
	return used
}

// rssKB is the resident memory of the processes of the server.
func (s *server) rssKB() int64 {
	var total int64
	for _, p := range s.procs {
		total += parseRSSKB(serverMachine.readFile(fmt.Sprintf("/proc/%d/status", p.pid)))
	}
	return total
}

// parseRSSKB reads the resident memory from /proc/<pid>/status.
func parseRSSKB(status string) int64 {
	for line := range strings.SplitSeq(status, "\n") {
		if rest, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			fields := strings.Fields(rest)
			if len(fields) > 0 {
				n, _ := strconv.ParseInt(fields[0], 10, 64)
				return n
			}
		}
	}
	return 0
}

// selfCPU is the CPU time this process, the load generator, has used.
func selfCPU() time.Duration {
	data, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return 0
	}
	return parseProcessCPU(string(data))
}

// parseProcessCPU reads user plus system time from /proc/<pid>/stat.
func parseProcessCPU(text string) time.Duration {
	// The command name may hold spaces; the fields that follow it do not.
	_, after, ok := strings.CutLast(text, ")")
	if !ok {
		return 0
	}
	fields := strings.Fields(after)
	if len(fields) < 13 {
		return 0
	}
	utime, _ := strconv.ParseFloat(fields[11], 64)
	stime, _ := strconv.ParseFloat(fields[12], 64)
	return time.Duration((utime + stime) / clockTicksPerS * float64(time.Second))
}

func tail(path string, lines int) string {
	f, err := os.Open(path)
	if err != nil {
		return err.Error()
	}
	defer f.Close()
	var all []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		all = append(all, sc.Text())
	}
	if len(all) > lines {
		all = all[len(all)-lines:]
	}
	return strings.Join(all, "\n")
}
