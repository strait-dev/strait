package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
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
	postgresImage = "postgres:19.0-alpine"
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
	return fmt.Sprintf("postgres://bench:bench@127.0.0.1:%d/%s?sslmode=disable", postgresPort, db)
}

func redisURL() string {
	return fmt.Sprintf("redis://127.0.0.1:%d/0", redisPort)
}

func docker(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "docker", args...)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(errOut.String()))
	}
	return out.String(), nil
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

// startInfra (re)creates both containers and waits until they answer.
func startInfra(ctx context.Context) (*infra, error) {
	_, _ = docker(ctx, "rm", "-f", "-v", postgresName, redisName)
	args := []string{
		"run", "-d", "--name", postgresName,
		"-p", fmt.Sprintf("127.0.0.1:%d:5432", postgresPort),
		"-e", "POSTGRES_USER=bench", "-e", "POSTGRES_PASSWORD=bench", "-e", "POSTGRES_DB=postgres",
		postgresImage, "postgres",
		"-c", "fsync=off",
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
		"-p", fmt.Sprintf("127.0.0.1:%d:6379", redisPort), redisImage); err != nil {
		return nil, err
	}
	deadline := time.Now().Add(healthTimeout)
	for {
		conn, err := pgx.Connect(ctx, adminDSN("postgres"))
		if err == nil {
			if _, err = conn.Exec(ctx, statementMarker+` CREATE EXTENSION IF NOT EXISTS pg_stat_statements`); err == nil {
				return &infra{admin: conn}, nil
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

// connections counts the sessions on a database.
func (i *infra) connections(ctx context.Context, db string) (int, error) {
	var n int
	i.adminMu.Lock()
	defer i.adminMu.Unlock()
	if err := i.admin.QueryRow(ctx, statementMarker+`
		SELECT count(*) FROM pg_stat_activity WHERE datname = $1`, db).Scan(&n); err != nil {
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

// server is one running Strait binary.
type server struct {
	URL     string
	Label   string
	cmd     *exec.Cmd
	exited  chan struct{}
	logPath string
}

func freePort() (int, error) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("find a free port: %w", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	return port, listener.Close()
}

// startServer runs the binary in all mode on a fresh database and waits until
// it is healthy. extra overrides the common settings.
func startServer(ctx context.Context, bin, label, database, logDir string, extra map[string]string) (*server, error) {
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	settings := map[string]string{
		"MODE":                        "all",
		"PORT":                        strconv.Itoa(port),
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
		"TRUSTED_PROXIES":             "127.0.0.1/32",
		"WORKER_DRAIN_TIMEOUT":        "5s",
		"MIGRATION_MODE":              "auto",
	}
	maps.Copy(settings, extra)
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME")}
	for k, v := range settings {
		env = append(env, k+"="+v)
	}
	logPath := filepath.Join(logDir, fmt.Sprintf("%s-%s.log", label, database))
	logFile, err := os.Create(logPath)
	if err != nil {
		return nil, fmt.Errorf("create server log: %w", err)
	}
	cmd := exec.CommandContext(context.Background(), bin)
	cmd.Env = env
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start %s: %w", bin, err)
	}
	s := &server{URL: fmt.Sprintf("http://127.0.0.1:%d", port), Label: label, cmd: cmd, exited: make(chan struct{}), logPath: logPath}
	go func() {
		_ = cmd.Wait()
		_ = logFile.Close()
		close(s.exited)
	}()

	deadline := time.Now().Add(healthTimeout)
	client := &http.Client{Timeout: 2 * time.Second}
	for {
		select {
		case <-s.exited:
			return nil, fmt.Errorf("%s exited before it was healthy:\n%s", label, tail(logPath, 30))
		case <-ctx.Done():
			s.stop()
			return nil, fmt.Errorf("wait for %s: %w", label, ctx.Err())
		default:
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.URL+"/health", http.NoBody)
		if err != nil {
			s.stop()
			return nil, fmt.Errorf("build the health request for %s: %w", label, err)
		}
		resp, err := client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return s, nil
			}
		}
		if time.Now().After(deadline) {
			s.stop()
			return nil, fmt.Errorf("%s not healthy after %s:\n%s", label, healthTimeout, tail(logPath, 30))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// stop asks the server to shut down and kills it if it does not.
func (s *server) stop() {
	_ = s.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-s.exited:
	case <-time.After(stopTimeout):
		_ = s.cmd.Process.Kill()
		<-s.exited
	}
}

// cpu is the CPU time the server process has used.
func (s *server) cpu() time.Duration {
	return processCPU(s.cmd.Process.Pid)
}

// rssKB is the resident memory of the server process.
func (s *server) rssKB() int64 {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", s.cmd.Process.Pid))
	if err != nil {
		return 0
	}
	for line := range strings.SplitSeq(string(data), "\n") {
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

// processCPU is user plus system time of a process, read from /proc.
func processCPU(pid int) time.Duration {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	// The command name may hold spaces; the fields that follow it do not.
	text := string(data)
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
